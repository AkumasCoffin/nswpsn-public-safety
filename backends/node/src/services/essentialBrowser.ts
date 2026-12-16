/**
 * Essential Energy outage page, loaded in a real browser.
 *
 * Essential's outage JSON (/api/outagedata/...) sits behind Cloudflare, which
 * refuses plain requests from the web host (403, Dec 2026) and challenges
 * headless Chromium straight away. A plain headed Chromium loading the public
 * outage page as a visitor gets through, so that is what this does:
 *
 *   - plain Playwright Chromium, headed, default user agent. No stealth
 *     plugin, no fingerprint changes, no proxies, and no attempt to solve a
 *     challenge. When Cloudflare challenges, the load stops and says so.
 *   - one page load per call. The page fetches /api/outagedata/current
 *     itself; we read that response. While the page is open we also ask, from
 *     inside it, for the future feed (what the map's Planned view reads) and,
 *     when asked, the locality list. Same origin, same cookies, nothing more.
 *   - the server has no screen, so when DISPLAY is unset a private Xvfb is
 *     started (display :99 by default) and Chromium is pointed at it.
 *
 * One browser and context are kept between loads so Cloudflare's clearance
 * cookie carries over, and replaced every BROWSER_MAX_AGE_MS or after any
 * failure. Each load opens a fresh page and closes it.
 *
 * Callers pace and back off (sources/essential.ts); this file never retries.
 * Kill switch: ESSENTIAL_BROWSER_DISABLED=true.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import { log } from '../lib/log.js';
import { config } from '../config.js';

export const ESSENTIAL_PAGE_URL = 'https://www.essentialenergy.com.au/outages-and-faults/power-outages';
const ORIGIN = 'https://www.essentialenergy.com.au';
const PAGE_TIMEOUT_MS = 45_000;
const IN_PAGE_FETCH_TIMEOUT_MS = 20_000;
const BROWSER_MAX_AGE_MS = 6 * 60 * 60 * 1000;

/** Cloudflare challenged or blocked the load. Callers back off on this. */
export class EssentialChallengeError extends Error {
  constructor(detail: string) {
    super(`essential: Cloudflare challenged the page load (${detail})`);
    this.name = 'EssentialChallengeError';
  }
}

export interface EssentialPageLoad {
  /** Body of the current feed, as the page received it. */
  current: string;
  /** Body of the future feed, or null when that read failed. */
  future: string | null;
  futureError: string | null;
  /** locations-api.txt, when asked for and read; else null. */
  localities: string | null;
}

/** What a challenge looks like: a cf-mitigated header, or a 403 on the page itself. */
export function challengeFrom(
  status: number,
  headers: Record<string, string | undefined>,
  isPage: boolean,
): string | null {
  const mitigated = headers['cf-mitigated'];
  if (mitigated) return `${status} cf-mitigated=${mitigated}`;
  if (isPage && (status === 403 || status === 503 || status === 429)) return `${status} on the page`;
  return null;
}

/** Titles Cloudflare's interstitials use. */
export function isChallengeTitle(title: string): boolean {
  return /just a moment|attention required|checking your browser|verify you are human/i.test(title);
}

// Loose Playwright shapes: playwright is imported at run time so a host
// without it still boots (the same as centralwatchBrowser.ts).
type PwResponse = {
  url: () => string;
  status: () => number;
  headers: () => Record<string, string>;
  text: () => Promise<string>;
  request: () => { isNavigationRequest: () => boolean };
  frame: () => unknown;
};
type PwPage = {
  on: (ev: 'response', fn: (r: PwResponse) => void) => void;
  goto: (url: string, opts: Record<string, unknown>) => Promise<unknown>;
  title: () => Promise<string>;
  mainFrame: () => unknown;
  evaluate: <T>(script: string) => Promise<T>;
  close: () => Promise<void>;
};
type PwContext = { newPage: () => Promise<PwPage>; close: () => Promise<void> };
type PwBrowser = {
  newContext: (opts: Record<string, unknown>) => Promise<PwContext>;
  close: () => Promise<void>;
  isConnected?: () => boolean;
};

async function closeQuietly(...handles: Array<{ close: () => Promise<void> } | null>): Promise<void> {
  for (const h of handles) {
    try {
      await h?.close();
    } catch {
      // already gone
    }
  }
}

/** A same-origin GET run inside the page, so it carries the page's cookies. */
function inPageGet(path: string): string {
  return `(async () => {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), ${IN_PAGE_FETCH_TIMEOUT_MS});
    try {
      const r = await fetch(${JSON.stringify(path)}, {
        credentials: 'same-origin',
        headers: { Accept: 'application/json, text/plain, */*' },
        signal: controller.signal,
      });
      return { status: r.status, mitigated: r.headers.get('cf-mitigated'), body: await r.text() };
    } catch (e) {
      return { status: 0, mitigated: null, body: '', error: String(e && e.message || e) };
    } finally {
      clearTimeout(timer);
    }
  })()`;
}

interface InPageResult {
  status: number;
  mitigated: string | null;
  body: string;
  error?: string;
}

class EssentialBrowser {
  private browser: PwBrowser | null = null;
  private context: PwContext | null = null;
  private launchedAt = 0;
  private xvfb: ChildProcess | null = null;
  private display: string | null = null;
  private displaySource: 'env' | 'xvfb' | null = null;
  private busy: Promise<unknown> = Promise.resolve();
  private shuttingDown = false;

  isDisabled(): boolean {
    return config.ESSENTIAL_BROWSER_DISABLED;
  }

  displayInfo(): { display: string | null; source: 'env' | 'xvfb' | null } {
    return { display: this.display, source: this.displaySource };
  }

  /** Load the outage page once. Serialised: two callers never share a page. */
  load(opts: { localities: boolean }): Promise<EssentialPageLoad> {
    const run = this.busy.then(
      () => this.loadOnce(opts),
      () => this.loadOnce(opts),
    );
    this.busy = run.catch(() => undefined);
    return run;
  }

  async shutdown(): Promise<void> {
    this.shuttingDown = true;
    await this.closeBrowser();
    if (this.xvfb && this.xvfb.exitCode === null) this.xvfb.kill('SIGTERM');
    this.xvfb = null;
  }

  private async closeBrowser(): Promise<void> {
    const { context, browser } = this;
    this.context = null;
    this.browser = null;
    await closeQuietly(context, browser);
  }

  /** A display for headed Chromium: $DISPLAY if set, else our own Xvfb. */
  private async ensureDisplay(): Promise<string> {
    const env = process.env['DISPLAY'];
    if (env) {
      this.display = env;
      this.displaySource = 'env';
      return env;
    }
    const num = config.ESSENTIAL_XVFB_DISPLAY.replace(/^:/, '');
    const want = `:${num}`;
    const socket = `/tmp/.X11-unix/X${num}`;
    // Ours and still running, or one we found already there and still is.
    if (this.display === want && this.displaySource === 'xvfb') {
      if (this.xvfb ? this.xvfb.exitCode === null : existsSync(socket)) return want;
    }

    const child = spawn('Xvfb', [want, '-screen', '0', '1366x900x24', '-nolisten', 'tcp'], {
      stdio: 'ignore',
    });
    const started = await new Promise<'running' | 'exited' | Error>((resolve) => {
      child.once('error', (err) => resolve(err));
      child.once('exit', () => resolve('exited'));
      setTimeout(() => resolve('running'), 1500).unref?.();
    });
    if (started instanceof Error) {
      throw new Error(
        `essential: no display for the browser (DISPLAY unset and Xvfb could not start: ${started.message}). Install xvfb.`,
      );
    }
    if (started === 'exited') {
      // Usually "server already active": an Xvfb left from an earlier run
      // still owns the display. Use it.
      if (!existsSync(socket)) throw new Error(`essential: Xvfb exited at once on ${want}`);
      log.info({ display: want }, 'essential: reusing the Xvfb already on this display');
    } else {
      this.xvfb = child;
      child.unref();
      child.once('exit', (code) => {
        if (this.xvfb === child) this.xvfb = null;
        if (!this.shuttingDown) log.warn({ code }, 'essential: Xvfb exited');
      });
      log.info({ display: want }, 'essential: started Xvfb for the browser');
    }
    this.display = want;
    this.displaySource = 'xvfb';
    return want;
  }

  private async ensureContext(): Promise<PwContext> {
    const stale = Date.now() - this.launchedAt > BROWSER_MAX_AGE_MS;
    const dead = this.browser?.isConnected && !this.browser.isConnected();
    if (this.context && !stale && !dead) return this.context;
    await this.closeBrowser();

    const display = await this.ensureDisplay();
    let pw: { chromium: { launch: (o: Record<string, unknown>) => Promise<unknown> } };
    try {
      const id = 'playwright';
      pw = (await import(id)) as typeof pw;
    } catch (err) {
      throw new Error(`essential: playwright is not installed (${(err as Error).message})`);
    }
    const browser = (await pw.chromium.launch({
      headless: false,
      env: { ...process.env, DISPLAY: display },
      args: ['--no-sandbox', '--disable-dev-shm-usage', '--window-size=1366,900'],
    })) as PwBrowser;
    try {
      this.context = await browser.newContext({
        locale: 'en-AU',
        timezoneId: 'Australia/Sydney',
        viewport: { width: 1366, height: 800 },
      });
    } catch (err) {
      await closeQuietly(browser);
      throw err;
    }
    this.browser = browser;
    this.launchedAt = Date.now();
    log.info({ display }, 'essential: browser launched');
    return this.context;
  }

  /**
   * An in-page GET that never throws: if the page navigates away (or dies)
   * mid-call, that read fails and the current feed already in hand is kept.
   */
  private async evaluateSafely(p: PwPage, path: string): Promise<InPageResult> {
    try {
      return await p.evaluate<InPageResult>(inPageGet(path));
    } catch (err) {
      return { status: 0, mitigated: null, body: '', error: (err as Error).message.split('\n')[0] };
    }
  }

  private async loadOnce(opts: { localities: boolean }): Promise<EssentialPageLoad> {
    if (this.isDisabled()) throw new Error('essential: browser disabled (ESSENTIAL_BROWSER_DISABLED=true)');
    if (this.shuttingDown) throw new Error('essential: shutting down');
    const context = await this.ensureContext();
    let page: PwPage | null = null;
    try {
      page = await context.newPage();
      const p = page;
      let challenged: string | null = null;
      let current: string | null = null;
      let currentErr: string | null = null;
      let settle!: () => void;
      const settled = new Promise<void>((r) => (settle = r));

      p.on('response', (r) => {
        let url: URL;
        let isPage = false;
        try {
          url = new URL(r.url());
          if (!url.hostname.endsWith('essentialenergy.com.au')) return;
          // frame() throws for a service worker's responses; those are never the page.
          isPage = r.request().isNavigationRequest() && r.frame() === p.mainFrame();
        } catch {
          return;
        }
        const why = challengeFrom(r.status(), r.headers(), isPage);
        if (why) {
          challenged ??= `${why} ${url.pathname}`;
          settle();
          return;
        }
        if (url.pathname === '/api/outagedata/current' && current === null) {
          if (r.status() !== 200) {
            currentErr = `current feed HTTP ${r.status()}`;
            settle();
            return;
          }
          r.text().then(
            (body) => {
              current = body;
              settle();
            },
            (err: Error) => {
              currentErr = `current feed body unreadable: ${err.message}`;
              settle();
            },
          );
        }
      });

      const nav = p.goto(ESSENTIAL_PAGE_URL, { waitUntil: 'domcontentloaded', timeout: PAGE_TIMEOUT_MS }).catch(
        (err: Error) => {
          currentErr ??= `page load failed: ${err.message.split('\n')[0]}`;
          settle();
        },
      );
      const timer = setTimeout(settle, PAGE_TIMEOUT_MS);
      await settled;
      clearTimeout(timer);
      await nav;

      if (challenged) throw new EssentialChallengeError(challenged);
      if (current === null) {
        const title = await p.title().catch(() => '');
        if (isChallengeTitle(title)) throw new EssentialChallengeError(`title "${title}"`);
        throw new Error(`essential: ${currentErr ?? 'the page never fetched the current feed'}`);
      }

      // The map's Planned view reads this; ask for it the way the page would.
      const bucket = Math.floor(Date.now() / 120_000);
      const fut = await this.evaluateSafely(p, `/api/outagedata/future?v=${bucket}`);
      if (fut.mitigated) throw new EssentialChallengeError(`${fut.status} cf-mitigated=${fut.mitigated} /api/outagedata/future`);
      const futureOk = fut.status === 200 && fut.body.trimStart().startsWith('[');
      const futureError = futureOk ? null : fut.error ?? `future feed HTTP ${fut.status}`;

      let localities: string | null = null;
      if (opts.localities) {
        const loc = await this.evaluateSafely(p, '/Assets/kmz/cache/locations-api.txt');
        if (loc.status === 200 && loc.body.includes('|')) localities = loc.body;
        else log.warn({ status: loc.status, err: loc.error }, 'essential: locality list read failed');
      }

      return { current, future: futureOk ? fut.body : null, futureError, localities };
    } catch (err) {
      // Start clean next time: a fresh browser, and no half-state carried over.
      await closeQuietly(page);
      page = null;
      await this.closeBrowser();
      throw err;
    } finally {
      await closeQuietly(page);
    }
  }
}

export const essentialBrowser = new EssentialBrowser();
export { ORIGIN as ESSENTIAL_ORIGIN };
