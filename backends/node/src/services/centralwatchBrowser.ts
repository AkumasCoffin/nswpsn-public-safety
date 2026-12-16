/**
 * Central Watch Playwright browser worker.
 *
 * Mirrors python `_cw_browser_worker` (external_api_proxy.py:7789-8092).
 *
 * Owns a single headless Chromium instance whose page session has solved
 * the Vercel Security Checkpoint at https://centralwatch.watchtowers.io/au.
 * Once the page is "inside" the checkpoint, page-context fetch() carries
 * the Vercel cookies — so JSON + image bytes can be retrieved from
 * same-origin endpoints without re-solving the challenge per request.
 *
 * Differences from python:
 *   - Async/await instead of greenlet+queue. Concurrent fetchJson /
 *     fetchImage calls are serialised with an in-process mutex so we
 *     don't trip Playwright's "page is busy" footgun.
 *   - Periodic challenge refresh every 15 min and CDP cache clear every
 *     5 min run as their own setInterval, not as the queue's idle path.
 *
 * Boot tolerance: if Playwright is missing or chromium fails to launch,
 * `init()` resolves with `ready === false`. Callers must check `isReady()`
 * before using the worker; everything degrades gracefully (the route
 * keeps serving the placeholder SVG, the JSON refresh loop simply skips).
 *
 * Disable kill switch: setting CENTRALWATCH_DISABLED=true in env makes
 * `init()` skip the launch entirely.
 */
import { log } from '../lib/log.js';

// Lazy/optional Playwright import — keep it out of the static graph so a
// deploy that hasn't run `npx playwright install chromium` still boots.
// The `unknown` casts are deliberate: we don't want to take a hard type
// dep on @types/playwright when the runtime dep is itself optional.
type PwModule = {
  chromium: {
    launch: (opts: Record<string, unknown>) => Promise<unknown>;
  };
};

interface BatchImageInput {
  id: string;
  url: string;
  /** Central Watch view token, sent as the `x-wt-token` header (image 403s without it). */
  token?: string;
}

interface BatchImageResultJs {
  id: string | null;
  ok: boolean;
  contentType?: string;
  size?: number;
  data?: string; // data: URL
  status?: number;
  retryAfter?: number | null;
  type?: string;
  error?: string;
}

export interface BatchImageResult {
  id: string | null;
  ok: boolean;
  bytes?: Buffer;
  contentType?: string;
  size?: number;
  status?: number;
  retryAfter?: number | null;
  error?: string;
}

const VERCEL_LANDING_URL = 'https://centralwatch.watchtowers.io/au';
// Pre-warm path: visiting the JSON endpoint via page.goto causes the
// browser to solve the WAF challenge for that URL, which the in-page
// fetch() reuses on every refresh tick. Without this step the landing
// page solve doesn't transfer to /au/api/cameras and every refresh
// gets a 429 with a Vercel Security Checkpoint HTML body.
const API_PREWARM_URL = 'https://centralwatch.watchtowers.io/au/api/cameras';
const CHALLENGE_REFRESH_INTERVAL_MS = 15 * 60 * 1000; // 15 min
const CDP_CACHE_CLEAR_INTERVAL_MS = 5 * 60 * 1000; // 5 min
// How long to wait before re-launching after a failed solve, and the ceiling
// the backoff climbs to. Vercel blocks rapid re-tries, and the thing we are
// waiting out is usually an upstream change rather than a flake, so there is
// no value in hammering it — the images are 15 min stale at best anyway.
const REINIT_BACKOFF_MS = 60 * 1000;
const REINIT_BACKOFF_MAX_MS = 30 * 60 * 1000;

/** Close a page / context / browser, in that order, ignoring what is gone. */
async function closeQuietly(...handles: unknown[]): Promise<void> {
  for (const h of handles) {
    const close = (h as { close?: () => Promise<void> } | null)?.close;
    if (typeof close !== 'function') continue;
    try {
      await close.call(h);
    } catch {
      // Already closed, or the browser died under us — either way, done.
    }
  }
}

/**
 * Where a page ended up, for the log: its URL, title, and the start of its
 * text. Never throws; a page that is mid-navigation gives what it can.
 */
async function describePage(page: {
  title: () => Promise<string>;
  evaluate: <T>(fn: string) => Promise<T>;
}): Promise<{ url: string | null; title: string | null; bodyPreview: string | null }> {
  const safe = async <T>(fn: () => Promise<T>): Promise<T | null> => {
    try {
      return await fn();
    } catch {
      return null;
    }
  };
  const url = await safe(() => page.evaluate<string>('location.href'));
  const title = await safe(() => page.title());
  const body = await safe(() =>
    page.evaluate<string>('(document.body && document.body.innerText || "").slice(0, 300)'),
  );
  return { url, title, bodyPreview: body ? body.replace(/\s+/g, ' ').trim() : null };
}

class CentralwatchBrowser {
  private pw: unknown = null;
  private browser: unknown = null;
  private context: unknown = null;
  private page: unknown = null;
  private ready = false;
  private initStarted = false;
  private initPromise: Promise<void> | null = null;
  private mutex: Promise<unknown> = Promise.resolve();
  private challengeRefreshTimer: NodeJS.Timeout | null = null;
  private cdpClearTimer: NodeJS.Timeout | null = null;
  private reinitTimer: NodeJS.Timeout | null = null;
  private reinitBackoffMs = REINIT_BACKOFF_MS;
  private shuttingDown = false;

  isReady(): boolean {
    return this.ready && !this.shuttingDown;
  }

  isDisabled(): boolean {
    return process.env['CENTRALWATCH_DISABLED'] === 'true';
  }

  async init(): Promise<void> {
    if (this.initPromise) return this.initPromise;
    if (this.isDisabled()) {
      log.warn('centralwatch browser disabled via CENTRALWATCH_DISABLED=true');
      return;
    }
    this.initStarted = true;
    this.initPromise = this.doInit().catch((err) => {
      log.warn(
        { err: (err as Error).message },
        'centralwatch browser init failed — degrading to cache-only',
      );
      this.ready = false;
      void this.teardown().then(() => this.scheduleReinit());
    });
    return this.initPromise;
  }

  /**
   * Close everything this worker holds and go back to not-ready.
   *
   * A failed solve used to set ready=false and stop there, leaving a full
   * headless Chromium resident — hundreds of MB on a 10 GB host — with its two
   * maintenance intervals still firing against a session that could no longer
   * fetch anything. There was also no way back: init() is memoised and its
   * only caller runs once at boot, so the images and the camera roster stayed
   * frozen until someone restarted pm2.
   */
  private async teardown(): Promise<void> {
    this.ready = false;
    if (this.challengeRefreshTimer) {
      clearInterval(this.challengeRefreshTimer);
      this.challengeRefreshTimer = null;
    }
    if (this.cdpClearTimer) {
      clearInterval(this.cdpClearTimer);
      this.cdpClearTimer = null;
    }
    const { page, context, browser } = this;
    this.page = null;
    this.context = null;
    this.browser = null;
    this.pw = null;
    await closeQuietly(page, context, browser);
  }

  /**
   * Arm a re-launch, with backoff. Clearing initPromise is the part that
   * matters: without it init() is a permanent no-op after the first call.
   */
  private scheduleReinit(): void {
    if (this.shuttingDown || this.isDisabled() || this.reinitTimer) return;
    this.initPromise = null;
    const waitMs = this.reinitBackoffMs;
    this.reinitBackoffMs = Math.min(this.reinitBackoffMs * 2, REINIT_BACKOFF_MAX_MS);
    log.warn({ waitMs }, 'centralwatch: will re-launch the browser');
    this.reinitTimer = setTimeout(() => {
      this.reinitTimer = null;
      void this.init();
    }, waitMs);
    this.reinitTimer.unref?.();
  }

  private async doInit(): Promise<void> {
    // Prefer playwright-extra + stealth plugin (patches navigator.webdriver,
    // WebGL fingerprint, navigator.plugins, chrome.runtime, iframe
    // contentWindow detection). Vercel's bot WAF grades these aggressively —
    // without stealth, the challenge "passes" (title changes) but no auth
    // cookie is set and every fetch 429s. marinetrafficBrowser.ts uses the
    // same pattern for Cloudflare; both deps are already in package.json.
    let pw: PwModule;
    let stealthEnabled = false;
    try {
      const peId = 'playwright-extra';
      const peMod = (await import(peId)) as unknown as PwModule & {
        chromium: { use: (plugin: unknown) => void };
      };
      try {
        const stealthId = 'puppeteer-extra-plugin-stealth';
        const stealthMod = (await import(stealthId)) as { default: () => unknown };
        peMod.chromium.use(stealthMod.default());
        stealthEnabled = true;
      } catch (stealthErr) {
        log.warn(
          { err: (stealthErr as Error).message },
          'centralwatch: playwright-extra found but stealth plugin missing — running without it',
        );
      }
      pw = peMod;
    } catch {
      try {
        const moduleId = 'playwright';
        const mod = (await import(moduleId)) as unknown as PwModule;
        pw = mod;
      } catch (err) {
        log.warn(
          { err: (err as Error).message },
          'playwright not installed — centralwatch image proxy will serve placeholder only',
        );
        this.ready = false;
        return;
      }
    }

    log.info({ stealthEnabled }, 'centralwatch: launching headless chromium...');

    const browser = (await pw.chromium.launch({
      headless: true,
      args: [
        '--disable-blink-features=AutomationControlled',
        '--no-sandbox',
        '--disable-cache',
        '--disk-cache-size=0',
        '--disable-background-networking',
        // --disable-backing-store-limit was here to keep offscreen <img>
        // content rendered for fetchImagesBatchViaDom. That path is dead —
        // Central Watch now requires an x-wt-token header the DOM loader
        // can't set, so every caller uses fetchImagesBatch instead. The flag
        // outlived its purpose and all it does now is remove Chromium's cap
        // on backing-store memory in a browser we keep alive for the life of
        // the process. Dropped so the default cap applies again.
        '--aggressive-cache-discard',
      ],
    })) as {
      newContext: (opts: Record<string, unknown>) => Promise<unknown>;
      close: () => Promise<void>;
    };

    // Everything from here to the solve loop can throw, and until it does the
    // browser is only referenced by this local — a throw used to leave a
    // headless Chromium running with nothing holding a handle to it.
    type CwContext = {
      newPage: () => Promise<unknown>;
      cookies: (url: string) => Promise<Array<{ name: string }>>;
      close: () => Promise<void>;
      newCDPSession: (page: unknown) => Promise<{
        send: (cmd: string) => Promise<void>;
        detach: () => Promise<void>;
      }>;
    };
    type CwPage = {
      addInitScript: (script: string) => Promise<void>;
      goto: (url: string, opts: { timeout: number; waitUntil?: string }) => Promise<unknown>;
      waitForFunction: (
        fn: string,
        arg: unknown,
        opts: { timeout: number },
      ) => Promise<unknown>;
      waitForTimeout: (ms: number) => Promise<void>;
      title: () => Promise<string>;
      evaluate: <T>(fn: string | ((...args: unknown[]) => T), arg?: unknown) => Promise<T>;
      close: () => Promise<void>;
    };
    let context: CwContext;
    let page: CwPage;
    try {
      context = (await browser.newContext({
        userAgent:
          'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36',
        viewport: { width: 1920, height: 1080 },
        locale: 'en-AU',
        timezoneId: 'Australia/Sydney',
      })) as CwContext;

      page = (await context.newPage()) as CwPage;

      await page.addInitScript(
        'Object.defineProperty(navigator, "webdriver", {get: () => undefined})',
      );
    } catch (err) {
      await closeQuietly(browser);
      throw err;
    }

    // Run the landing+prewarm sequence up to 3 times. Vercel sometimes lets
    // the title flip ("solved") without actually dropping the auth cookie —
    // we treat cookieCount===0 as a failed solve and retry. cookieCount > 0
    // is our success signal (mirrors marinetraffic's cf_clearance check).
    let cookieNames: string[] = [];
    let solved = false;
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        const landing = (await page.goto(VERCEL_LANDING_URL, {
          timeout: 45000,
          waitUntil: 'domcontentloaded',
        })) as { status?: () => number } | null;
        const landingStatus =
          landing && typeof landing.status === 'function' ? landing.status() : null;
        try {
          await page.waitForFunction(
            '() => !document.title.includes("Vercel") && !document.title.includes("Security")',
            undefined,
            { timeout: 30000 },
          );
        } catch {
          const title = await page.title();
          log.warn(
            { attempt, title },
            'centralwatch: vercel challenge title-wait timeout',
          );
        }
        await page.waitForTimeout(2000);
        const landingPage = await describePage(page);
        // Pre-warm the API endpoint: navigating the page to /au/api/cameras
        // forces the WAF to solve for that path too. The landing solve does
        // not transfer to the API path on its own, and every fetchJson call
        // would otherwise get a 429 + Vercel HTML body.
        try {
          await page.goto(API_PREWARM_URL, {
            timeout: 30000,
            waitUntil: 'domcontentloaded',
          });
          try {
            await page.waitForFunction(
              '() => !document.title.includes("Vercel") && !document.title.includes("Security")',
              undefined,
              { timeout: 20000 },
            );
          } catch {
            // JSON pages may have a URL-as-title in some browsers — not fatal.
          }
          await page.waitForTimeout(1000);
        } catch (err) {
          log.warn(
            { attempt, err: (err as Error).message },
            'centralwatch: api prewarm failed',
          );
        }
        const cookies = await context.cookies('https://centralwatch.watchtowers.io');
        cookieNames = cookies.map((c) => c.name);
        if (cookies.length > 0) {
          log.info(
            { attempt, cookieCount: cookies.length, cookieNames },
            'centralwatch: browser ready',
          );
          solved = true;
          break;
        }
        // Say what the page actually was. "Passed the title check" only
        // means the title doesn't mention Vercel: a block page or a failed
        // challenge passes it too, and without this the log can't tell them
        // apart.
        log.warn(
          {
            attempt,
            landing: { status: landingStatus, ...landingPage },
            afterPrewarm: await describePage(page),
          },
          'centralwatch: challenge passed title-check but no cookies set — retrying',
        );
        // Brief backoff before retrying — Vercel sometimes blocks rapid re-tries.
        await page.waitForTimeout(3000);
      } catch (err) {
        log.warn(
          { attempt, err: (err as Error).message },
          'centralwatch: failed to load landing page',
        );
      }
    }

    if (!solved) {
      log.warn(
        { cookieNames },
        'centralwatch: gave up after 3 attempts — degrading to cache-only',
      );
      await closeQuietly(page, context, browser);
      this.ready = false;
      // A boot-time flake used to be terminal: nothing ever called init()
      // again, so the cameras stayed frozen until a pm2 restart.
      this.scheduleReinit();
      return;
    }

    this.pw = pw;
    this.browser = browser;
    this.context = context;
    this.page = page;
    this.ready = true;
    // A clean solve clears the penalty, so an outage followed by a recovery
    // doesn't leave the next failure waiting out a half-hour backoff.
    this.reinitBackoffMs = REINIT_BACKOFF_MS;

    // Start the periodic maintenance timers. They're best-effort — any
    // failure is logged and the next interval tries again.
    this.challengeRefreshTimer = setInterval(
      () => void this.refreshChallenge(),
      CHALLENGE_REFRESH_INTERVAL_MS,
    );
    this.cdpClearTimer = setInterval(
      () => void this.clearBrowserCache(),
      CDP_CACHE_CLEAR_INTERVAL_MS,
    );
  }

  /**
   * Serialise calls into the Page so we never have two concurrent
   * `evaluate()` invocations stepping on each other. Python's queue gives
   * us this for free; on Node we need an explicit mutex.
   */
  private async runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    const prev = this.mutex;
    let release!: () => void;
    const next = new Promise<void>((res) => {
      release = res;
    });
    // Chain on both fulfil + reject so a predecessor that rejected doesn't
    // poison every later call (next always resolves via release() below).
    this.mutex = prev.then(() => next, () => next);
    try {
      await prev;
      return await fn();
    } finally {
      release();
    }
  }

  /**
   * Wrap a `page.evaluate` call so a Vercel-WAF navigation that destroys
   * the JS context mid-evaluate doesn't lose the request. The error
   * "Execution context was destroyed, most likely because of a navigation"
   * is benign — the page has navigated to (or away from) the challenge,
   * and the new context is usually ready in a second or two.
   *
   * Strategy: catch that specific error, give the page a beat to settle,
   * and retry the same script once. Anything else propagates so the
   * caller's existing `catch` keeps logging non-context errors normally.
   */
  private async evaluateWithRetry<T>(script: string): Promise<T> {
    const page = this.page as {
      evaluate: <R>(fn: string) => Promise<R>;
      waitForLoadState?: (state: string, opts?: { timeout: number }) => Promise<void>;
      waitForTimeout: (ms: number) => Promise<void>;
    };
    try {
      return await page.evaluate<T>(script);
    } catch (err) {
      const msg = (err as Error).message ?? '';
      if (!msg.includes('Execution context was destroyed')) throw err;
      log.warn(
        'centralwatch: page navigated mid-evaluate (likely Vercel WAF) — retrying once after settle',
      );
      // Best-effort wait for the new doc to be ready. Both
      // waitForLoadState and waitForTimeout are present on Playwright
      // pages; we already cast loosely above.
      try {
        if (typeof page.waitForLoadState === 'function') {
          await page.waitForLoadState('domcontentloaded', { timeout: 10000 });
        }
      } catch {
        // ignore — fall through to the timed wait
      }
      await page.waitForTimeout(1000);
      return page.evaluate<T>(script);
    }
  }

  async fetchJson(url: string, timeoutMs = 20000): Promise<unknown | null> {
    if (!this.isReady()) return null;
    return this.runExclusive(async () => {
      // IIFE with values baked into the string. Playwright's
      // `page.evaluate(string, arg)` ignores the second argument when
      // the first is a string (it evaluates the string as an expression
      // and returns its value). Bake `url` + `timeout` directly so the
      // call is unambiguous.
      const script = `(async () => {
        const url = ${JSON.stringify(url)};
        const timeout = ${JSON.stringify(timeoutMs)};
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), timeout);
        try {
          const resp = await fetch(url, { signal: controller.signal, credentials: 'include' });
          clearTimeout(timer);
          const ct = resp.headers.get('content-type') || '';
          if (!resp.ok) {
            // Capture a body-preview when the response is non-2xx so
            // operators can tell whether it's a Vercel block page or
            // a real upstream HTTP error.
            const bodyText = (await resp.text()).slice(0, 300);
            return { ok: false, status: resp.status, contentType: ct, bodyPreview: bodyText };
          }
          // Some Vercel WAF challenge responses come back as 200 + HTML.
          // Detect that and surface as ok:false so we don't try to JSON.parse it.
          if (!ct.includes('json')) {
            const bodyText = (await resp.text()).slice(0, 300);
            return { ok: false, status: resp.status, contentType: ct, bodyPreview: bodyText };
          }
          const data = await resp.json();
          return { ok: true, status: resp.status, data };
        } catch (e) {
          clearTimeout(timer);
          return { ok: false, error: String(e && e.message ? e.message : e) };
        }
      })()`;
      try {
        const result = await this.evaluateWithRetry<{
          ok: boolean;
          status?: number;
          contentType?: string;
          bodyPreview?: string;
          data?: unknown;
          error?: string;
        }>(script);
        if (result && result.ok) return result.data ?? null;
        log.warn(
          {
            url,
            status: result?.status,
            contentType: result?.contentType,
            bodyPreview: result?.bodyPreview,
            err: result?.error,
          },
          'centralwatch browser fetchJson failed',
        );
        return null;
      } catch (err) {
        log.warn(
          { err: (err as Error).message, url },
          'centralwatch browser fetchJson threw',
        );
        return null;
      }
    });
  }

  /**
   * Mint a Central Watch "view token" for each camera id. The image endpoint
   * (/au/api/cameras/{id}/image/{ts}) 403s "Access denied" without one: the app
   * POSTs /au/api/cameras/{id}/view-token to get { token, exp } (exp in unix
   * seconds, ~10 min TTL) and sends the token as the `x-wt-token` request header
   * on the image GET. Tokens are per-camera and reusable until exp. Returns a
   * map id -> { token, exp }; ids that failed to mint are omitted.
   */
  async mintViewTokens(
    cameraIds: string[],
  ): Promise<Record<string, { token: string; exp: number }>> {
    if (!this.isReady() || cameraIds.length === 0) return {};
    return this.runExclusive(async () => {
      const ids = cameraIds.slice(0, 200);
      const script = `(async () => {
        const ids = ${JSON.stringify(ids)};
        const results = await Promise.allSettled(ids.map(async (id) => {
          const controller = new AbortController();
          const timer = setTimeout(() => controller.abort(), 15000);
          try {
            const resp = await fetch('/au/api/cameras/' + id + '/view-token', { method: 'POST', credentials: 'include', signal: controller.signal });
            clearTimeout(timer);
            if (!resp.ok) return { id, ok: false, status: resp.status };
            const j = await resp.json();
            if (j && typeof j.token === 'string') return { id, ok: true, token: j.token, exp: (typeof j.exp === 'number' ? j.exp : 0) };
            return { id, ok: false };
          } catch (e) { clearTimeout(timer); return { id, ok: false, error: String(e && e.message ? e.message : e) }; }
        }));
        return results.map(r => r.status === 'fulfilled' ? r.value : { id: null, ok: false });
      })()`;
      const out: Record<string, { token: string; exp: number }> = {};
      try {
        const results = await this.evaluateWithRetry<
          Array<{ id: string | null; ok: boolean; token?: string; exp?: number; status?: number }>
        >(script);
        let failures = 0;
        for (const r of results || []) {
          if (r && r.ok && r.id && r.token) out[r.id] = { token: r.token, exp: r.exp ?? 0 };
          else failures++;
        }
        if (failures > 0) {
          log.warn(
            { minted: Object.keys(out).length, failures },
            'centralwatch: some view-token mints failed',
          );
        }
      } catch (err) {
        log.warn({ err: (err as Error).message }, 'centralwatch mintViewTokens threw');
      }
      return out;
    });
  }

  async fetchImage(
    url: string,
    timeoutMs = 15000,
  ): Promise<{ bytes: Buffer; contentType: string } | null> {
    if (!this.isReady()) return null;
    return this.runExclusive(async () => {
      try {
        // IIFE with baked values — see fetchJson for why string-form
        // evaluate's second-arg is ignored.
        const script = `(async () => {
          const url = ${JSON.stringify(url)};
          const timeout = ${JSON.stringify(timeoutMs)};
          const controller = new AbortController();
          const timer = setTimeout(() => controller.abort(), timeout);
          try {
            const resp = await fetch(url, { signal: controller.signal, credentials: 'include' });
            clearTimeout(timer);
            if (!resp.ok) return { ok: false, status: resp.status };
            const blob = await resp.blob();
            if (!blob.type.startsWith('image/')) return { ok: false, status: resp.status, type: blob.type };
            const buf = await blob.arrayBuffer();
            const bytes = new Uint8Array(buf);
            let binary = '';
            for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
            const dataUrl = 'data:' + blob.type + ';base64,' + btoa(binary);
            return { ok: true, status: resp.status, contentType: blob.type, size: blob.size, data: dataUrl };
          } catch (e) {
            clearTimeout(timer);
            return { ok: false, error: String(e && e.message ? e.message : e) };
          }
        })()`;
        const result = await this.evaluateWithRetry<{
          ok: boolean;
          status?: number;
          contentType?: string;
          size?: number;
          data?: string;
          error?: string;
        }>(script);
        if (result && result.ok && result.data) {
          const dataUrl = result.data;
          const commaIdx = dataUrl.indexOf(',');
          if (commaIdx < 0) return null;
          const b64 = dataUrl.slice(commaIdx + 1);
          const bytes = Buffer.from(b64, 'base64');
          return {
            bytes,
            contentType: result.contentType ?? 'image/jpeg',
          };
        }
        return null;
      } catch (err) {
        log.warn(
          { err: (err as Error).message, url },
          'centralwatch browser fetchImage threw',
        );
        return null;
      }
    });
  }

  /**
   * Batch fetch via DOM <img> elements.
   *
   * Mirrors python `_browser_dom_batch_fetch_images` (Phase 1 of the
   * `_continuous_cw_image_worker` two-phase strategy). The point of this
   * path is the request profile: an `<img>` element load sends
   * `Sec-Fetch-Dest: image` while a page-context `fetch()` sends
   * `Sec-Fetch-Dest: empty`. Most rate limiters / WAFs treat them
   * differently, and the CW site itself loads images this way — so this
   * profile cannot be rate-limited without breaking the site.
   *
   * Per-image flow (inside page.evaluate):
   *   1. Append <img crossOrigin="anonymous" src=...> to the document.
   *   2. Wait for load/error, 15s timeout, all images race in parallel
   *      via Promise.allSettled.
   *   3. On load: paint to a hidden <canvas> and toDataURL('image/jpeg')
   *      to recover bytes back across the page boundary.
   *   4. Clean up the <img> (and the shared canvas at the end) so DOM
   *      state doesn't leak between calls.
   *
   * Failures don't throw — each image returns `{id, ok: false, error}`
   * matching the python pattern. Status codes aren't available here
   * (the browser only exposes load/error events for cross-origin
   * <img>), so callers that need HTTP status must use fetchImagesBatch.
   */
  async fetchImagesBatchViaDom(
    images: BatchImageInput[],
    timeoutMs = 60000,
  ): Promise<BatchImageResult[]> {
    if (!this.isReady() || images.length === 0) return [];
    return this.runExclusive(async () => {
      const imageList = images.map((i) => [i.id, i.url]);
      try {
        const script = `(async () => {
          const imageList = ${JSON.stringify(imageList)};
          return await (async (imageList) => {
            const PER_IMAGE_TIMEOUT = 15000;
            // Shared hidden canvas — created once, cleaned up at end.
            const canvas = document.createElement('canvas');
            canvas.style.display = 'none';
            document.body.appendChild(canvas);
            const ctx = canvas.getContext('2d');
            const settled = await Promise.allSettled(imageList.map(([id, url]) => {
              return new Promise((resolve) => {
                const img = document.createElement('img');
                img.crossOrigin = 'anonymous';
                img.style.display = 'none';
                let done = false;
                const finish = (result) => {
                  if (done) return;
                  done = true;
                  try { img.remove(); } catch (e) { /* ignore */ }
                  resolve(result);
                };
                const timer = setTimeout(() => {
                  finish({ id, ok: false, error: 'timeout' });
                }, PER_IMAGE_TIMEOUT);
                img.addEventListener('load', () => {
                  clearTimeout(timer);
                  try {
                    canvas.width = img.naturalWidth || img.width;
                    canvas.height = img.naturalHeight || img.height;
                    if (!canvas.width || !canvas.height) {
                      finish({ id, ok: false, error: 'zero-size image' });
                      return;
                    }
                    ctx.drawImage(img, 0, 0);
                    // toDataURL is sync and survives canvas re-use better
                    // than toBlob's callback when images race.
                    const dataUrl = canvas.toDataURL('image/jpeg', 0.92);
                    finish({ id, ok: true, contentType: 'image/jpeg', data: dataUrl });
                  } catch (e) {
                    finish({ id, ok: false, error: 'canvas-tainted: ' + String(e) });
                  }
                });
                img.addEventListener('error', () => {
                  clearTimeout(timer);
                  finish({ id, ok: false, error: 'load-error' });
                });
                document.body.appendChild(img);
                img.src = url;
              });
            }));
            try { canvas.remove(); } catch (e) { /* ignore */ }
            return settled.map((r, i) => {
              if (r.status === 'fulfilled') return r.value;
              return { id: imageList[i] ? imageList[i][0] : null, ok: false, error: String(r.reason) };
            });
          })(imageList);
        })()`;
        const results = await this.evaluateWithRetry<BatchImageResultJs[]>(script);
        const out: BatchImageResult[] = [];
        for (const r of results || []) {
          if (r && r.ok && r.data) {
            const commaIdx = r.data.indexOf(',');
            if (commaIdx < 0) {
              out.push({ id: r.id ?? null, ok: false });
              continue;
            }
            const b64 = r.data.slice(commaIdx + 1);
            const bytes = Buffer.from(b64, 'base64');
            const result: BatchImageResult = {
              id: r.id ?? null,
              ok: true,
              bytes,
              contentType: r.contentType ?? 'image/jpeg',
            };
            if (r.size !== undefined) result.size = r.size;
            out.push(result);
          } else {
            const result: BatchImageResult = {
              id: r?.id ?? null,
              ok: false,
            };
            if (r?.error !== undefined) result.error = r.error;
            out.push(result);
          }
        }
        // timeoutMs reserved for a future page.evaluate-level guard.
        void timeoutMs;
        return out;
      } catch (err) {
        log.warn(
          { err: (err as Error).message, count: images.length },
          'centralwatch browser DOM batch fetch threw',
        );
        return [];
      }
    });
  }

  /**
   * Batch fetch via fetch() — gives us HTTP status codes per item so
   * caller can implement retry/backoff. Mirrors python `batch_images`.
   */
  async fetchImagesBatch(
    images: BatchImageInput[],
    timeoutMs = 60000,
  ): Promise<BatchImageResult[]> {
    if (!this.isReady() || images.length === 0) return [];
    return this.runExclusive(async () => {
      const imageList = images.map((i) => [i.id, i.url, i.token ?? '']);
      try {
        const script = `(async () => {
          const imageList = ${JSON.stringify(imageList)};
          const TIMEOUT = 15000;
          const results = await Promise.allSettled(imageList.map(async ([id, url, token]) => {
            const controller = new AbortController();
            const timer = setTimeout(() => controller.abort(), TIMEOUT);
            try {
              const headers = token ? { 'x-wt-token': token } : {};
              const resp = await fetch(url, { signal: controller.signal, credentials: 'include', headers });
              clearTimeout(timer);
              if (!resp.ok) {
                const ra = resp.headers.get('Retry-After');
                return { id, ok: false, status: resp.status, retryAfter: ra ? (parseInt(ra) || null) : null };
              }
              const blob = await resp.blob();
              if (!blob.type.startsWith('image/')) return { id, ok: false, type: blob.type };
              const buf = await blob.arrayBuffer();
              const bytes = new Uint8Array(buf);
              let binary = '';
              for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
              const dataUrl = 'data:' + blob.type + ';base64,' + btoa(binary);
              return { id, ok: true, contentType: blob.type, size: blob.size, data: dataUrl };
            } catch (e) {
              clearTimeout(timer);
              return { id, ok: false, error: String(e && e.message ? e.message : e) };
            }
          }));
          return results.map(r => r.status === 'fulfilled' ? r.value : { id: null, ok: false, error: String(r.reason) });
        })()`;
        const results = await this.evaluateWithRetry<BatchImageResultJs[]>(script);
        const out: BatchImageResult[] = [];
        for (const r of results || []) {
          if (r && r.ok && r.data) {
            const commaIdx = r.data.indexOf(',');
            if (commaIdx < 0) {
              out.push({ id: r.id ?? null, ok: false });
              continue;
            }
            const b64 = r.data.slice(commaIdx + 1);
            const bytes = Buffer.from(b64, 'base64');
            const result: BatchImageResult = {
              id: r.id ?? null,
              ok: true,
              bytes,
              contentType: r.contentType ?? 'image/jpeg',
            };
            if (r.size !== undefined) result.size = r.size;
            out.push(result);
          } else {
            const result: BatchImageResult = {
              id: r?.id ?? null,
              ok: false,
            };
            if (r?.status !== undefined) result.status = r.status;
            if (r?.retryAfter !== undefined && r.retryAfter !== null)
              result.retryAfter = r.retryAfter;
            if (r?.error !== undefined) result.error = r.error;
            out.push(result);
          }
        }
        // Hint the timeout to make eslint-noUnusedLocals happy. Future
        // expansion may push timeoutMs into the page-side script.
        void timeoutMs;
        return out;
      } catch (err) {
        log.warn(
          { err: (err as Error).message, count: images.length },
          'centralwatch browser batch fetch threw',
        );
        return [];
      }
    });
  }

  private async refreshChallenge(): Promise<void> {
    if (!this.ready || this.shuttingDown) return;
    // Set by the 0-cookie path below, acted on after the mutex is released:
    // teardown() clears the very timer this is running on, so it must not
    // happen while the exclusive section still expects a live page.
    let relaunch = false;
    await this.runExclusive(async () => {
      const page = this.page as {
        goto: (url: string, opts: { timeout: number; waitUntil?: string }) => Promise<unknown>;
        waitForFunction: (
          fn: string,
          arg: unknown,
          opts: { timeout: number },
        ) => Promise<unknown>;
        waitForTimeout: (ms: number) => Promise<void>;
      };
      const context = this.context as {
        cookies: (url: string) => Promise<Array<{ name: string }>>;
      };
      try {
        const landing = (await page.goto(VERCEL_LANDING_URL, {
          timeout: 45000,
          waitUntil: 'domcontentloaded',
        })) as { status?: () => number } | null;
        const landingStatus =
          landing && typeof landing.status === 'function' ? landing.status() : null;
        try {
          await page.waitForFunction(
            '() => !document.title.includes("Vercel")',
            undefined,
            { timeout: 30000 },
          );
        } catch {
          // title-wait timeout is non-fatal — cookie check below is authoritative
        }
        await page.waitForTimeout(2000);
        // Re-prewarm the API path so /au/api/cameras stays WAF-solved.
        try {
          await page.goto(API_PREWARM_URL, {
            timeout: 30000,
            waitUntil: 'domcontentloaded',
          });
          await page.waitForTimeout(1000);
        } catch {
          // best-effort
        }
        const cookies = await context.cookies('https://centralwatch.watchtowers.io');
        if (cookies.length === 0) {
          // A refresh that drops all cookies is worse than skipping the
          // refresh — fetchJson will start 429ing immediately. The session is
          // unusable, so throw the browser away and start a fresh one rather
          // than keeping a Chromium resident that can no longer fetch.
          log.warn('centralwatch: refresh produced 0 cookies — re-launching the browser');
          this.ready = false;
          relaunch = true;
          return;
        }
        log.info(
          { cookieCount: cookies.length },
          'centralwatch: browser session refreshed',
        );
      } catch (err) {
        log.warn(
          { err: (err as Error).message },
          'centralwatch: browser session refresh failed',
        );
      }
    });
    if (relaunch) {
      await this.teardown();
      this.scheduleReinit();
    }
  }

  private async clearBrowserCache(): Promise<void> {
    if (!this.ready || this.shuttingDown) return;
    await this.runExclusive(async () => {
      try {
        const context = this.context as {
          newCDPSession: (page: unknown) => Promise<{
            send: (cmd: string) => Promise<void>;
            detach: () => Promise<void>;
          }>;
        };
        const cdp = await context.newCDPSession(this.page);
        await cdp.send('Network.clearBrowserCache');
        await cdp.detach();
      } catch {
        // best-effort
      }
    });
  }

  async shutdown(): Promise<void> {
    this.shuttingDown = true;
    this.ready = false;
    if (this.reinitTimer) {
      clearTimeout(this.reinitTimer);
      this.reinitTimer = null;
    }
    if (this.challengeRefreshTimer) {
      clearInterval(this.challengeRefreshTimer);
      this.challengeRefreshTimer = null;
    }
    if (this.cdpClearTimer) {
      clearInterval(this.cdpClearTimer);
      this.cdpClearTimer = null;
    }
    try {
      const page = this.page as { close?: () => Promise<void> } | null;
      if (page?.close) await page.close();
    } catch {
      // ignore
    }
    try {
      const context = this.context as { close?: () => Promise<void> } | null;
      if (context?.close) await context.close();
    } catch {
      // ignore
    }
    try {
      const browser = this.browser as { close?: () => Promise<void> } | null;
      if (browser?.close) await browser.close();
    } catch {
      // ignore
    }
    this.page = null;
    this.context = null;
    this.browser = null;
    this.pw = null;
    log.info('centralwatch: browser shut down');
  }

  /** Test hook — force the ready flag without launching a real browser. */
  _testSetReady(ready: boolean): void {
    this.ready = ready;
  }

  /** Test hook — replace the underlying page with a stub. */
  _testSetPage(page: unknown): void {
    this.page = page;
  }
}

export const centralwatchBrowser = new CentralwatchBrowser();
export type CentralwatchBrowserType = typeof centralwatchBrowser;
