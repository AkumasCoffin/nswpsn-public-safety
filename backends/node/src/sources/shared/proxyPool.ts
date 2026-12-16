/**
 * A rotating pool of outbound proxies for a source the server's own IP is
 * blocked from.
 *
 * Built for Essential Energy, whose outage feed sits behind Cloudflare and
 * 403s the web host. The proxies are free public ones, so they are treated as
 * untrusted transport only:
 *   - only plain, public GETs go through them: no cookies, no keys, no auth
 *     headers (the callers send none, and undici keeps no cookie jar);
 *   - TLS is verified end to end, so a proxy sees the host name and nothing
 *     else, and cannot alter the body without the request failing;
 *   - addresses never leave the process: logs and stats carry counts only.
 *
 * Behaviour:
 *   - sticky: the proxy that worked last is used again, so a healthy pool
 *     makes one upstream connection per poll, not a scatter;
 *   - a failure (refused, timeout, 4xx/5xx, body the caller rejects) benches
 *     that proxy for BENCH_MS and moves on, up to MAX_TRIES per request;
 *   - DEAD_AFTER failures in a row mark it dead;
 *   - every RECHECK_EVERY_MS a background pass re-reads the list file (when it
 *     changed on disk) and re-tests benched proxies whose bench has run out,
 *     and dead ones every DEAD_RECHECK_MS, against the caller's check URL.
 *
 * The list is a file outside git (its path comes from config.ts), one proxy URL
 * per line: http://, https://, socks4://, socks5:// or socks5h://. Lines
 * starting with # are ignored.
 */
import { promises as fs } from 'node:fs';
import * as net from 'node:net';
import * as tls from 'node:tls';
import { Agent, ProxyAgent, type Dispatcher } from 'undici';
import { SocksClient } from 'socks';
import { fetchRaw, type FetchOptions } from './http.js';
import { log } from '../../lib/log.js';

const BENCH_MS = 30 * 60 * 1000;
const DEAD_AFTER = 5;
const DEAD_RECHECK_MS = 6 * 60 * 60 * 1000;
const RECHECK_EVERY_MS = 15 * 60 * 1000;
const RECHECK_BATCH = 40;
const RECHECK_CONCURRENCY = 8;
const MAX_TRIES = 3;
const SOCKS_TIMEOUT_MS = 10_000;

type ProxyState = 'healthy' | 'benched' | 'dead';

interface Entry {
  url: string;
  dispatcher: Dispatcher | null;
  state: ProxyState;
  fails: number;
  benchedUntil: number;
  lastCheckAt: number;
  lastOkAt: number;
}

export interface ProxyPoolStats {
  /** False when no list file is configured: the source fetches directly. */
  configured: boolean;
  total: number;
  healthy: number;
  benched: number;
  dead: number;
  /** Seconds since a request through the pool last succeeded. */
  last_success_age_secs: number | null;
  /** Seconds since the background recheck last ran. */
  last_recheck_age_secs: number | null;
  /** Seconds since the list file was last (re)loaded. */
  last_reload_age_secs: number | null;
  /** Requests answered through a proxy / refused by every proxy tried, since boot. */
  requests_ok: number;
  requests_failed: number;
  /** Last failure, without the proxy's address. */
  last_error: string | null;
}

/** Parse a list file. Unknown schemes and junk lines are skipped. */
export function parseProxyList(text: string): string[] {
  const out = new Set<string>();
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith('#')) continue;
    try {
      const u = new URL(line);
      if (!/^(https?|socks4a?|socks5h?):$/.test(u.protocol)) continue;
      // An explicit port, even the scheme's default (which URL drops).
      if (!u.hostname || !/:\d+\/?$/.test(line)) continue;
      out.add(line);
    } catch {
      // not a URL
    }
  }
  return [...out];
}

/**
 * An undici dispatcher that tunnels through a SOCKS proxy, then does TLS to
 * the target itself (certificate checked as usual). socks5h and socks4a hand
 * the host name to the proxy to resolve; socks5 and socks4 resolve locally
 * in the socks library only when given an IP, so we always pass the name.
 */
function socksDispatcher(u: URL): Dispatcher {
  const type = u.protocol.startsWith('socks4') ? 4 : 5;
  return new Agent({
    connect: (opts, cb) => {
      const port = Number(opts.port) || (opts.protocol === 'https:' ? 443 : 80);
      SocksClient.createConnection({
        proxy: {
          host: u.hostname,
          port: Number(u.port),
          type,
          ...(u.username ? { userId: decodeURIComponent(u.username) } : {}),
          ...(u.password ? { password: decodeURIComponent(u.password) } : {}),
        },
        command: 'connect',
        destination: { host: opts.hostname, port },
        timeout: SOCKS_TIMEOUT_MS,
      })
        .then(({ socket }) => {
          if (opts.protocol !== 'https:') {
            cb(null, socket);
            return;
          }
          const name = opts.servername || opts.hostname;
          // SNI can't carry an IP; the certificate is still checked against it.
          const secure = tls.connect({
            socket,
            ...(net.isIP(name) ? { host: name } : { servername: name }),
            ALPNProtocols: ['http/1.1'],
          });
          secure.once('secureConnect', () => cb(null, secure));
          secure.once('error', (err) => cb(err, null));
        })
        .catch((err: Error) => cb(err, null));
    },
  });
}

function makeDispatcher(url: string): Dispatcher {
  const u = new URL(url);
  if (u.protocol.startsWith('socks')) return socksDispatcher(u);
  return new ProxyAgent(url);
}

/** A failure message with any proxy address taken out. */
function scrub(msg: string, proxyUrl: string): string {
  let out = msg;
  try {
    const u = new URL(proxyUrl);
    out = out.split(u.host).join('<proxy>').split(u.hostname).join('<proxy>');
  } catch {
    // ignore
  }
  // Belt and braces: the upstream is a host name, so any IP in a message is
  // a proxy's (or a hop behind it).
  return out.replace(/\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b/g, '<ip>').slice(0, 200);
}

export interface ProxyPoolOptions {
  /** Short name for logs. */
  name: string;
  /** The list file's path, read on every use (unset or blank: no pool). */
  file: () => string | null | undefined;
  /** What the background recheck fetches through each proxy. */
  checkUrl: string;
  /** Headers for every request (no credentials). */
  headers: Record<string, string>;
  /** Accept or reject a 2xx body; a rejection counts as that proxy failing. */
  validate: (body: string) => boolean;
  /** Larger bodies are refused, as a proxy failure. */
  maxBytes?: number;
}

export class ProxyPool {
  private entries: Entry[] = [];
  private cursor = 0;
  private fileMtimeMs = 0;
  private loadedAt = 0;
  private recheckAt = 0;
  private lastOkAt = 0;
  private requestsOk = 0;
  private requestsFailed = 0;
  private lastError: string | null = null;
  private timer: NodeJS.Timeout | null = null;
  private rechecking = false;

  constructor(private readonly opts: ProxyPoolOptions) {}

  private get file(): string | null {
    const f = this.opts.file();
    return f && f.trim() ? f.trim() : null;
  }

  isConfigured(): boolean {
    return this.file !== null;
  }

  /** (Re)load the list when the file changed. Keeps state for proxies still listed. */
  async reload(force = false): Promise<void> {
    const file = this.file;
    if (!file) return;
    let mtime: number;
    try {
      mtime = (await fs.stat(file)).mtimeMs;
    } catch (err) {
      log.warn({ pool: this.opts.name, err: (err as Error).message }, 'proxy pool: list file unreadable');
      return;
    }
    if (!force && mtime === this.fileMtimeMs) return;
    const urls = parseProxyList(await fs.readFile(file, 'utf8'));
    const old = new Map(this.entries.map((e) => [e.url, e]));
    const next: Entry[] = [];
    for (const url of urls) {
      const prev = old.get(url);
      if (prev) {
        next.push(prev);
        old.delete(url);
        continue;
      }
      next.push({
        url,
        dispatcher: null,
        state: 'healthy',
        fails: 0,
        benchedUntil: 0,
        lastCheckAt: 0,
        lastOkAt: 0,
      });
    }
    for (const gone of old.values()) void gone.dispatcher?.close().catch(() => {});
    this.entries = next;
    this.cursor = Math.min(this.cursor, Math.max(0, next.length - 1));
    this.fileMtimeMs = mtime;
    this.loadedAt = Date.now();
    log.info({ pool: this.opts.name, proxies: next.length }, 'proxy pool: list loaded');
  }

  /** Start the background recheck. Idempotent. */
  start(): void {
    if (this.timer || !this.isConfigured()) return;
    void this.reload(true);
    this.timer = setInterval(() => void this.recheck(), RECHECK_EVERY_MS);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  private dispatcherFor(e: Entry): Dispatcher {
    if (!e.dispatcher) e.dispatcher = makeDispatcher(e.url);
    return e.dispatcher;
  }

  private markOk(e: Entry, now: number): void {
    e.state = 'healthy';
    e.fails = 0;
    e.benchedUntil = 0;
    e.lastOkAt = now;
  }

  private markFail(e: Entry, now: number): void {
    e.fails += 1;
    if (e.fails >= DEAD_AFTER) {
      e.state = 'dead';
      e.benchedUntil = now + DEAD_RECHECK_MS;
    } else {
      e.state = 'benched';
      e.benchedUntil = now + BENCH_MS;
    }
    // Drop the connection pool: a bad proxy's sockets are no use.
    const d = e.dispatcher;
    e.dispatcher = null;
    void d?.close().catch(() => {});
  }

  /** One GET through one proxy. Throws on anything but an accepted 2xx. */
  private async tryOne(
    e: Entry,
    url: string,
    timeoutMs: number,
    validate: (body: string) => boolean = this.opts.validate,
  ): Promise<string> {
    const fetchOpts: FetchOptions = {
      headers: this.opts.headers,
      timeoutMs,
      dispatcher: this.dispatcherFor(e),
    };
    const r = await fetchRaw(url, fetchOpts);
    const max = this.opts.maxBytes ?? 5 * 1024 * 1024;
    if (r.text.length > max) throw new Error(`body over ${max} bytes`);
    if (!validate(r.text)) throw new Error('unexpected body');
    return r.text;
  }

  /**
   * GET through the pool: the sticky proxy first, then the next healthy ones,
   * MAX_TRIES in all. Throws when every one tried fails, or none is healthy.
   * `validate` overrides the pool's own check for this request.
   */
  async fetchText(
    url: string,
    timeoutMs = 30_000,
    validate?: (body: string) => boolean,
  ): Promise<string> {
    if (this.entries.length === 0) await this.reload(true);
    const n = this.entries.length;
    if (n === 0) throw new Error(`${this.opts.name}: proxy list is empty`);
    let tries = 0;
    let lastErr = 'no healthy proxy';
    for (let step = 0; step < n && tries < MAX_TRIES; step++) {
      const idx = (this.cursor + step) % n;
      const e = this.entries[idx]!;
      if (e.state !== 'healthy') continue;
      tries += 1;
      try {
        const body = await this.tryOne(e, url, timeoutMs, validate);
        const now = Date.now();
        this.markOk(e, now);
        this.cursor = idx;
        this.lastOkAt = now;
        this.requestsOk += 1;
        return body;
      } catch (err) {
        lastErr = scrub((err as Error).message, e.url);
        this.markFail(e, Date.now());
      }
    }
    // Next request starts past the ones that just failed.
    this.cursor = (this.cursor + Math.max(1, tries)) % n;
    this.requestsFailed += 1;
    this.lastError = lastErr;
    throw new Error(`${this.opts.name}: ${tries} proxies tried, all failed (last: ${lastErr})`);
  }

  /** Background pass: reload the list if it changed, re-test benched / dead proxies that are due. */
  async recheck(): Promise<void> {
    if (this.rechecking) return;
    this.rechecking = true;
    try {
      await this.reload();
      const now = Date.now();
      const due = this.entries
        .filter((e) => e.state !== 'healthy' && e.benchedUntil <= now)
        .slice(0, RECHECK_BATCH);
      let i = 0;
      const worker = async (): Promise<void> => {
        while (i < due.length) {
          const e = due[i++]!;
          e.lastCheckAt = Date.now();
          try {
            await this.tryOne(e, this.opts.checkUrl, 25_000);
            this.markOk(e, Date.now());
          } catch {
            this.markFail(e, Date.now());
          }
        }
      };
      await Promise.all(Array.from({ length: RECHECK_CONCURRENCY }, worker));
      this.recheckAt = Date.now();
      const s = this.stats();
      log.info(
        { pool: this.opts.name, checked: due.length, healthy: s.healthy, benched: s.benched, dead: s.dead },
        'proxy pool: recheck done',
      );
    } catch (err) {
      log.warn({ pool: this.opts.name, err: (err as Error).message }, 'proxy pool: recheck failed');
    } finally {
      this.rechecking = false;
    }
  }

  stats(): ProxyPoolStats {
    const now = Date.now();
    const age = (t: number): number | null => (t ? Math.floor((now - t) / 1000) : null);
    const count = (s: ProxyState): number => this.entries.filter((e) => e.state === s).length;
    return {
      configured: this.isConfigured(),
      total: this.entries.length,
      healthy: count('healthy'),
      benched: count('benched'),
      dead: count('dead'),
      last_success_age_secs: age(this.lastOkAt),
      last_recheck_age_secs: age(this.recheckAt),
      last_reload_age_secs: age(this.loadedAt),
      requests_ok: this.requestsOk,
      requests_failed: this.requestsFailed,
      last_error: this.lastError,
    };
  }
}
