/**
 * The whisper endpoint rdio transcribes through, and the status the staff
 * panel reads.
 *
 *   POST /api/whisper/v1/audio/transcriptions  — rdio; forwarded to a backend
 *   GET  /api/whisper/v1/models                — rdio's probe; answered here
 *   GET  /api/whisper/status                   — staff panel + the PC watcher
 *   POST /api/whisper/drain                    — the PC watcher, before a stop
 *
 * rdio's transcripts plugin takes one base URL, so it points at
 * `<this backend>/api/whisper/v1` and services/whisperRouter.ts picks a
 * healthy faster-whisper server per call. See that module for why.
 *
 * AUTH IS TWO DIFFERENT THINGS HERE, on purpose:
 *
 *   - the transcription path keeps the ordinary site API key gate
 *     (requireApiKey, applied to every /api/ route that is not explicitly
 *     public). rdio has no login, but it does have an API key field for its
 *     whisper provider, so NSWPSN_API_KEY goes in there and no new secret has
 *     to exist. This route is deliberately NOT added to PUBLIC_ENDPOINTS: it
 *     is the one that spends GPU time.
 *   - /status and /drain ARE public to that gate, because the PC's watcher is
 *     a headless script with no session and no reason to hold the site key.
 *     They verify their own credential instead: the panel authenticates as a
 *     user, the watcher carries WHISPER_ADMIN_TOKEN. Either is accepted for
 *     status; drain takes the token only, because it is a machine action.
 *
 * NOT CONFIGURED IS NOT AN ERROR. With no WHISPER_BACKENDS set, /status
 * answers 200 with configured:false so the panel hides its card rather than
 * showing a failure for a feature that was never turned on.
 */
import { Hono, type Context } from 'hono';
import { config } from '../config.js';
import { log } from '../lib/log.js';
import { requireRole, canViewNodeData } from '../services/auth/roles.js';
import {
  whisperConfigured,
  whisperForward,
  whisperSetDrain,
  whisperStatus,
} from '../services/whisperRouter.js';
import { getPool } from '../db/pool.js';
import { readBodyCapped, secretEquals } from '../lib/safeEqual.js';

export const whisperRouter = new Hono();

/**
 * A transcription request body. rdio sends a few seconds of narrowband audio;
 * this is a sanity ceiling, not a working limit. Matches the standalone
 * router's posture of refusing before reading rather than buffering anything
 * that arrives.
 */
const MAX_AUDIO_BYTES = 25 * 1024 * 1024;

function adminAuthorised(c: { req: { header: (n: string) => string | undefined } }): boolean {
  return secretEquals(c.req.header('x-whisper-token'), config.WHISPER_ADMIN_TOKEN);
}

// ---------------------------------------------------------------------------
// The transcription path — rdio's side.
// ---------------------------------------------------------------------------

/**
 * Only the site key may spend GPU time. requireApiKey lets four credential
 * classes through, and two of them are open to anyone: a browser session token
 * is minted for any client that sends our Origin header, and any signed-in
 * account carries a JWT. This route is on the public API host, so without this
 * check it was a free transcription service. rdio's transcripts plugin sends
 * NSWPSN_API_KEY (backends/env.sample), which is the 'static' class.
 */
function isRdioCaller(c: Context): boolean {
  return c.get('authClass') === 'static';
}
function notRdio(c: Context): Response {
  return c.json({ error: 'forbidden', message: 'This route is for the radio scanner only' }, 403);
}

whisperRouter.post('/api/whisper/v1/audio/transcriptions', async (c) => {
  // No backends = the feature is off. 404 rather than 403, so an
  // unconfigured deployment gives nothing away about the endpoint existing —
  // the same posture as scanner-ingest.
  if (!whisperConfigured()) return c.notFound();
  if (!isRdioCaller(c)) return notRdio(c);

  // Checked BEFORE the body is read, so an oversize push costs nothing.
  const len = Number(c.req.header('content-length') ?? '');
  if (Number.isFinite(len) && len > MAX_AUDIO_BYTES) {
    return c.json({ error: 'body too large' }, 413);
  }

  const body = await readBodyCapped(c.req.raw, MAX_AUDIO_BYTES);
  if (body === null) return c.json({ error: 'body too large' }, 413);
  const result = await whisperForward(body, c.req.header('content-type') ?? null);

  if (result.backend === null) {
    log.error({ detail: result.detail }, 'whisper: no backend took the transcription');
    return c.json({ error: result.detail ?? 'whisper unavailable' }, result.status === 503 ? 503 : 502);
  }

  return c.body(result.body, result.status as 200, {
    ...(result.contentType ? { 'Content-Type': result.contentType } : {}),
    // Which server did it, so a transcript can be traced back to a machine
    // without reading the log.
    'X-Whisper-Backend': result.backend,
  });
});

/**
 * Answered HERE, not forwarded.
 *
 * Clients ping this before transcribing. Forwarding it would make us look down
 * whenever the preferred backend happened to be mid-restart, when in fact the
 * actual work can still be routed to the other one.
 */
whisperRouter.get('/api/whisper/v1/models', (c) => {
  if (!whisperConfigured()) return c.notFound();
  if (!isRdioCaller(c)) return notRdio(c);
  return c.json({ data: [{ id: 'whisper-router', object: 'model' }] });
});

// ---------------------------------------------------------------------------
// Operator surfaces — the staff panel and the PC's idle watcher.
// ---------------------------------------------------------------------------

/**
 * Status. The panel comes with a user session; the watcher comes with the
 * admin token and polls this for inFlight while draining, so both are let in.
 */
const statusBody = () =>
  whisperConfigured() ? whisperStatus() : { configured: false, backends: [] };

whisperRouter.get(
  '/api/whisper/status',
  // The token short-circuits the role check; anything without it falls through
  // to the normal staff gate. Written as one middleware rather than two
  // registrations of the same path, which would have depended on Hono's
  // fall-through ordering to mean "or".
  async (c, next) => {
    if (adminAuthorised(c)) return c.json(statusBody());
    return requireRole(canViewNodeData)(c, next);
  },
  (c) => c.json(statusBody()),
);

/**
 * Hourly throughput history for the staff dashboard's graphs. Read from
 * whisper_hourly (migration 098; written per-attempt by whisperStats), so
 * this is a tiny PK range scan on OUR Postgres — never the rdio DB. The
 * current hour is live in the table (upserts land as calls happen), so the
 * client needs no live-hour merge. `backend` 'none' rows = calls no backend
 * could take at all. Same auth pairing as /status.
 */
const HISTORY_MAX_HOURS = 720; // 30 days — matches the staff window pills

const historyBody = async (hours: number) => {
  if (!whisperConfigured()) return { configured: false, hours, rows: [] };
  const pool = await getPool();
  if (!pool) return { configured: true, hours, rows: [] };
  const res = await pool.query<{
    hour: string; backend: string; requests: number; failures: number; total_ms: string;
  }>(
    `SELECT hour, backend, requests, failures, total_ms
       FROM whisper_hourly
      WHERE hour >= now() - make_interval(hours => $1)
      ORDER BY hour`,
    [hours],
  );
  const rows = res.rows.map((r) => {
    const ok = r.requests - r.failures;
    return {
      hour: new Date(r.hour).toISOString(),
      backend: r.backend,
      requests: r.requests,
      failures: r.failures,
      avgMs: ok > 0 ? Math.round(Number(r.total_ms) / ok) : null,
    };
  });
  return { configured: true, hours, rows };
};

whisperRouter.get(
  '/api/whisper/history',
  async (c, next) => {
    if (adminAuthorised(c)) return next();
    return requireRole(canViewNodeData)(c, next);
  },
  async (c) => {
    let hours = Number.parseInt(c.req.query('hours') ?? '24', 10);
    if (!Number.isFinite(hours)) hours = 24;
    hours = Math.min(Math.max(hours, 1), HISTORY_MAX_HOURS);
    try {
      return c.json(await historyBody(hours));
    } catch (err) {
      log.error({ err }, '/api/whisper/history error');
      return c.json({ error: 'failed to load whisper history' }, 500);
    }
  },
);

/**
 * Drain, the first half of a clean stop on the PC.
 *
 * The watcher sets draining, polls /status until that backend's inFlight is 0,
 * and only then stops the service. Without it a stop lands on top of a
 * transcription in progress and that call simply never gets a transcript —
 * rdio does not retry one.
 */
whisperRouter.post('/api/whisper/drain', async (c) => {
  if (!adminAuthorised(c)) return c.json({ error: 'unauthorised' }, 401);
  if (!whisperConfigured()) return c.json({ error: 'whisper routing not configured' }, 404);

  let payload: { backend?: unknown; draining?: unknown };
  try {
    payload = (await c.req.json()) as typeof payload;
  } catch {
    return c.json({ error: 'invalid json' }, 400);
  }
  const name = typeof payload.backend === 'string' ? payload.backend : '';
  const draining = payload.draining !== false;

  const b = whisperSetDrain(name, draining);
  if (!b) return c.json({ error: `unknown backend ${JSON.stringify(name)}` }, 404);
  return c.json({ ok: true, backend: b.name, draining: b.draining, inFlight: b.inFlight });
});
