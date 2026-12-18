/**
 * Single source of truth for typed environment config.
 *
 * Parsed once at startup with zod; throws a descriptive error if anything
 * required is missing or malformed. Every other module imports `config`
 * from here — no `process.env` reads anywhere else.
 *
 * Mirrors the env vars the Python backend reads. As more endpoints get
 * ported, more vars get added here. Defaults match Python's defaults so
 * a single .env can drive both backends during the strangler-fig phase.
 */
import { z } from 'zod';

const Schema = z.object({
  // Port the Node server binds. Defaults to 3000, the same port the
  // python service ran on — Cloudflare Tunnel fronts api.forcequit.xyz
  // and points at this single port. Override via `PORT=` in the env.
  PORT: z
    .string()
    .default('3000')
    .transform((s) => Number.parseInt(s, 10))
    .refine((n) => Number.isFinite(n) && n > 0 && n < 65536, {
      message: 'PORT must be a valid port number',
    }),

  // dev | production | test. 'test' is added because Vitest sets
  // NODE_ENV=test by default and we want the test run to exercise the
  // real config path; tests get bucketed alongside dev for the
  // /api/health mode label.
  // The default reads Python's DEV_MODE as a fallback so the existing
  // backends/.env (which only defines DEV_MODE) drives both backends
  // without the operator setting NODE_ENV separately.
  NODE_ENV: z
    .enum(['dev', 'production', 'test'])
    .default(process.env['DEV_MODE'] === 'false' ? 'production' : 'dev'),

  // The shared static key, for the server-side callers that cannot hold a
  // session token or a named key (the Discord bot, rdio's transcripts plugin).
  // Accepted with no Origin limit and even as ?api_key=, so it is the most
  // powerful credential the backend takes.
  //
  // REQUIRED, with NO default. It used to fall back to a literal, which meant
  // the '.min(1) is required' check could never fire and a deploy whose .env
  // forgot the variable silently ran on a credential published in this repo.
  // Failing to boot is the only safe answer: there is nothing a default can
  // be that an attacker does not also know.
  NSWPSN_API_KEY: z
    .string({ error: 'NSWPSN_API_KEY is required — set it in backends/.env (there is no default)' })
    .min(1, 'NSWPSN_API_KEY is required — set it in backends/.env (there is no default)'),

  // Browser session tokens (services/auth/browserToken.ts): what a page holds
  // instead of NSWPSN_API_KEY. This secret signs them, so it is what stands
  // between the public and a forged session token.
  //
  // REQUIRED, for the same reason as the key above: it used to be derived from
  // NSWPSN_API_KEY when unset. That key is no longer served to browsers, but it
  // still sits in every server-side consumer's config and in this repo's
  // history, so deriving from it signed session tokens with a shared secret.
  // TTL is the token lifetime; the mint budget is per address per 10 min.
  BROWSER_TOKEN_SECRET: z
    .string({ error: 'BROWSER_TOKEN_SECRET is required — generate one with `openssl rand -hex 32`' })
    .min(16, 'BROWSER_TOKEN_SECRET must be at least 16 characters'),
  BROWSER_TOKEN_TTL_SECS: z.coerce.number().int().min(60).max(86_400).default(900),
  SESSION_MINT_PER_10MIN: z.coerce.number().int().positive().default(60),

  // Postgres connection string. Optional during W1 because /api/health
  // and /api/config don't touch the DB; gets enforced in later weeks
  // when the archive layer comes online.
  DATABASE_URL: z.string().url().optional(),

  // Tunable log level for pino. trace|debug|info|warn|error|fatal.
  LOG_LEVEL: z
    .enum(['trace', 'debug', 'info', 'warn', 'error', 'fatal'])
    .default('info'),

  // Where LiveStore dumps its in-memory snapshots so a restart doesn't
  // empty the live cache. One JSON file per source under this dir.
  // Atomic writes via temp-file + rename, so the file on disk is always
  // either the previous snapshot or a complete current one.
  STATE_DIR: z.string().default('./state'),

  // Root for user-uploaded files (incident photos). Must be inside the
  // Apache webroot: the repo IS the webroot, so the default resolves to
  // <repo>/uploads and files land at ausaware.forcequit.xyz/uploads/...
  // (backend cwd is backends/node, hence the ../..).
  UPLOADS_DIR: z.string().default('../../uploads'),

  // --- Gridded weather (the Windy-style map field) -----------------------
  // These three multiply out into the Open-Meteo bill, so they live together.
  // sources/weatherGrid.ts logs the resulting spend on boot and warns if the
  // combination leaves the free tier. Do not tighten the step without reading
  // that line.
  //
  // 0.5 deg over Australia is 85x69 = 5,865 cells. At one refresh a day that
  // is 5,865 locations/day against a 10,000/day ceiling — safe even under the
  // pessimistic reading where every location counts as its own call.
  WEATHER_GRID_STEP: z.coerce.number().positive().default(0.5),
  // Marine runs on its own, coarser grid. Swell varies over hundreds of
  // kilometres, and matching the land grid would add up to 5,865 more
  // locations a day - past the free tier before a single retry.
  WEATHER_MARINE_STEP: z.coerce.number().positive().default(1.0),
  // Air quality, coarser again: smoke and haze move in plumes hundreds of
  // kilometres across, and it is a third grid competing for the same quota.
  WEATHER_AIR_STEP: z.coerce.number().positive().default(1.5),
  // Locations per HTTP request, via Open-Meteo's comma-separated coordinates.
  // Fewer round trips; the cap keeps any single URL a sane length.
  WEATHER_GRID_BATCH: z.coerce.number().int().positive().default(250),
  // Open-Meteo also caps 600 calls per MINUTE, and counts per location. The
  // first production run sent 5,865 locations in six seconds and was 429'd
  // partway through the grid. This is the shared ceiling every weather source
  // paces against; 400 leaves headroom for the point-readout endpoint, and
  // turns a full land refresh into a ~15 minute background job, which for a
  // once-a-day fetch costs nothing.
  // 0 (or any non-positive value) disables pacing entirely — for a
  // self-hosted Open-Meteo, which has no rate limits.
  WEATHER_LOCATIONS_PER_MIN: z.coerce.number().int().default(400),

  // --- Open-Meteo upstreams ----------------------------------------------
  // Defaults are the public API, which splits its services across FOUR
  // hostnames — that is the only reason four URL vars exist. A self-hosted
  // instance serves everything on one host, so OPEN_METEO_BASE_URL alone
  // covers it: when set, forecast/marine/air/elevation derive from it as
  // <base>/v1/<service>, and an individual *_URL var still wins if also set.
  //
  // FLOOD is deliberately NOT derived from the base. GloFAS is not in the
  // S3 mirror a self-hosted instance reads from, so deriving it would point
  // rivers at a dataset that does not exist there. It stays on the public
  // API unless its own var is set.
  OPEN_METEO_BASE_URL: z.string().default(''),
  OPEN_METEO_FORECAST_URL: z.string().default('https://api.open-meteo.com/v1/forecast'),
  OPEN_METEO_MARINE_URL: z.string().default('https://marine-api.open-meteo.com/v1/marine'),
  OPEN_METEO_AIR_URL: z.string().default('https://air-quality-api.open-meteo.com/v1/air-quality'),
  OPEN_METEO_FLOOD_URL: z.string().default('https://flood-api.open-meteo.com/v1/flood'),
  OPEN_METEO_ELEVATION_URL: z.string().default('https://api.open-meteo.com/v1/elevation'),
  // Explicit model pins, comma-separated, empty = let the API choose.
  //
  // MANDATORY on a self-hosted instance. Without models= the server picks its
  // default chain, and the S3 mirror's Australian default (BOM ACCESS-G)
  // stopped updating in June 2025 — every value comes back null and nothing
  // errors. ukmo_global_deterministic_10km is current, hourly and 10 km.
  OPEN_METEO_FORECAST_MODELS: z.string().default(''),
  OPEN_METEO_MARINE_MODELS: z.string().default(''),
  OPEN_METEO_AIR_MODELS: z.string().default(''),
  // Batches kept in flight against a PRIVATE upstream. The public API is
  // always fetched one batch at a time regardless — concurrency there just
  // spends the rate window faster.
  WEATHER_FETCH_CONCURRENCY: z.coerce.number().int().default(6),
  // Flood refreshes on its own clock. GloFAS publishes daily, and flood is
  // the one source that stays on the PUBLIC API even when everything else is
  // self-hosted — tying it to the land grid's cadence (three-hourly on a
  // self-hosted deployment) would spend the public quota eight times over
  // for data that had not changed.
  WEATHER_FLOOD_INTERVAL_MS: z.coerce.number().int().positive().default(24 * 60 * 60 * 1000),
  // The LAND field's bounding box. Defaults to Australia; against a
  // self-hosted instance it can widen to the whole Oceania viewport (the
  // runbook's block uses 90E-180E, 55S-15N) so the field fills the screen the
  // way Windy's does instead of ending in a rectangle mid-ocean. Marine,
  // flood and air keep the Australian box: flood rides the public API's
  // quota, and the others gain nothing a viewer would see.
  WEATHER_GRID_WEST: z.coerce.number().default(112),
  WEATHER_GRID_SOUTH: z.coerce.number().default(-44),
  WEATHER_GRID_EAST: z.coerce.number().default(154),
  WEATHER_GRID_NORTH: z.coerce.number().default(-10),

  // One full refresh a day. Each fetch already carries 9 days of time series,
  // so refreshing more often buys freshness of the model run, not more range.
  WEATHER_GRID_INTERVAL_MS: z.coerce.number().int().positive().default(24 * 60 * 60_000),
  // Marine, flood and air all fold into the land manifest and can only run
  // once it exists. They poll often and no-op cheaply, so a cold boot picks
  // them up minutes after the land grid lands rather than a day later.
  WEATHER_DEPENDENT_INTERVAL_MS: z.coerce.number().int().positive().default(10 * 60_000),
  // Days of history and forecast in each point's series. 2 + 7 = 9 days, which
  // is inside Open-Meteo's 2-week single-call weighting.
  WEATHER_PAST_DAYS: z.coerce.number().int().min(0).max(92).default(2),
  WEATHER_FORECAST_DAYS: z.coerce.number().int().min(1).max(16).default(7),

  // ArchiveWriter flush cadence in ms. Falls back to Python's
  // seconds-based ARCHIVE_FLUSH_INTERVAL when only the legacy var is
  // set in the shared .env, so a single env source drives both backends.
  ARCHIVE_FLUSH_INTERVAL_MS: z
    .string()
    .default(
      process.env['ARCHIVE_FLUSH_INTERVAL']
        ? String(Number(process.env['ARCHIVE_FLUSH_INTERVAL']) * 1000)
        : '30000',
    )
    .transform((s) => Number.parseInt(s, 10)),

  // LiveStore persist cadence — how often disk dumps happen for each
  // source that has new data since the last dump.
  LIVE_PERSIST_INTERVAL_MS: z
    .string()
    .default('30000')
    .transform((s) => Number.parseInt(s, 10)),

  // Endeavour Energy switched from Sitecore to a public Supabase
  // project for outage data. Their anon key is published in their
  // own frontend bundle but we plumb both URL + key through env so
  // they're not committed and so we can rotate without a redeploy.
  // Same env var names the Python backend reads (line 809-810).
  ENDEAVOUR_SUPABASE_URL: z.string().url().optional(),
  ENDEAVOUR_SUPABASE_KEY: z.string().optional(),

  // Self-hosted Pagermon /api/messages endpoint. Optional — if unset,
  // the pager source skips polling and `/api/pager/hits` returns an
  // empty FeatureCollection. Mirrors Python's PAGERMON_URL +
  // PAGERMON_API_KEY at external_api_proxy.py:791-792.
  // NOTE: this is the READ path (we poll it to draw pages on the map).
  PAGERMON_URL: z.string().optional(),
  PAGERMON_API_KEY: z.string().optional(),

  // Central Pagermon the PAGER feeder-node relay forwards INTO (the inverse of
  // the read path above). Pager nodes decode POCSAG locally and relay each
  // message to /api/node-ingest/pager-upload, which forwards it here with the
  // server-held apikey — so the key stays server-side and a node's enable/feed
  // toggle is what cuts its feed. Distinct from PAGERMON_URL on purpose. These
  // are the FALLBACK/default; the staff-set DB values (feeder_global_config)
  // take precedence. When neither is set, pager-upload returns 503.
  PAGERMON_INGEST_URL: z.string().optional(),
  PAGERMON_INGEST_API_KEY: z.string().optional(),

  // Per-state Pagermon ingest targets: PAGERMON_INGEST_URL_<STATE> /
  // PAGERMON_INGEST_API_KEY_<STATE>. The unsuffixed pair above stays NSW (the
  // legacy default, still overridable via the staff DB row); every other state
  // is env-only. A pager node's messages route by ITS state (nodes.state), so
  // bringing a new state online is: stand up its Pagermon, add its pair here
  // and in .env, done.
  PAGERMON_INGEST_URL_QLD: z.string().optional(),
  PAGERMON_INGEST_API_KEY_QLD: z.string().optional(),
  PAGERMON_INGEST_URL_TAS: z.string().optional(),
  PAGERMON_INGEST_API_KEY_TAS: z.string().optional(),

  // Pager capcodes to DROP from the relay (comma-separated) — non-message
  // transmitters that clutter the feed with encoded/binary data frames rather
  // than human-readable pages (e.g. FRNSW 521839 fires ~1/min of base64 data).
  // Dropped before the Pagermon forward AND the staff drawer buffer. Defaults to
  // 521839; set to empty to block nothing, or add more comma-separated capcodes.
  PAGER_BLOCKED_CAPCODES: z.string().default('521839'),

  // Supabase project URL — used by /api/users (Auth Admin API listing)
  // and the JWT issuer-claim check. Mirrors Python's SUPABASE_URL.
  SUPABASE_URL: z.string().url().optional(),
  // Supabase service-role key — required by /api/users. Mirrors
  // Python's SUPABASE_SERVICE_ROLE_KEY at external_api_proxy.py.
  SUPABASE_SERVICE_ROLE_KEY: z.string().optional(),
  // HS256 signing secret used to verify Supabase-issued JWTs on
  // editor/admin routes (Authorization: Bearer <jwt>). Find it in
  // Supabase Dashboard > Settings > API > JWT Secret. Optional in tests
  // — the JWT middleware reports 503 when unset so handlers don't
  // accidentally accept unverified tokens.
  SUPABASE_JWT_SECRET: z.string().optional(),

  // Shared secret used to HMAC-sign bot-action queue rows so the Discord
  // bot rejects `pending_bot_actions` inserts that didn't come from this
  // backend. Set the SAME value in discord-bot/.env
  // (BOT_ACTION_SIGNING_SECRET). When unset, signing is DISABLED and the
  // bot fails open (rollout only) — both sides log a warning. Generate
  // with `openssl rand -hex 32`.
  BOT_ACTION_SIGNING_SECRET: z.string().optional(),

  // rdio-scanner self-hosted Postgres URL. Required by /api/rdio/*
  // routes (transcripts search + call detail). When unset those
  // routes return 503 with a clear "not configured" body, matching
  // python's _rdio_is_configured() check.
  RDIO_DATABASE_URL: z.string().optional(),

  // --- Scanner feed (api/scanner-ingest.ts) -------------------------------
  // A contributor whose receiver is NOT part of the node system — a desktop
  // scanner into their own rdio-scanner — forwards calls here by pointing one
  // rdio DOWNSTREAM at /api/scanner-ingest with this key. Unset = endpoint off
  // (404), which is the default: it exists for a named person, not the public.
  SCANNER_INGEST_KEY: z.string().optional(),
  // Display name for the nodes row their calls are attributed to.
  SCANNER_INGEST_NAME: z.string().optional(),
  // Log every field of every scanner upload, before we transform anything.
  // Off by default (one line per call). Turn on to see what a feed is actually
  // sending rather than inferring it from downstream effects.
  SCANNER_INGEST_DIAG: z
    .string()
    .optional()
    .transform((v) => v === 'true'),
  // Alignment shift applied to a scanner call's timestamp before storing.
  // A node's activity event stamps call SETUP (vce's observed_at_ms) while an
  // rdio upload stamps AUDIO START, which runs ~1s later — so the same
  // transmission heard by both would otherwise miss the grouping window and be
  // counted twice. Negative shifts the scanner back onto the node's basis.
  SCANNER_TIME_OFFSET_MS: z
    .string()
    .optional()
    .transform((v) => (v === undefined ? -1000 : Number(v)))
    .pipe(z.number().int().min(-60_000).max(60_000)),

  // Timezone for rdio summary windows.
  // Mirrors python's SUMMARY_TZ env var; default to Sydney since this
  // is an NSW-focused service.
  SUMMARY_TZ: z.string().default('Australia/Sydney'),

  // Public URL prefix for rdio-scanner call links. Mirrors python's
  // hardcoded https://radio.forcequit.xyz/?call= but exposed as env
  // so dev/staging deployments can override without a code change.
  RDIO_CALL_URL_BASE: z
    .string()
    .default('https://radio.forcequit.xyz/?call='),

  // Gemini API key for /api/summaries/trigger and the optional hourly
  // scheduler. Mirrors python's GEMINI_API_KEY. When unset, the
  // trigger endpoint returns 503 and the scheduler refuses to start.
  // May be a single key or a comma-separated list ("keyA,keyB,keyC") —
  // the LLM client rotates through them and rolls over to the next key
  // on a 429/RESOURCE_EXHAUSTED to ride out per-key rate limits.
  GEMINI_API_KEY: z.string().optional(),

  // Gemini model id. Default matches python's _LLM_DEFAULT_MODEL.
  LLM_MODEL: z.string().default('gemini-2.5-flash'),

  // Fallback model used only when the primary (LLM_MODEL) gives up after
  // exhausting retries — sustained 503 overload or all keys 429'd. A lighter
  // model has its own capacity/quota pool, so it usually answers when the
  // primary is overloaded, keeping summaries flowing. Set empty to disable
  // fallback. Ignored when it equals LLM_MODEL.
  LLM_MODEL_FALLBACK: z.string().default('gemini-2.5-flash-lite'),

  // Gate the in-process hourly summary scheduler. Defaulted OFF
  // during the python→Node cutover to avoid double-spending Gemini
  // quota with two schedulers running. Now defaults ON since python
  // is stopped — host operators can still set NODE_RDIO_SCHEDULER=false
  // explicitly to keep it disabled (e.g. on a node serving as a
  // read-only mirror).
  NODE_RDIO_SCHEDULER: z
    .enum(['true', 'false'])
    .default('true')
    .transform((s) => s === 'true'),

  // Discord OAuth dashboard. All optional — when unset the dashboard
  // routes return 503 with a clear error body. Mirrors python's
  // _dash_enabled() check.
  DISCORD_CLIENT_ID: z.string().optional(),
  DISCORD_CLIENT_SECRET: z.string().optional(),
  DISCORD_BOT_TOKEN: z.string().optional(),
  DASHBOARD_SESSION_SECRET: z.string().optional(),
  DASHBOARD_REDIRECT_URI: z.string().optional(),
  DASHBOARD_FRONTEND_URL: z.string().optional(),
  DASHBOARD_FRONTEND_BASE: z.string().optional(),
  // Cookie domain for the dashboard session. Default '' = host-only
  // (the cookie is scoped to the exact host that set it), which is the
  // safe default; set an explicit apex like '.example.com' only when the
  // dashboard and API live on sibling subdomains that must share the
  // cookie.
  DASHBOARD_COOKIE_DOMAIN: z.string().default(''),
  DASHBOARD_ADMIN_IDS: z.string().optional(),
  // Bot-data Postgres (the discord-bot's separate Postgres cluster).
  // Holds dash_sessions + alert_presets + mute_state + bot_actions.
  // Optional — when unset the dashboard returns 503 on all routes
  // that touch this pool.
  BOT_DATA_DATABASE_URL: z.string().optional(),
  // Public base URL of the API itself (used in OAuth redirect_uri).
  PUBLIC_BASE_URL: z.string().optional(),

  // NASA FIRMS fire-hotspot API key. Free key from
  // https://firms.modaps.eosdis.nasa.gov/api/area/. Optional — when
  // unset the firms_hotspots source stays empty and /api/firms/hotspots
  // returns an empty FeatureCollection.
  MAP_KEY: z.string().optional(),

  // Kill switch for the centralwatch Playwright browser worker. When
  // true, the worker doesn't init, the JSON refresh loop is skipped,
  // and the image batch loop stays idle. Reads use the last-good JSON
  // file. Mirrors python's _playwright_available short-circuit.
  CENTRALWATCH_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Kill switch for the ADS-B aircraft source (adsb.lol / adsb.fi /
  // airplanes.live fan-out). When true the source isn't registered and
  // /api/adsb/aircraft serves an empty snapshot. Escape hatch if an
  // upstream starts rate-limit banning us.
  ADSB_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Daily gap-fill of the aircraft history from adsb.lol's globe_history
  // archive (services/adsbGlobeHistory.ts). Downloads ~3.7 GB a day.
  ADSB_HISTORY_IMPORT: z
    .enum(['true', 'false'])
    .default('true')
    .transform((s) => s === 'true'),

  // FlyItalyADSB API key (free plan: https://flyitalyadsb.com/data/api/).
  // Adds FlyItalyADSB as a rate-budgeted ADS-B upstream beside the rotation,
  // one circle at a time over the busiest areas nationwide (sources/adsb.ts).
  // Unset: the source is simply not polled.
  FLYITALY_ADSB_KEY: z.string().optional(),

  // Kill switch for the Essential Energy browser (services/essentialBrowser.ts).
  // When true the outage page is never loaded and both Essential sources
  // fail their polls, so they show as down.
  ESSENTIAL_BROWSER_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // The X display the Essential browser's own Xvfb uses when DISPLAY is
  // unset. Only change it if something else already owns :99.
  ESSENTIAL_XVFB_DISPLAY: z.string().default(':99'),

  // Which free ADS-B aggregators to poll, comma-separated, from adsb_fi,
  // adsb_lol, airplanes_live, adsb_one. airplanes.live went feeder-only in
  // Aug 2026 and adsb.one refuses us too, so they are opt-in (for an IP that
  // feeds them). FlyItalyADSB is governed by its key, not this list.
  ADSB_UPSTREAMS: z.string().default('adsb_fi,adsb_lol'),

  // adsb.lol's daily request quota for this IP (500 without a key, Dec 2026).
  // Above 0, adsb.lol is paced so the quota lasts the day (~1 request every
  // 192 s at 500). 0 puts it back in the full rotation, for a key whose quota
  // can take that.
  ADSB_LOL_DAILY_LIMIT: z.coerce.number().int().min(0).default(500),

  // Kill switch for poll nodes (volunteer machines that fetch adsb.fi from
  // their own connection when asked; services/nodes/pollNodes.ts). When true
  // no poll node is asked for anything; they stay connected and idle.
  POLL_NODES_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Kill switch for the Dorsal Watch shark-report feed. When true the source
  // still registers but serves an empty snapshot, so /api/dorsal/reports and
  // the beaches map layer go quiet without a redeploy.
  DORSAL_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Kill switch for IronSights' data breach tracker feed (sources/breaches.ts).
  // When true the source still registers but serves an empty snapshot, so
  // /api/breaches and the live page's card go quiet without a redeploy.
  BREACHES_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Kill switch for the AnyTrip public-transport proxy. When true both
  // /api/transport/* endpoints return empty snapshots and never hit
  // upstream. Escape hatch if AnyTrip blocks us or the (unofficial)
  // API drifts.
  TRANSPORT_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Transport for NSW Open Data API key (https://opendata.transport.nsw.gov.au,
  // sent as `Authorization: apikey <key>`). Enables the official GTFS-realtime
  // feeds: primary vehicle positions joined over the AnyTrip list, and
  // /api/transport/alerts. Optional — unset means AnyTrip-only positions
  // and an empty alerts endpoint, exactly the pre-TfNSW behaviour.
  TFNSW_API_KEY: z.string().optional(),

  // Transport Victoria open data (opendata.transport.vic.gov.au): the planned
  // and unplanned road disruption APIs behind the VIC road records
  // (sources/interstateRoads.ts). Optional — unset, VIC's records come from
  // the Live Traffic NSW aggregate instead, as they always did.
  VIC_TRANSPORT_API_KEY: z.string().optional(),

  // Kill switch for the TfNSW feeds specifically (key stays configured).
  TFNSW_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Vehicle POSITIONS from TfNSW GTFS-Realtime. Off by default: AnyTrip
  // interpolates its own positions from the same TfNSW feed, so pure
  // AnyTrip is smooth and self-consistent (position + name + shape from
  // one source), whereas layering the raw TfNSW frame on top caused
  // jumpy/mis-tracked trains and hammered TfNSW's rate limit. TfNSW
  // service ALERTS are unaffected (gated only by TFNSW_DISABLED). Set
  // 'false' to re-enable the position join.
  TFNSW_POSITIONS_DISABLED: z
    .enum(['true', 'false'])
    .default('true')
    .transform((s) => s === 'true'),

  // ---------------------------------------------------------------------
  // Per-user transcript alerts (services/alerts/*, api/alerts.ts). Each
  // subscriber (role alerts:ntfy) gets their own ntfy login and topic on the
  // self-hosted ntfy server; the loop matches new rdio transcripts against
  // their keywords, presets and talkgroups and pushes there. Off until
  // TRANSCRIPT_ALERTS_ENABLED=true and the NTFY_* values are set.
  // ---------------------------------------------------------------------

  // Base URL the BACKEND uses to reach ntfy, no trailing slash. Can be an
  // internal address. e.g. https://ntfy.forcequit.xyz
  NTFY_BASE_URL: z.string().optional(),
  // URL shown to users for their ntfy app, if different from NTFY_BASE_URL.
  NTFY_PUBLIC_URL: z.string().optional(),
  // Access token (tk_...) of an ntfy user with the ADMIN role (check with
  // `ntfy user list`). Used to create subscriber users, grant their topic,
  // and publish. A regular user's token can publish but the user/access
  // calls answer 401. Never sent to a browser.
  NTFY_TOKEN: z.string().optional(),

  // Master on/off for the alert loop. Off by default. The setup routes work
  // without it (so subscribers can be provisioned before it goes live).
  TRANSCRIPT_ALERTS_ENABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),
  // How often the loop reads new transcripts, in seconds.
  ALERTS_POLL_SECS: z
    .string()
    .default('15')
    .transform((s) => Number.parseInt(s, 10)),
  // How far back each read looks, in minutes. Covers transcripts that land
  // a while after their reception.
  ALERTS_WINDOW_MIN: z
    .string()
    .default('10')
    .transform((s) => Number.parseInt(s, 10)),
  // 'spike' mode: a match only pushes while its talkgroup is busier than
  // usual: at least ALERTS_SPIKE_MIN receptions in the last
  // ALERTS_SPIKE_WINDOW_MIN minutes AND at least ALERTS_SPIKE_RATIO times its
  // normal rate over the previous ALERTS_SPIKE_BASELINE_MIN minutes. The normal
  // rate is learnt in memory; until ALERTS_SPIKE_WARMUP_MIN minutes have been
  // seen (after a restart) only the ALERTS_SPIKE_MIN floor applies. Staff can
  // override the ratio and floor on the staff page (alert_settings).
  ALERTS_SPIKE_WINDOW_MIN: z
    .string()
    .default('5')
    .transform((s) => Number.parseInt(s, 10)),
  ALERTS_SPIKE_MIN: z
    .string()
    .default('4')
    .transform((s) => Number.parseInt(s, 10)),
  ALERTS_SPIKE_RATIO: z
    .string()
    .default('3')
    .transform((s) => Number.parseFloat(s)),
  ALERTS_SPIKE_BASELINE_MIN: z
    .string()
    .default('60')
    .transform((s) => Number.parseInt(s, 10)),
  ALERTS_SPIKE_WARMUP_MIN: z
    .string()
    .default('30')
    .transform((s) => Number.parseInt(s, 10)),
  // After a push, each keyword that matched waits this long on that talkgroup
  // before it can push the same user again (per user + talkgroup + keyword);
  // its matches in between are absorbed, not saved up. Staff can override it
  // on the Alerts tab (alert_settings.matcher.cooldown_min).
  ALERTS_COOLDOWN_MIN: z
    .string()
    .default('15')
    .transform((s) => Number.parseInt(s, 10)),
  // Most pushes one user gets per minute. Extra matches wait a tick.
  ALERTS_MAX_PER_MIN: z
    .string()
    .default('10')
    .transform((s) => Number.parseInt(s, 10)),
  // Most pushes sent per tick across all users.
  ALERTS_MAX_PER_TICK: z
    .string()
    .default('100')
    .transform((s) => Number.parseInt(s, 10)),
  // Most keywords one subscriber may set.
  ALERTS_MAX_KEYWORDS: z
    .string()
    .default('20')
    .transform((s) => Number.parseInt(s, 10)),

  // AI check (services/alerts/aiCheck.ts). When ALERTS_AI_URL is set, a
  // keyword match is only pushed once a local model (Ollama on our own LXC,
  // e.g. http://10.1.0.62:11434) confirms a real incident from the
  // receptions around it. Unset: matches push straight away, as before.
  ALERTS_AI_URL: z.string().optional(),
  // Ollama model (an alias with num_thread / num_ctx baked in).
  ALERTS_AI_MODEL: z.string().default('qwen3-4b-ausaware'),
  // One check gives up after this long.
  ALERTS_AI_TIMEOUT_SECS: z
    .string()
    .default('90')
    .transform((s) => Number.parseInt(s, 10)),
  // While the model is unreachable a match waits this long, then goes out
  // marked Unverified, so an outage never silences alerts.
  ALERTS_AI_OFFLINE_WAIT_SECS: z
    .string()
    .default('120')
    .transform((s) => Number.parseInt(s, 10)),
  // Receptions either side of the match sent as context (same talkgroup or
  // same radio id). Staff can override it on the Alerts tab (10-30).
  ALERTS_CONTEXT_EITHER_SIDE: z
    .string()
    .default('20')
    .transform((s) => Number.parseInt(s, 10)),
  // An incident stays open this long after its last related reception.
  ALERTS_INCIDENT_OPEN_MIN: z
    .string()
    .default('30')
    .transform((s) => Number.parseInt(s, 10)),

  // ---------------------------------------------------------------------
  // Feeder nodes (feeder-nodes/radio-node + the staff "Nodes" tab).
  // ---------------------------------------------------------------------

  // HMAC secret that mints per-contributor feeder tokens. The token a node
  // agent authenticates with is HMAC(this, "<user_id>:<version>"), so the
  // download endpoint can regenerate it without the DB storing any
  // plaintext. REQUIRED for the feeder feature: when unset, /api/feeder/*
  // and the node WebSocket return 503 rather than mint guessable tokens.
  // Generate with `openssl rand -hex 32`; rotating it invalidates EVERY
  // node's token at once (all agents must re-download), so treat it as
  // long-lived.
  FEEDER_TOKEN_SECRET: z.string().optional(),

  // Central rdio-scanner the call relay uploads into. The relay swaps each
  // node's local key for RDIO_INTERNAL_API_KEY (a single 'node-relay' key
  // you create in the central rdio admin, scoped to all agency systems) so
  // there's exactly one key in the central instance and disabling a node in
  // the panel — not juggling rdio keys — is what cuts its calls. When either
  // is unset the relay returns 503.
  RDIO_INTERNAL_URL: z.string().optional(),
  RDIO_INTERNAL_API_KEY: z.string().optional(),

  // Transcription routing. rdio's transcripts plugin takes one base URL, so it
  // points at <this backend>/api/whisper/v1 and services/whisperRouter.ts
  // picks a healthy faster-whisper server per call.
  //
  // "name=url,name=url" and ORDER IS PREFERENCE: the first healthy,
  // non-draining backend takes the call. Fast one first, dependable one last —
  // e.g. pc=http://10.1.0.50:8000,vm=http://10.1.0.118:8000
  // Unset = the whole feature is off and the Nodes tab hides its card.
  WHISPER_BACKENDS: z.string().optional(),

  // What the PC's idle watcher presents to drain a backend before stopping it.
  // A headless script cannot hold a user session, so it gets a shared secret
  // instead of a role.
  WHISPER_ADMIN_TOKEN: z.string().optional(),

  // How long an outbound relay may take before we give up on it.
  //
  // Every relay used to run with no deadline at all, so a stalled upstream
  // held OUR inbound request — and the sender's connection — for as long as
  // the socket stayed open. Measured once: four transcript pushes held 70s,
  // 57s, 47s and 40s before the far end dropped them all together.
  //
  // 30s is a ceiling on damage, not a latency target. It has to clear the
  // slowest HONEST case by a margin, and a transcript in that same window
  // legitimately took 16.9s.
  RELAY_TIMEOUT_MS: z
    .string()
    .optional()
    .transform((v) => (v === undefined ? 30_000 : Number(v)))
    .pipe(z.number().int().min(1_000).max(120_000)),

  // Where the base SDR-Trunk/rdio presets live (feeder-nodes/radio-node/
  // presets). Optional — defaults to that repo path relative to the backend
  // cwd (backends/node → ../../feeder-nodes/radio-node/presets).
  NODE_PRESET_DIR: z.string().default('../../feeder-nodes/radio-node/presets'),

  // Base URL where the node agent binary + components (SDR-Trunk runtime,
  // rdio) are served as static files off the site webroot. The generated
  // installer fetches the agent from `${NODE_DOWNLOADS_BASE}/nodeagent-<os>-<arch>`
  // and the agent fetches its components (per assets/node-versions.json) from
  // here too. Deploy builds the agent binaries into the matching webroot dir
  // (see scripts/deploy.sh); the big SDR-Trunk runtime is placed there once.
  NODE_DOWNLOADS_BASE: z.string().default('https://ausaware.forcequit.xyz/downloads'),

  // Local filesystem path of that same downloads dir, so the update manifest
  // can compute each artifact's sha256 on the fly (no hand-hashing). Default
  // resolves to <webroot>/downloads relative to the backend cwd
  // (backends/node → ../../downloads).
  NODE_DOWNLOADS_DIR: z.string().default('../../downloads'),

  // ---- The Wire (news & media) media storage ------------------------------
  // All optional: when unset, The Wire's text/feed still works but the media
  // upload endpoints return 503 (same "feature stays dark until configured"
  // pattern as the feeder/rdio vars above). Never breaks unrelated routes.
  //
  // Cloudflare Images: photos upload browser->Cloudflare via a one-time direct
  // upload URL we mint with the API token; we store the returned image id and
  // serve https://imagedelivery.net/<HASH>/<id>/<variant>. Serving only named
  // variants strips EXIF/GPS on delivery.
  CF_IMAGES_ACCOUNT_ID: z.string().optional(),
  CF_IMAGES_API_TOKEN: z.string().optional(),
  CF_IMAGES_HASH: z.string().optional(),      // account hash = imagedelivery.net URL prefix

  // Cloudflare R2 (video, phase 1.5): browser->R2 presigned PUT (<=50MB MP4);
  // served from R2_PUBLIC_BASE. R2_ENDPOINT is the S3 API endpoint
  // (https://<account>.r2.cloudflarestorage.com).
  R2_ACCOUNT_ID: z.string().optional(),
  R2_ACCESS_KEY_ID: z.string().optional(),
  R2_SECRET_ACCESS_KEY: z.string().optional(),
  R2_BUCKET: z.string().optional(),
  R2_ENDPOINT: z.string().url().optional(),
  R2_PUBLIC_BASE: z.string().url().optional(),

  // Kill switch for Cloudflare Image Transformations on R2-hosted media
  // (/cdn-cgi/image/... on R2_PUBLIC_BASE, same trick the map already uses for
  // incident photos). When true, every consumer falls back to the stored
  // original — correct, just bigger. Flip this if Transformations get disabled
  // on the zone, since the resizer 404s rather than passing through.
  CF_TRANSFORMS_DISABLED: z
    .enum(['true', 'false'])
    .default('false')
    .transform((s) => s === 'true'),

  // Salt for the per-day view de-dupe hash (hash(ip + ua + salt)). Defaulted
  // so view counting works out of the box; override to rotate.
  VIEW_HASH_SALT: z.string().default('nswpsn-wire-views'),

  // Soft-launch flag for The Wire. While 'false' (default), the Wire read
  // endpoints are restricted to the owner (the frontend also shows a
  // coming-soon banner). Set to 'true' to open it to everyone at launch.
  WIRE_PUBLIC: z.string().default('false'),

});

const parsed = Schema.safeParse(process.env);

if (!parsed.success) {
  // Print a flat list of issues — much easier to read than the default
  // ZodError tree dump in a startup log.
  const issues = parsed.error.issues
    .map((i) => `  - ${i.path.join('.')}: ${i.message}`)
    .join('\n');
  console.error(`Invalid environment configuration:\n${issues}`);
  process.exit(1);
}

export const config = parsed.data;

// One base URL covers a self-hosted instance (see the schema comment). The
// derivation happens after parse so every module keeps reading the same
// config.OPEN_METEO_*_URL names regardless of how the operator set them.
if (config.OPEN_METEO_BASE_URL) {
  const base = config.OPEN_METEO_BASE_URL.replace(/\/+$/, '');
  const defaults: Array<[keyof typeof config, string, string]> = [
    ['OPEN_METEO_FORECAST_URL', 'https://api.open-meteo.com/v1/forecast', `${base}/v1/forecast`],
    ['OPEN_METEO_MARINE_URL', 'https://marine-api.open-meteo.com/v1/marine', `${base}/v1/marine`],
    ['OPEN_METEO_AIR_URL', 'https://air-quality-api.open-meteo.com/v1/air-quality', `${base}/v1/air-quality`],
    ['OPEN_METEO_ELEVATION_URL', 'https://api.open-meteo.com/v1/elevation', `${base}/v1/elevation`],
    // No flood row: GloFAS is not mirrored on self-hosted instances.
  ];
  for (const [key, publicDefault, derived] of defaults) {
    // Only derive when the var is still at its public default — an explicit
    // individual setting always beats the base.
    if (config[key] === publicDefault) (config as Record<string, unknown>)[key] = derived;
  }
}
export type Config = typeof config;

// Convenience for the response shape on /api/health, which Python returns
// as 'dev' | 'production'. Centralised here so the eventual contract
// tests have one place to assert.
export const modeLabel = (): 'dev' | 'production' =>
  config.NODE_ENV === 'production' ? 'production' : 'dev';
