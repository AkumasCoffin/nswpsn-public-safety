# AusAware (formerly NSW PSN)

The domain vocabulary for this project. One definition per term — what it **is**,
not what it does. Keep it free of implementation detail.

## Language

### Project-wide

**AusAware**
: The site. Previously named NSW PSN after the NSW Public Safety Network — the
  radio network it was named after. The site is not the network.

**NSW PSN**
: The NSW gov radio network agencies use. Not AusAware; AusAware is only named
  after it.

**Owner**
: The single administrator of a deployment. Approves API keys, deploys prod,
  runs `deploy.sh`.

**Staff**
: Role-gated administrator surface. Can manage nodes, approve data changes,
  cannot deploy. Access `/staff`.

**First-party origin**
: An origin recognised as owned by this project: `ausaware.forcequit.xyz`
  and the legacy `nswpsn.forcequit.xyz` (kept for the CF 301 cutover window).

### Radio reception

**Logical call**
: One transmission on the network, regardless of how many nodes received it.
  Identified by `logical_call_id` (radio) / `logical_id` (pager).
  _Avoid_: call (bare), transmission.

**Reception**
: One *observed* logical call — a single (logical call, node, site) tuple,
  optionally scoped to a talkgroup. Receptions are counted, never multiplied:
  the same logical call heard by three nodes is three receptions of one
  logical call.
  _Avoid_: call, hit, decode.

**Ingested**
: A reception that was programmed (known talkgroup) and not encrypted. "ENC
  beats no-TGID" when categorising: an encrypted reception is ENC even if
  its TGID is unknown.

**Rollup edge**
: The time seam that divides completed hours from the in-progress hour.
  Completed hours are served from the hourly rollup tables; the current
  hour (and any not-yet-rolled tail) is served from the detail events
  table. Every fleet-wide reception query is a union across this seam.
  _Avoid_: cutoff, boundary.

**Window**
: The look-back span of a reception query: `24h`, `7d`, `30d`, or `all`.
  For radio, `all` resolves to 30 days because every radio rollup derives
  from the detail table, which is pruned at 30 days (a capped window,
  flagged to the caller).
  _Avoid_: range, period.

**Window (general)**
: For non-radio feeds (fires, outages, roads), the look-back span of a
  history query against that feed's archive family. Feed × window is the
  v1 API's primary cache key.

**Patch (operator)**
: A rank-ordered `rdioScannerPatches` entry: operator-configured, stable.
  Grouping on Logs reads the first; both operator and auto patches are
  honoured for display.

**Patch (auto)**
: A `rdioScannerCalls.patches` entry attached to one call, unordered.
  Per-call automatic patches. Not an operator rule.

**OTA**
: Talker alias on a RID. **Not a patch.** Do not conflate.

**ENC**
: Encrypted P25 traffic. An ENC reception counts, but has no audio and no
  transcript.

**TGID**
: Talkgroup ID. A P25 group identifier; the unified talkgroup catalog in
  `services/talkgroupCatalog.ts` resolves it to a labelled talkgroup.

### Nodes

**Node**
: A feeder-node receiver — Linux host + SDR dongle(s) + agent binary.
  Three kinds: `radio`, `pager`, `adsb`.

**Agent**
: The Go binary running on a node. One per kind: `nodeagent` (radio),
  `nodeagent-pager`, `nodeagent-adsb`. Lives in `feeder-nodes/<kind>/`.

**Component**
: A supervised sub-process the agent manages. Only the radio agent has
  components (sdrtrunk-vce and rdio). Pager and ADS-B are single-process.

**Enrolment code**
: A single-use code the backend mints when a node's owner downloads an
  installer from `/feeder` (`POST /api/feeder/download/…`). The generated
  installer writes it into `agent.yaml`; the agent presents it once to
  `POST /api/node-enrol` for its per-node token. Burned on exchange.

**Install ID**
: The persistent identifier of a specific installation of an agent on a
  specific host. Generated on first run and stored as `install_id` in the
  agent's `agent.yaml` (beside `node_token`), so it survives replacing the
  binary but not deleting the config.

**Decode health**
: The agent's own report of how well it is decoding — throughput, error
  rates, lock status. Control-channel (CC) and voice-channel (VC) decode are
  different measurements; do not "fix" per-call decode by mixing them.

**PPM**
: Measured sample-clock error of an RTL-SDR dongle. Measured at detect
  (startup and rescan) by `rtl_test -p`. `PPMMeasureDur` is a ceiling
  (3 min on pager-node), not a fixed duration — the measurement returns
  as soon as readings settle within `ppmStableTolerance`.

**Recheck SDRs**
: The staff button that re-detects a node's SDR devices and re-measures
  PPM. Useful to pick up a dongle that wasn't enumerated at startup or to
  get a cold-start dongle re-measured once it has warmed up.

### Backend

**Backend**
: The TypeScript Hono app under `backends/node/`. Prod pm2 app is
  `api-node` running `dist/index.js` directly. There is no Python backend
  (removed 2026-06-12). `ecosystem.config.js` is **stale and unused**.

**LiveStore**
: `src/store/live.ts`. Current state in memory, served to clients that
  need the latest snapshot. Not durable.

**ArchiveWriter**
: `src/store/archive.ts`. Historical state batched into Postgres.

**Source registry**
: `src/services/sourceRegistry.ts`. One entry per polled upstream;
  `registerAll.ts` and `registerPower.ts` populate it at boot.
  `/api/status` reports the live roster.

**Archive family**
: The group of history tables a polled source writes into. E.g.
  `archive_power` is the family for outage sources, `archive_rfs` for the
  fire sources, plus `archive_traffic` and `archive_misc`. Each family is one
  table, range-partitioned by month on `fetched_at` (migration `002`).

**v1 feed**
: A canonical dataset in the versioned public API, scoped by key.
  A scope is `feed:window`, the window being `live` or `history`:
  `fires:live`, `fires:history`, `aircraft:live`. Staff grant a key a set of
  these; there are no wildcards (`services/auth/apiKeyScopes.ts`).

**rdio-scanner**
: The downstream receptions store. The operator's AkumasCoffin fork (not
  upstream — nodes must run the same rdio the central instance does
  because that is where `rdioScannerPatches` lives). The backend writes
  into central rdio and reads its DB read-only.

**Pagermon**
: The downstream pager-messages store. Self-hosted by the operator; the
  backend polls it for the map pipeline. Pagermon creds stay server-side
  — never fanned to agents.

**Whisper router**
: `src/services/whisperRouter.ts`. Routes rdio transcription requests to
  healthy whisper hosts (pc, vm). Handles failover + quarantine.

### Frontend

**The Wire**
: AusAware's internal news/articles feed. Authored by members with the
  `media_feeder` role. Phase 1 live; video is phase 1.5 on R2.

**js/map-editor-module.js**
: The map's shared editor module. On every change, bump the `?v=N` on
  the `<script>` tag in `map.html` in the same commit (the rule for every
  file in `js/`).

**Site symbology**
: Pin colour = **state** (status / alert level). Pin icon = **category**.
  No glows.

### Roles

**owner**
: The single administrator.

**staff**
: Elevated role for ops: nodes, approvals, data edits.

**data_feeder**
: Edits the agency Extended tables via the approval flow (owner-instant,
  others reviewed on staff → Requests → Data changes).

**media_feeder**
: Authors articles on The Wire.

### Auth

**Browser session token**
: `bt1.…`, minted by `POST /api/session/token` for any first-party page,
  kept in `sessionStorage` (not a cookie). Bound to the caller's address and
  User-Agent and needs a first-party `Origin`/`Referer`.

**DB API key**
: Plaintext once at mint, stored hashed in `api_keys`. CLI-only; refused
  with an `Origin` header. Requested by user, approved by owner or staff
  on staff.html, minted plaintext once by the user.

**Static key**
: `NSWPSN_API_KEY`, one shared value for the server-side callers that
  predate named keys: the Discord bot and rdio's transcripts plugin. No
  longer handed to browsers.

### Discord bot

**Report**
: A bug report or suggestion filed via Discord. Public status on a
  Discord board (status changes relayed only). The bot files it to the
  backend with a signed request, re-posts any screenshots on the board, and
  deletes the member's message.

**Ticket**
: Private staff-only issue record. Staff may link a report to a ticket
  for a thread.

**Signed bot action**
: A row the dashboard or backend queues in `pending_bot_actions` for the bot
  to carry out, HMAC-signed with `BOT_ACTION_SIGNING_SECRET`
  (`services/botActionSign.ts`). The bot refuses unsigned rows. The bot's own
  report filings are signed the same way in the other direction.

### Transcription

**Transcript**
: A Whisper-generated text for a reception, stored in central rdio's
  database. The backend reads it read-only. Never add a write path.

**Draining**
: A whisper backend is marked draining to be skipped for new work but
  without being unhealthy. A plan, not a fault.

**Quarantine**
: A whisper backend is quarantined after repeated work-fails — probes
  pass but real requests fail. A fault with a cool-off period.

### Infrastructure

**CT 104**
: The Postgres LXC container (10.1.0.110). Backend Postgres lives here.
  Disk is pegged by our own writes; cold reads are 5–115 ms.

**Web host VM**
: The 10 GB VM that runs Apache + api-node + the bot + chrome-headless
  + pm2. Postgres is **not** here.

**Open-Meteo self-host**
: The operator's container at 10.1.0.135:8081. Prod `.env` only. Models
  must be pinned (BOM dead in mirror); UV only via CAMS; flood stays
  public and paced.

**Scanner feed**
: A contributor's own rdio-scanner forwarding to
  `api.forcequit.xyz/api/scanner-ingest` with `SCANNER_INGEST_KEY` (404 when
  unset). Relayed to the central rdio with `RDIO_INTERNAL_API_KEY`. A working
  feed logs nothing; "is it up?" is its `scanner-…` row's
  `nodes.last_seen_at`.

**Lightcone**
: 3D ADS-B coverage with terrain LOS and antenna height. Migration 142;
  per-node, empty until data accrues.

**vce**
: The upstream `tylerwatt12/sdrtrunk-vce` project. "The node" (the
  fork running on receiver nodes) is `AkumasCoffin/sdrtrunk-vce` on the
  `feature/node-control` branch. Node work never goes on `main`.
