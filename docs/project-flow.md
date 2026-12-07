# Project flow

End-to-end walkthrough of AusAware: how data moves from radios, sensors and
public feeds into the backend, out through the API to the dashboard and the
Discord bot, and back in through user-facing writes.

This document is written as *narrative* — a flowchart in prose. Every flow is
numbered so a later diagram can trace step-by-step. For the component-level
technical reference (file paths, tables, interfaces), see
[`architecture.md`](architecture.md) and the per-component docs in
[`docs/components/`](components/).

---

## 0. Orientation

**What AusAware is:** a public situational-awareness dashboard for NSW
(spreading nationally), covering emergency incidents, utility outages, road
network events, weather, aviation, and radio traffic. The site is at
<https://ausaware.forcequit.xyz>; the API at <https://api.forcequit.xyz>.

**Why it exists:** the NSW gov publishes most of this data, but across a dozen
separate feeds in a dozen formats. The backend fuses them and serves one
unified API; the frontend puts them on one map. It is *named* after the NSW
Public Safety Network — it is not the network.

**Four major components:**

1. **Feeder nodes** — physical receivers at volunteer sites around the state,
   each a small Linux box with an SDR dongle. Three kinds today: `radio`
   (P25 voice), `pager` (POCSAG/FLEX pagers), `adsb` (aircraft transponders).
   Each kind is a separate Go module under `feeder-nodes/<kind>/`.
2. **Backend** — Node.js + TypeScript (Hono) under `backends/node/`. Hosts
   the ingest endpoints, the public API, the poller for external sources,
   the WebSocket hub for live nodes, and a 142-migration PostgreSQL schema.
   Runs as pm2 app `api-node` in prod.
3. **Frontend** — static HTML/JS at the repo root (`index.html`, `map.html`,
   `live.html`, `wire.html`, etc.). Served by Apache from the repo webroot;
   no build step. Leaflet for the map, hand-rolled modules for everything
   else.
4. **Discord bot** — Python under `discord-bot/`. Pushes alerts to configured
   servers, takes bug reports / suggestions back, and acts as the "outside"
   channel for feedback.

**Shared infrastructure:**

- **Prod PostgreSQL** on its own LXC container (CT 104, 10.1.0.110) — all
  canonical state except auth lives here.
- **Supabase** — auth/identity only. Nothing else.
- **Self-hosted Open-Meteo** at 10.1.0.135:8081 — the weather grid provider.
- **Self-hosted rdio-scanner** (operator's fork) and **Pagermon** — downstream
  sinks that the backend writes receptions into; backend reads rdio
  read-only for patches.
- **Whisper transcription hosts** — PC and VM; the backend routes
  rdio-scanner transcription requests to whichever is healthy.

---

## 1. Component map

```
          ┌─────────────────────────────────────────────────────┐
          │                 External sources                    │
          │ RFS fires · BOM weather · TfNSW roads · power DNOs  │
          │ FIRMS satellite · ADS-B upstreams · CentralWatch    │
          │ fire towers · AnyTrip transport · news feeds · …    │
          └───────────────────┬─────────────────────────────────┘
                              │ poller (src/services/poller.ts)
     ┌────────────┐           ▼           ┌─────────────────────┐
     │ Feeder     │   ┌───────────────┐   │  Discord bot        │
     │ nodes      ├──►│   Backend     │◄──┤  discord-bot/bot.py │
     │ radio      │   │ backends/node │   │  slash cmds +       │
     │ pager      │   │ Hono + pm2    │──►│  alert poller       │
     │ adsb       │   └──┬───┬───┬────┘   └─────────────────────┘
     └────────────┘      │   │   │
      WS + HTTPS         ▼   ▼   ▼
                      Postgres  Supabase  rdio / Pagermon / Whisper
                      (state)   (auth)    (downstream sinks)
                         │
                         ▼
                   ┌───────────────┐
                   │   Frontend    │  ausaware.forcequit.xyz
                   │ static HTML + │  map · live · wire · logs
                   │ Leaflet + JS  │  staff · feeder · dashboard
                   └───────────────┘
```

**One-line definitions:**

| Term | Meaning |
|------|---------|
| Node | A feeder-node receiver (radio, pager, or adsb). Linux box + SDR dongle + agent binary. |
| Agent | The Go binary running on a node. One per kind: `nodeagent`, `nodeagent-pager`, `nodeagent-adsb`. |
| Component | A supervised sub-process the agent manages (sdrtrunk, rdio, dump1090). Only the radio agent has components; pager and adsb are single-process. |
| Reception | A single observation (one talkgroup heard by one node at one site). Not a "call" — the word "call" is reserved for rdio's accepted-into-rdio objects. |
| Ingested | A reception that was programmed (known talkgroup) and not encrypted. |
| The Wire | AusAware's internal news/articles feed, authored by media-feeder-role members. |
| ADR | An architectural decision record under `docs/adr/`. |

---

## 2. Flow: voice radio reception (radio node → map / logs / Live / Discord)

The longest flow in the system. A P25 voice transmission on the NSW GRN
becomes a row in Postgres, a card on Live, a count on Logs, and — if
subscribed — a Discord embed.

1. **SDR picks up RF** at a radio-node site. Dongles fed by multiple
   antennas at different frequencies.
2. **sdrtrunk-vce** (the AkumasCoffin fork, `feature/node-control` branch)
   runs under the agent as a supervised sub-process. It decodes P25 control
   channels, follows voice grants to voice channels, and produces an audio
   recording + metadata per call.
3. **rdio-scanner** (operator's AkumasCoffin fork, same reason) runs on the
   node too. sdrtrunk-vce pushes each finished call into local rdio.
4. **The agent relays the call upstream** to the backend by forwarding
   rdio's own downstream API push to `api.forcequit.xyz/api/scanner-ingest`.
   Auth is form-field (an api-key) because rdio's downstream sender cannot
   set custom headers.
   - Route: `backends/node/src/api/scanner-ingest.ts`.
   - Request classified as `rdio` in the access log by path, not UA.
5. **The backend accepts the reception.** It:
   - Validates against the unified talkgroup catalog (`services/talkgroupCatalog.ts`).
   - Forwards to the central rdio-scanner so the browser call player has a
     canonical record (central rdio is downstream to the backend;
     `services/rdio.ts` treats its DB as read-only after that).
   - Writes a row into `node_radio_events` (partitioned daily,
     migration `135_nre_partition.sql`).
   - Bumps hourly rollups: per-talkgroup, per-unit, per-site
     (`services/nodeHourlyRollup.ts`).
   - Updates `LiveStore` so the call appears on `live.html`
     (`services/nodeLive.ts` + `services/nodeCallWindow.ts`).
6. **Over the WebSocket hub.** Each live-connected node agent and each
   connected browser on `live.html` gets a push: receptions, state changes,
   site surveys. Hub lives at
   `backends/node/src/services/nodes/hub.ts`, route
   `api/node-ws.ts`.
7. **Patches are applied.** Two sources:
   - `rdioScannerPatches` — operator-configured, ranked, stable.
   - `rdioScannerCalls.patches` — per-call automatic patches, unordered.
   Grouping on Live and Logs reads the first; both are honoured in the
   Logs view. "OTA" is a *talker alias* on a RID, **not** a patch.
   (`services/rdioPatches.ts`; backend is read-only on the rdio DB.)
8. **Transcription.** If the operator has transcription enabled on rdio,
   rdio calls back out through its plugin to `api/whisper/v1/` on the
   backend. The backend's `services/whisperRouter.ts` picks a healthy
   whisper host (pc, vm) and forwards; the transcript lands back in the
   call row. WSL whisper dies without a held handle; quarantine logic
   covers probe-passing-work-failing hosts.
9. **The call never becomes a map pin.** Voice is not location data.
   Receptions produce *counts* and *sites* on Live, Logs, and the public
   dashboard; they don't put icons on the map. Compare with the pager flow
   below, where a message with an address does.
10. **Discord alerts.** `services/rdioIncidentAlerts.ts` watches for
    receptions on alert-enabled talkgroups. On a match the bot gets
    notified via its poll of backend state; `discord-bot/alert_poller.py`
    pushes the embed into each subscribed channel.

---

## 3. Flow: pager message (pager node → map / logs / Discord)

The pager flow is similar in shape but shorter: no sdrtrunk, no rdio,
single process end-to-end.

1. **SDR tunes the pager band.** At each pager node, one or more RTL-SDR
   dongles cover the configured pager frequencies (e.g. 148.5875 and
   148.9625 MHz on NSW RFS / FRNSW).
2. **PPM calibration at start-up.** `pagersdr.MeasurePPM` runs `rtl_test -p`
   for up to 3 minutes per dongle (`PPMMeasureDur = 3 * time.Minute`,
   `feeder-nodes/pager-node/internal/pagersdr/pagersdr.go:58`). It's a
   ceiling; healthy dongles settle in ~30 s. Measured ppm is applied to
   `rtl_fm` when readers start. The staff "Recheck SDRs" button on the
   Nodes tab triggers a rescan + re-measure.
3. **multimon-ng decodes POCSAG and FLEX** out of the rtl_fm audio stream.
   Readers are written as `.sh` scripts in `/var/lib/nswpsn-node/readers/`
   (`internal/reader/reader.go` + templates).
4. **Decoded pages flow to the agent** over the local relay listener
   (`127.0.0.1:17390`), where the agent parses capcode, address, incident
   type, call type, agency inference (`internal/parse/`).
5. **The agent posts to the backend** via the relay HTTP path. Backend
   route: `backends/node/src/api/pager.ts` (and Pagermon-poll flows in
   `src/services/pagerFilter.ts`). Creds for Pagermon stay server-side —
   they are never fanned to agents.
6. **Backend writes the page** into the pager tables and, for pages with
   a parseable address or FRINC tag, pins the map. FRINC and other
   log-only tags go to Logs, not the map (`services/pagerFilter.ts`).
7. **Discord fan-out** by capcode subscription. `alert_poller.py` pulls
   recent pages, matches against each server's `/pager` subscriptions,
   and posts embeds. The bot deletes member screenshots from report
   intake channels and re-posts them signed; the pager fan-out is a
   read-only outbound.

---

## 4. Flow: aircraft reception (adsb node → map / lightcone)

1. **1090 MHz dongle** on the adsb node receives ADS-B squitter from
   aircraft overhead.
2. **dump1090-fa** runs under the adsb agent as a supervised process.
   Produces position + velocity + hex + callsign per aircraft.
3. **Agent relays positions** to the backend over the WebSocket hub.
4. **Backend fan-in** at `services/nodes/adsbNodeStore.ts`: multiple nodes
   covering the same aircraft are deduped (same hex, close times).
5. **Postgres writes:**
   - `adsb_tracks` was dropped in migration `140` — track history moved to
     minute-chunked storage in `139_adsb_track_chunks.sql`.
   - Per-node hourly rollups (`adsb_hourly`, migration `107`).
   - Coverage grid updated (`adsb_coverage`, migration `104`).
   - Lightcone (3D coverage with terrain LOS and antenna height, migration
     `142`): `services/nodes/adsbLightcone.ts`. Empty until data accrues.
6. **Live snapshot** in `services/nodes/adsbNodeView.ts` drives `live.html`
   and `adsb-radar.js`.
7. **Upstream sharing.** FlyItalyADSB is a 5th gateway (key-gated,
   1 req/12 s over NSW quadrants, CC BY-SA credit). Daily globe_history
   gap-fill (`adsbGlobeHistory.ts`, 139 series).
8. **Public reads.**
   - `/api/v1/adsb/info?hex=…` returns public airframe + route from
     adsbdb (owner decision — public), with airport-data as photo
     backup.
   - `/api/adsb/…` is the live snapshot path.

---

## 5. Flow: external data sources (fires, roads, outages, weather)

Every external source is a module under `backends/node/src/sources/`. The
poller (`services/poller.ts`) runs them on a cadence registered in
`services/sourceRegistry.ts`. The ingested rows end up in Postgres and are
exposed via `backends/node/src/api/*` + `src/api/v1/*`.

**Fire feeds** (writing to the incidents table):

| Agency | Source module | Notes |
|--------|---------------|-------|
| NSW RFS | `sources/rfs.ts` | Current, warnings, and watch-and-act. |
| QLD | `sources/qldFire.ts` | QFES current + warnings. |
| SA | `sources/saFire.ts` | CFS feed. |
| VIC | `sources/vicEmergency.ts` | VicEmergency (ambulance + fire + warnings). |
| WA | `sources/waEmergency.ts` | DFES feed. |
| NT | `sources/ntFire.ts` | NT Fire. |
| Satellite | `sources/firms.ts` | NASA FIRMS hotspots. |

**Road feeds** (writing to `traffic_*`):

- **NSW:** `sources/tfnsw.ts` for incidents + roadwork + floods + major
  events. Merged into `traffic/{incidents,roadwork,flood,majorevent}`
  by kind.
- **Interstate:** `sources/interstateRoads.ts` for QLD/SA/ACT/VIC. SA is
  per-job with road lines (deployed 2026-11-02). VIC adds work-hours-only
  closures (deployed 2026-11-08).

**Power outages** (writing to `outages`):

- 10 distributors covered by `sources/outages/*`: Ausgrid, Endeavour,
  Essential, Dorsal (TasNetworks), AusNet, CitiPower, Powercor, Jemena,
  SA Power Networks, Western Power.
- Horizon is off by default: Cloudflare refuses the backend; owner has
  chosen not to work around it.
- Energex, Ergon, Tasmania were removed by the owner. Do not re-add.
- Map variant served by `/api/outages-map/*`; list variant by
  `/api/ausgrid/outages` (under-way only, so the bot is not flooded).

**Weather:**

- `sources/weather*.ts` read the self-hosted Open-Meteo at
  10.1.0.135:8081 (prod `.env` only). Models are pinned (BOM dead in
  mirror); UV only via CAMS; flood stays public and paced.
- Fire tower images come through `sources/centralwatch.ts` using a
  per-camera POST `/view-token` → `x-wt-token` header + 15 s-aligned ts.
  Upstream anti-scraping may break it again.

**News + aviation + marine:** `sources/{news,aviation,beach,saRoads,…}.ts`.

Each source implements the registration pattern in
`sources/registerAll.ts` and `sources/registerPower.ts`.

---

## 6. Flow: user visits the dashboard

1. **Browser requests `https://ausaware.forcequit.xyz/map.html`.**
   Apache serves it from the repo webroot. (Legacy nswpsn.forcequit.xyz is
   301-redirected during the CF cutover window; both origins kept in
   `firstParty` on purpose.)
2. **Browser loads JS modules.** `map.html` pulls in `map-editor-module.js`
   (bump `?v=N` whenever that module changes), `map-weather-module.js`,
   `fire-vocab.js`, `fleet-vocab.js`, `livetraffic-vocab.js`, plus
   Leaflet.
3. **Session.** `api-session.js` resolves session state. The browser's
   session token is a cookie set by the backend's `/api/session/*`.
4. **API fan-out.** Map calls:
   - `/api/v1/fires` (unified, replaces per-state).
   - `/api/v1/outages` (unified).
   - `/api/v1/history` (archive reads by feed × window).
   - Per-category endpoints for anything not in v1 yet (traffic kinds,
     centralwatch imagery, adsb snapshot, …).
5. **Rendering.** Each dataset is drawn as a Leaflet layer; the pin
   colour encodes **state** (alert level / status), the icon encodes
   **category**. No glow effects.
6. **Live updates.** On dashboards that need push, the browser opens a
   WebSocket to `/api/node-ws/browser` (sibling of the node ws) and
   receives live calls and ADS-B positions. `live.html` is the primary
   consumer.
7. **Localstorage.** Mostly session + idle-guard timers + remembered
   filter state. No sensitive data.

---

## 7. Flow: Discord bot

### 7.1 Outbound (alerts)

1. **Config.** A guild admin runs `/alert <channel> [type] [role]` or
   `/pager <channel> [capcodes] [role]`. The bot writes the subscription
   into its own DB (`discord-bot/database.py`).
2. **Alert poller.** `alert_poller.py` runs every ~60 s. For each enabled
   source (fires, outages, roadwork, pager), it hits the backend's public
   API with a static client key (not a browser session).
3. **Fan-out.** Each new record is matched against each channel's
   subscription filter; new matches become embeds. `embeds.py` builds the
   embed with the agency colour and the standard footer.
4. **Classification on the backend side.** The request is classified as
   `discord-bot` by UA (`AusAwareBot/…`, legacy `NSWPSNBot/…`) or
   `X-Client-Type: discord-bot`. `backends/node/src/server.ts:148` is
   the classifier.
5. **Bug-report / suggestion intake.** The report has a public status on
   a Discord board (status changes relayed by the backend); tickets stay
   private. Staff link a report to a ticket for a thread. Discord
   intake *deletes* the member's message and the bot reposts signed
   (`services/botActionSign.ts`).

### 7.2 Inbound (report + feedback)

1. Member messages into the bug-report or suggestion channel.
2. Bot removes the member's message.
3. Bot re-posts signed, attaches screenshots (`services/incidentImages.ts`).
4. Status updates on the public board flow through the backend →
   bot write-back.

---

## 8. Flow: node enrol + auto-update

1. **Operator mints an enrol code** on `staff.html` under Nodes
   (owner/staff-only; `requireRole(canManageNodes)`).
2. **New node installer** is handed the enrol code and server URL
   (`api.forcequit.xyz`). The installer writes `/etc/nswpsn-node.toml`,
   downloads the correct agent binary, and starts the systemd service.
3. **Agent boots and enrols.** `cmd/nodeagent/main.go:288` does
   `enrol.Exchange(...)`. Backend route: `api/node-enrol.ts`. The
   exchange burns the code and issues a per-node token; the node writes
   it to `/var/lib/nswpsn-node/token`.
4. **WebSocket connect.** Agent opens
   `wss://api.forcequit.xyz/api/node-ws/agent`, says hello with its
   token + version, gets a `helloAck` with `updateAvailable`.
5. **Manifest fetch.** Agent hits
   `https://ausaware.forcequit.xyz/downloads/node-versions.json` (via
   `api/node-updates/manifest`, kind-aware remap). The backend hashes the
   binary at serve time rather than carrying the sha256 in the manifest
   for agent binaries (sdrtrunk and rdio keep their sha256 because they
   come from GitHub releases).
6. **Agent self-update IS armed.** The agent compares its own version
   to the manifest's `agent.version` and, on a higher value, downloads,
   verifies, swaps in place, re-execs. Documented in each component's
   per-node doc. (A separate memory note once said self-update was
   disarmed; that is out of date — reality is armed.)
7. **Deploy cadence.** Bumping `node-versions.json` on dev-beta → push
   → owner deploys → file served → agents pick up on next check.
   Nothing automatic between push and deploy.

---

## 9. Flow: deploy

1. **Change is committed to `dev-beta`.** Never `main` directly. Memory
   rule: `feedback_dev_beta_workflow` — merge to main only on explicit
   user request.
2. **Push to GitHub.** `git push origin dev-beta`.
3. **The user (owner) deploys.** `deploy.sh` runs on the prod web host:
   - `git checkout package-lock.json` before pull (lockfile is reset
     by the deploy itself; commit lockfile fixes if needed).
   - Pull, install, build, restart `pm2` app `api-node` (which runs
     `dist/index.js` directly, not the ecosystem.config.js; `NODE_ENV=dev`
     on purpose for coloured pm2 logs).
   - Rebuild agent binaries whose `node-versions.json` version has
     changed, publish to `/downloads/`, refresh sha256 sidecars.
4. **No auto-deploy.** A push alone is not live; pm2 is only restarted
   by the owner's `deploy.sh`.
5. **SSH prod is view-only.** No INSERT/UPDATE/DELETE in prod DB from
   SSH; no `pm2 restart`.

---

## 10. Flow: auth classes

Three live auth classes, picked by caller:

| Class | Carrier | Where it applies | Where the key lives |
|-------|---------|-------------------|---------------------|
| Browser session | cookie `aa_session` | the website | minted on login, Supabase-verified |
| DB API key | `Authorization: Bearer …` | CLI + bot + rdio + nodes | `api_keys` table, plaintext once at mint, user-approved per application |
| Static key | form field / query | legacy rdio downstream + bot | env-config, single per role |

Keys are **requested by users**, **approved by owner or staff** on
`staff.html` (`/api-keys`), minted plaintext once by the user.

- Browser sessions are refused on DB API keys (Origin-locked).
- DB API keys are refused with an `Origin` header (CLI-only).
- No Turnstile.
- Privileged backend endpoints also check Supabase JWT + role
  (`services/auth/supabaseJwt.ts`). The `.env` must set
  `SUPABASE_JWT_SECRET` (the legacy HS256 secret — **not** the
  service-role key) or admins 403/lock out.

Data storage split:

- Incidents + user roles → the backend's Postgres (CT 104).
- Supabase → auth/identity only. Don't flag "RLS on incident tables"
  — those aren't in Supabase.

---

## 11. Flow: scanner feed

- Live scanner feed lands via `api.forcequit.xyz/api/scanner-ingest`.
- A **working feed** logs nothing, relays under the BACKEND NODE LAYER
  key, and 404s on the frontend origin.
- "Is it up?" is answered by `nodes.last_seen_at`, not an ingest log.

---

## 12. Flow: hourly summary

- `/api/summaries/hourly` is a Gemini-generated hourly summary.
- Backend prefetches at **HH:55** so Gemini's response is in-hand before
  the on-the-hour release.
- The last ~5 minutes of each hour are deliberately missing from the
  prefetch — that is the design, not a bug.

---

## 13. Flow: feedback + reports

Two tracks:

- **Feedback / suggestions** — public status on a Discord board.
  Status changes are relayed only. The member's inbound message is
  deleted after the bot copies it into the report.
- **Tickets** — private, staff-only. Staff may link a report to a
  ticket to attach a thread. Bot writes are *signed*
  (`services/botActionSign.ts`) so the audit trail distinguishes
  bot-origin from human-origin.

---

## 14. Flow: staff workflows

On `staff.html`:

- **Nodes tab** — per-node tuners (no freq setter; Auto by default,
  sdrtrunk allocates), channels CRUD, "Recheck SDRs" for pager and
  adsb, "Trigger update" to force a manifest re-check on the node,
  rdio aliases, sdrtrunk aliases synced globally, rdio
  systems/talkgroups/units synced to all nodes.
- **Site survey** — staff-only trigger, backend owns the 65% bar.
  Radio nodes locate by State + LGA + Suburb; the RFS zone field is
  retired for them.
- **Data changes** — a `data_feeder` role edits the agency Extended
  tables (served from Postgres, seeded once from CSVs). Edits go
  through an approval flow (owner-instant), reviewed on staff
  Requests → Data changes (`services/agencyData.ts`, migration 048).
- **The Wire** — `media_feeder` role authors articles; phase-1 built
  on dev-beta. Video is phase 1.5 (R2 hosting).
- **Bot actions** — a signed bot action is auditable as bot-origin.

---

## 15. Flow: live dashboard

- `live.html` is a thin shell + `live.css` + `live.js` (bump `?v=`
  when the module changes).
- National with a state filter; per-state trends; colour = warning level
  only.
- The dashboard partitions receptions into Overview tiles. A reception
  is one observed (node, site, talkgroup) pair, counted not multiplied.
  ENC (encrypted) beats no-TGID.

---

## 16. Flow: data history + archive

- Cold storage in Postgres with partitions by day
  (`services/archiveExtract.ts`, `archiveLatestBackfill.ts`,
  `archiveLatestDimsBackfill.ts`, `archiveLatestRecompute.ts`).
- Public reads through `/api/v1/history`.
- `node_radio_events` partitioning (deploy 1: `135_nre_partition.sql`,
  deploy 2: daily partitions with DROP retention, 8838067) cuts hot
  update share from ~100 % to ~2 %.
- ADS-B history in minute chunks (`services/adsbHistory.ts`,
  migration 139; `adsb_tracks` dropped, migration 140).

---

## 17. Cross-cutting concerns

**Rate limiting / throttling.** Each external source has its own
polling cadence registered in `sourceRegistry.ts`; `swrCache.ts` wraps
reads to avoid thundering the upstream on bursts.

**Memory.** `memoryWatch.ts` + `procMemory.ts` guard against leaks on
prod. The web host VM (10 GB) runs Apache + node backend + bot +
chrome-headless + pm2 only — Postgres is a separate VM, so tuning
work on web-host RAM ignores it.

**Error handling.** `api/v1/respond.ts` has the unified v1 error shape.
Classic routes vary; `onError` and `notFound` catch misses.

**Scheduled jobs.** `services/cleanup.ts` prunes old partitions and
caches; `statsArchiver.ts` rolls daily stats.

---

## 18. What this document does not cover

- ADR history — see `docs/adr/`.
- Detailed DB schema — see migrations under `backends/node/src/db/migrations/`.
- Each API route's request/response shape — see `docs/api.md` and the
  live OpenAPI at `/api/v1/openapi`.
- Per-component deep dives — see `docs/components/`.

This doc is the connective tissue between them: how a packet or a page
request becomes a visible outcome, step by step.
