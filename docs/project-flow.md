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
   (P25 voice), `pager` (POCSAG pagers), `adsb` (aircraft transponders).
   Each kind is a separate Go module under `feeder-nodes/<kind>/`.
2. **Backend** — Node.js + TypeScript (Hono) under `backends/node/`. Hosts
   the ingest endpoints, the public API, the poller for external sources,
   the WebSocket hub for live nodes, and a 143-migration PostgreSQL schema.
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
          │ FIRMS satellite · ADS-B upstreams · AnyTrip         │
          │ transport · news feeds · …                          │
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
| Node | A feeder-node agent on a volunteer machine: a receiver (radio, pager, or adsb: Linux box + SDR dongle + agent binary), or a poll node (no radio; fetches aircraft data from its own connection when the server asks). |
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
   recording + metadata per transmission.
3. **rdio-scanner** (operator's AkumasCoffin fork) runs on the node too,
   bound to `127.0.0.1:17391`. sdrtrunk-vce pushes each finished recording
   into local rdio.
4. **The agent relays the audio upstream.** The local rdio has exactly one
   downstream, the agent's own loopback relay listener; the agent forwards
   each upload to `POST /api/node-ingest/call-upload` with its node token
   (`X-Node-Token`). `/api/scanner-ingest` is a different door, for
   contributors running their own rdio without a node (see
   [`scanner-feed-setup.md`](scanner-feed-setup.md)).
5. **The activity feed is shipped separately.** `internal/activityship` polls
   sdrtrunk-vce's `/activity/events` every few seconds and posts it to
   `POST /api/node-ingest/activity`. This is what writes
   `node_radio_events` (partitioned daily, migrations `130`–`136`), including
   encrypted traffic that has no audio. The backend also:
   - checks talkgroups against the unified catalogue
     (`services/talkgroupCatalog.ts`);
   - forwards the audio upload to the central rdio-scanner with
     `RDIO_INTERNAL_API_KEY`, so the listening interface has a canonical
     record (the backend never writes to the rdio database; it only reads it);
   - bumps hourly rollups per talkgroup, unit and site
     (`services/nodeHourlyRollup.ts`);
   - updates the in-memory live window (`services/nodeLive.ts`,
     `services/nodeCallWindow.ts`).
6. **Pages poll; only nodes and staff hold sockets.** The WebSocket hub
   (`services/nodes/hub.ts`, `api/node-ws.ts`) has two paths:
   `/api/node-ws/agent` for node agents (control, status, commands) and
   `/api/node-ws/staff` for staff views. Public pages, `/live` included, poll
   the REST API.
7. **Patches are applied.** Two sources:
   - `rdioScannerPatches` — operator-configured, ranked, stable.
   - `rdioScannerCalls.patches` — per-call automatic patches, unordered.
   Grouping on Live and Logs reads the first; both are honoured in the
   Logs view. "OTA" is a *talker alias* on a RID, **not** a patch.
   (`services/rdioPatches.ts`; backend is read-only on the rdio DB.)
8. **Transcription.** The central rdio's `transcripts` plugin sends audio to
   `api/whisper/v1/` on the backend. `services/whisperRouter.ts` picks a
   healthy whisper host (pc, vm) and forwards; the transcript is stored in the
   plugin's own table, `plugin_transcripts_calls`, in the rdio database. WSL whisper dies without a held handle; quarantine logic
   covers probe-passing-work-failing hosts.
9. **The call never becomes a map pin.** Voice is not location data.
   Receptions produce *counts* and *sites* on Live, Logs, and the public
   dashboard; they don't put icons on the map. Compare with the pager flow
   below, where a message with an address does.
10. **Push alerts.** `services/alerts/transcriptAlerts.ts` matches each new
    transcript against every subscriber's keywords and presets, on the
    talkgroups they picked (all, if none), and sends a match to that
    subscriber's own **ntfy** topic. With `ALERTS_AI_URL` set, matches first
    go to a local LLM (`incidents.ts` / `aiCheck.ts`) with receptions from the
    same talkgroup or radio IDs, and only ones it confirms as an incident are
    sent; fleet presets get a job instead. This is not a Discord path: the bot does
    not alert on radio receptions.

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
3. **multimon-ng decodes POCSAG** (512, 1200 and 2400 baud; no FLEX) out of
   the rtl_fm audio stream. `internal/reader` renders one `reader.sh` per
   dongle from embedded templates: `rtl_fm → multimon-ng → curl`.
4. **Decoded pages flow to the agent** over its loopback relay listener
   (`127.0.0.1:17390`). The agent does **no parsing**: it queues the raw
   lines and forwards them.
5. **The agent posts to the backend** at `POST /api/node-ingest/pager-upload`
   with its node token. The backend forwards into the self-hosted Pagermon
   (`PAGERMON_INGEST_URL`, per-state variants), substituting the Pagermon key
   itself; those credentials never reach a node.
6. **The map reads Pagermon back.** `sources/pager.ts` polls Pagermon,
   filters (`services/pagerFilter.ts`), extracts coordinates that are
   already in the message body (`parsePagerCoords`, range-checked against
   Australia) and archives each page. `/api/pager/hits` (and
   `/api/v1/pager/hits`) serves them; a page with no usable coordinates is in
   Logs but not on the map. **FRNSW pages are the exception:** a `FRINC`
   turnout pages a fire station and names no incident location, so it is
   placed at the station that turned out (`TURNOUT: N`, else the paged
   capcode's station) from `backends/node/assets/frnsw-stations.json`
   (`services/frnswStations.ts`) and marked `location: "station"`. The map
   draws those with a red station icon, one per station, never merged onto
   an incident pin.
7. **Discord fan-out** by capcode subscription. `alert_poller.py` pulls
   recent pages, matches against each server's `/pager` subscriptions,
   and posts embeds. FRNSW station pages are posted too; their card names
   the station and says the location is the station, not the incident. The bot deletes member screenshots from report
   intake channels and re-posts them signed; the pager fan-out is a
   read-only outbound.

---

## 4. Flow: aircraft reception (adsb node → map / lightcone)

1. **1090 MHz dongle** on the adsb node receives ADS-B squitter from
   aircraft overhead.
2. **dump1090-fa** runs under the adsb agent as a supervised process.
   Produces position + velocity + hex + callsign per aircraft.
3. **Agent uploads snapshots** to `POST /api/node-ingest/adsb-upload` over
   HTTPS every 2 seconds (each upload a complete restatement of what the
   decoder sees). The WebSocket is for control and status only.
4. **Backend fan-in** at `services/nodes/adsbNodeStore.ts`: multiple nodes
   covering the same aircraft are deduped (same hex, close times).
5. **Postgres writes:**
   - `adsb_tracks` was dropped in migration `140` — track history moved to
     minute-chunked storage in `139_adsb_track_chunks.sql`.
   - Per-node hourly rollups (`adsb_hourly`, migration `107`).
   - Coverage grid updated (`adsb_coverage`, migration `104`).
   - Lightcone (3D coverage with terrain LOS and antenna height, migration
     `142`): `services/nodes/adsbLightcone.ts`. Empty until data accrues.
6. **Staff and owner views** are shaped in `services/nodes/adsbNodeView.ts`
   and drawn by `js/adsb-radar.js` and `js/adsb-lightcone.js` on `/feeder` and
   `/staff`.
7. **Upstream sharing.** FlyItalyADSB is a 5th gateway (key-gated,
   1 req/12 s over NSW quadrants, CC BY-SA credit). Daily globe_history
   gap-fill (`adsbGlobeHistory.ts`, 139 series).
8. **Public reads.**
   - `/api/v1/adsb/info/{hex}` returns public airframe + route from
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
| SA | `sources/saFire.ts` | CFS (`data.eso.sa.gov.au/feeds/prod/cfs_current_incidents.json`, nested, moved Dec 2026) and MFS (`/prod/mfs/criimson/`, flat). SA "Level 1-3" is the incident size, kept as `incidentLevel`; `alertLevel` comes only from the `category` of CFS warning messages; their `warning_type` is the call to action, kept as `action`. |
| VIC | `sources/vicEmergency.ts` | VicEmergency (ambulance + fire + warnings). Its fire danger rating and total fire ban records are dropped, as they cover whole districts and are not incidents; `sources/vicFireDanger.ts` reads those from the CFA's forecast RSS, with VicEmergency's `conditions` block as the backup, for the map's Fire bans and danger overlay. |
| WA | `sources/waEmergency.ts` | DFES feed. |
| TAS | `sources/tasAlert.ts` | TasALERT: incidents and warnings in one 7 MB file, downloaded once for both; several warnings can be attached to one incident. Also its fire bans / permit areas and safer places, which are map layers and not archived. |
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
- Fire tower cameras (`sources/centralwatch.ts`) are **off** and not on the
  map: Central Watch's terms ban automated collection and republishing without
  a Partner API licence. `CENTRALWATCH_ENABLED` must stay unset without one.

**News + aviation + marine:** `sources/{news,aviation,beach,saRoads,…}.ts`.

Each source implements the registration pattern in
`sources/registerAll.ts` and `sources/registerPower.ts`.

---

## 6. Flow: user visits the dashboard

1. **Browser requests `https://ausaware.forcequit.xyz/map.html`.**
   Apache serves it from the repo webroot. (Legacy nswpsn.forcequit.xyz is
   301-redirected during the CF cutover window; both origins kept in
   `firstParty` on purpose.)
2. **Browser loads JS modules.** `map.html` pulls in `js/map-editor-module.js`
   (bump `?v=N` whenever that module changes), `js/map-weather-module.js`,
   `js/map-tooltip.js`, `js/ais-vocab.js`, `js/fire-vocab.js`,
   `js/fleet-vocab.js`, `js/livetraffic-vocab.js`, plus Leaflet.
3. **Session.** `js/api-session.js` asks `POST /api/session/token` for a
   short-lived **browser session token** (`bt1.…`), keeps it in
   `sessionStorage` and sends it on API calls. It is not a cookie.
4. **API fan-out.** Map calls:
   - `/api/v1/fires` (unified, replaces per-state).
   - `/api/v1/outages` (unified).
   - `/api/v1/history` (archive reads by feed × window).
   - Per-category endpoints for anything not in v1 yet (traffic kinds,
     adsb snapshot, …).
5. **Rendering.** Each dataset is drawn as a Leaflet layer; the pin
   colour encodes **state** (alert level / status), the icon encodes
   **category**. No glow effects.
6. **Updates are polled.** Public pages poll the REST API on per-source
   intervals (`js/live.js` keeps a table of them, 2–15 minutes). There is no
   browser WebSocket; the hub serves only node agents and staff views.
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
   intake files each message as a signed `POST /api/discord/feedback`
   (HMAC with `BOT_ACTION_SIGNING_SECRET`, verified by
   `services/auth/botSigned.ts`) and then deletes the member's message.

### 7.2 Inbound (report + feedback)

1. Member messages into the bug-report or suggestion channel.
2. Bot removes the member's message.
3. Bot files it to the backend (signed) and re-posts any screenshots on the
   board post, since the member's own attachments go with the deleted
   message. (`services/incidentImages.ts` is unrelated: it stores photos
   attached to map incidents.)
4. Status updates on the public board flow through the backend →
   bot write-back.

---

## 8. Flow: node enrol + auto-update

1. **A node row exists for a contributor** (`feeder:rf` for a radio, pager
   or ADS-B node, `feeder:poller` for a poll node; see `roleForKind` in
   `services/nodes/registry.ts`), and they open `/feeder`.
2. **They download an installer** for that node:
   `POST /api/feeder/download/{linux,windows}` (`api/feeder.ts`,
   `serveInstaller`, Supabase JWT, ownership-checked). The backend mints a
   single-use **enrolment code** for the node and bakes it into a generated
   script (bash, or PowerShell for a Windows radio node). The script fetches
   the agent from the site's `/downloads`, writes
   `/etc/nswpsn-node/agent.yaml` with the `enrol_code`, and installs the
   service.
3. **Agent boots and enrols.** `cmd/nodeagent/main.go:287` calls
   `enrol.Exchange(...)` against `POST /api/node-enrol`. The exchange burns
   the code and issues a per-node token, which the agent writes back into
   `agent.yaml` (with its install id).
4. **WebSocket connect.** Agent opens
   `wss://api.forcequit.xyz/api/node-ws/agent`, says hello with its
   token + version, gets a `helloAck` with `updateAvailable`.
5. **Manifest fetch.** Agent calls `GET /api/node-updates/manifest` with its
   node token (kind-aware: a pager node is served `pager-agent` as its
   `agent`, and so on). The backend hashes the
   binary at serve time rather than carrying the sha256 in the manifest
   for agent binaries (sdrtrunk and rdio keep their sha256 because they
   come from GitHub releases).
6. **Agent self-update IS armed.** The agent compares its own version
   to the manifest's `agent.version` and, on a higher value, downloads,
   verifies, swaps in place, re-execs. Documented in each component's
   per-node doc.
7. **Deploy cadence.** Bumping `node-versions.json` on dev-beta → push
   → owner deploys → file served → agents pick up on next check.
   Nothing automatic between push and deploy.

---

## 9. Flow: deploy

1. **Change is committed to `dev-beta`.** Never `main` directly; only the
   owner merges to `main`, at release.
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

Four credentials get through the gate (`services/auth/apiKey.ts`):

| Class | Carrier | Who holds it |
|-------|---------|--------------|
| Supabase JWT | `Authorization: Bearer <jwt>` | a signed-in person; roles are checked on top for privileged routes |
| Browser session token | `bt1.…`, minted by `POST /api/session/token`, kept in `sessionStorage` | any first-party page. Bound to the requesting address and User-Agent and needs a first-party `Origin`/`Referer`; a copied token fails |
| Named API key | `ak_…` via `Authorization: Bearer` or `X-API-Key` | a person's key from the `api_keys` table. Refused when a browser `Origin` is present; reads only its scopes |
| Static site key | `NSWPSN_API_KEY` via Bearer, `X-API-Key` or `?api_key=` | server-side callers only (Discord bot, rdio's transcripts plugin). No longer handed to browsers |

Node agents use their own `X-Node-Token`, and rdio-facing ingest routes use
their own keys (`SCANNER_INGEST_KEY`, form fields), outside this gate.

Named keys are **requested by users** from their profile, **approved by
owner or staff** on `staff.html` (Moderation → API keys), then generated
once by the user.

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

- A contributor's own rdio-scanner forwards to
  `api.forcequit.xyz/api/scanner-ingest` as a downstream, authenticated with
  `SCANNER_INGEST_KEY`. With that variable unset the route answers 404.
- The backend shifts timestamps by `SCANNER_TIME_OFFSET_MS` and forwards to
  the central rdio with `RDIO_INTERNAL_API_KEY`. Transcripts from the
  contributor's own transcripts plugin are relayed the same way
  (`/api/call-transcript`).
- A working feed logs nothing unless `SCANNER_INGEST_DIAG` is on. "Is it
  up?" is answered by its `scanner-<hash>` row's `nodes.last_seen_at`, not an
  ingest log. See [`scanner-feed-setup.md`](scanner-feed-setup.md).

---

## 12. Flow: hourly summary

- `services/llm.ts` generates a Gemini hourly summary into
  `rdio_summaries`; `/api/summaries/latest` (and `/api/v1/…`) serves the
  newest. See [`components/transcription.md`](components/transcription.md).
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
  ticket to attach a thread. The bot's filings are HMAC-signed
  (`BOT_ACTION_SIGNING_SECRET`; `services/auth/botSigned.ts` verifies), and
  so are the dashboard's queued bot actions in the other direction
  (`services/botActionSign.ts`), so neither side acts on an unsigned row.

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
- **Bot actions** — the dashboard queues actions for the bot in
  `pending_bot_actions`, HMAC-signed so the bot refuses anything the backend
  did not write.

---

## 15. Flow: live dashboard

- `live.html` is a thin shell + `live.css` + `js/live.js` (bump `?v=`
  when the module changes).
- National with a state filter; per-state trends; colour = warning level
  only.
- The dashboard partitions receptions into Overview tiles. A reception
  is one observed (node, site, talkgroup) pair, counted not multiplied.
  ENC (encrypted) beats no-TGID.

---

## 16. Flow: data history + archive

- Archive families (`archive_rfs`, `archive_traffic`, `archive_power`,
  `archive_misc`, …) in Postgres, range-partitioned by month on
  `fetched_at` (migration `002`), append-only (`services/archiveExtract.ts`, `archiveLatestBackfill.ts`,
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
