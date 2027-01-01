# AusAware architecture

How the whole system fits together, and the full trace from a radio transmission
in the air to where it surfaces. A pager transmission becomes a map pin; a voice
transmission does not, and step 9 explains why.

Every claim here names the file it came from. If a path in this document does not
exist, the document is wrong — fix it.

Before changing anything, read [`../OPERATING-RULES.md`](../OPERATING-RULES.md).

---

## The shape of it

```
      public APIs                 off-air RF                 contributors
  (RFS, BOM, LiveTraffic,     (P25 voice, POCSAG,          (map editor,
   power, FIRMS, ADS-B,        ADS-B 1090 MHz)              The Wire)
   TfNSW, AnyTrip, …)                 │                          │
          │                           ▼                          │
          │                  ┌──────────────────┐                │
          │                  │  feeder nodes    │                │
          │                  │  radio · pager   │  Go 1.26       │
          │                  │  aircraft        │                │
          │                  └────────┬─────────┘                │
          │                   WS + HTTPS relay                   │
          ▼                           ▼                          ▼
   ┌─────────────────────────────────────────────────────────────────────┐
   │              backends/node  —  TypeScript + Hono                   │
   │                                                                    │
   │   src/index.ts        boot: migrate, register, prewarm, poll, serve │
   │   src/services/       poller · node hub · whisper router · LLM      │
   │   src/store/live.ts   LiveStore — current state, in memory          │
   │   src/store/archive.ts ArchiveWriter — history, into Postgres       │
   │   src/api/*.ts        63 route modules, composed by src/server.ts  │
   └───────┬──────────────────────────┬─────────────────────┬───────────┘
           │                          │                     │
           ▼                          ▼                     ▼
   static site (repo root)      Discord bot            PostgreSQL
   Leaflet, no build step       discord-bot/bot.py     (canonical store)
   map · live · logs · wire     presets · dispatch     143 migrations
```

Three things are **outside** the backend and must not be confused with it:

- **The central rdio-scanner** — its own server with its own PostgreSQL. The
  backend forwards receptions into it, and reads its database **read-only**
  (`src/services/rdio.ts`). Never writes there.
- **The central Pagermon** — self-hosted. The backend polls it for the map
  (`PAGERMON_URL`) and forwards pager node traffic into it
  (`PAGERMON_INGEST_URL`).
- **The two whisper servers** — external hosts, source not in this repo. See
  [`components/transcription.md`](components/transcription.md).

**Supabase is authentication and identity only.** PostgreSQL is the canonical
store for incidents, archive, roles, node registry and everything else.

## Backend boot order

`backends/node/src/index.ts` is the entry point. `preflight()` runs before the
port is bound, in this order:

1. `liveStore.hydrateFromDisk()` — repopulate the live cache from
   `STATE_DIR/<source>.json` so a restart does not serve empty data.
2. `runMigrations()` — `src/db/migrate.ts`, idempotent. A failure is logged at
   `fatal` and startup continues, but `/api/health` then answers **503** with
   `status: "degraded"` and `migrations.failed` naming the file, until a boot
   whose migrations all apply.
3. `registerAllSources()` + `registerAllPowerSources()` — every upstream
   declares itself in the registry. Nothing fetches yet.
4. `liveStore.startPersistLoop()`, `ensureArchivePartitions()`,
   `archiveWriter.startFlushLoop()`.
5. Background loops: activity mode, filter cache, stats archiver, hourly
   cleanup, node-event pruner, node hourly rollup, ADS-B daily flush, node
   uptime flush, whisper health probe, video processor, Wire purge, memory watch.
6. `prewarmAll(30_000)` — every source's first poll fires in parallel with a 30s
   ceiling, so the first request after a restart is not served an empty store.
7. `startPolling()` — the registry is walked and each source gets its own
   interval.
8. Then `createApp()` from `src/server.ts`, `serve()` on `config.PORT`
   (default 3000), and `attachNodeWebSockets(server)`.

Shutdown (`SIGTERM`/`SIGINT`) drains in-flight requests first, then stops the
loops in dependency order — pollers before the writers — then flushes LiveStore
and ArchiveWriter and closes all three connection pools. This matters: a
transcription in flight is a reception's only chance at a transcript, and rdio
does not come back for it.

## The two stores

`src/store/live.ts` — **LiveStore**. The current snapshot of every source, in
memory, keyed by source name. Every `/api/*` live endpoint reads from here and
**never from PostgreSQL**. Persisted per source to `STATE_DIR/<source>.json` via
temp-file-plus-rename, so the file on disk is always either the previous
snapshot or a complete current one.

That separation is the point. The old architecture kept live state and history in
the same tables with UPDATE-driven liveness columns, and the write contention
that produced was the root cause of repeated cascading failures.

`src/store/archive.ts` — **ArchiveWriter**. Batched inserts into four
partitioned tables: `archive_traffic`, `archive_rfs`, `archive_power`,
`archive_misc` (`ArchiveTable`, `archive.ts:32`). A source declares its family in
the registry; `familyTable()` maps family to table. `/api/data/history` reads
them — the read side's list is `ALL_ARCHIVE_TABLES` in
`src/services/dataHistoryQuery.ts:93`, the same four — and so does `/logs`.

## Path 1 — a polled source reaches the map

Take NSW RFS incidents.

1. **Declare.** `src/sources/rfs.ts` calls `registerSource({ name:
   'rfs_incidents', family: 'rfs', intervalMs: 60_000, fetch })`. The registry
   contract is in `src/services/sourceRegistry.ts`: a stable `name` (also the
   LiveStore key), an archive `family`, a poll cadence, and an async `fetch()`
   that returns a snapshot of whatever shape that source likes — the store is
   opaque to it.
2. **Register.** `src/sources/registerAll.ts` calls that module's `register()`
   once at boot.
3. **Schedule.** `src/services/poller.ts` walks the registry and arms one
   `setInterval` per source at its own `intervalMs`. Every source polls on that
   single interval, 24/7 — the old active/idle split tied to a page-activity
   heartbeat was removed, because the Discord bot is a round-the-clock consumer.
   A failing fetch increments a failure counter and gets backoff
   (`src/sources/shared/backoff.ts`), and feeds per-source health
   (`src/services/sourceHealth.ts`, surfaced on `/api/status`).
4. **Store.** The snapshot lands in LiveStore under `rfs_incidents` and fans out
   to `archive_rfs` rows. A source whose snapshot is neither a GeoJSON
   `FeatureCollection` nor a flat array supplies its own `archiveItems()` — the
   pager source does, so each message becomes its own row instead of the whole
   snapshot landing as one wrapper.
5. **Serve.** `src/api/rfs.ts` reads LiveStore and answers
   `GET /api/rfs/incidents`. `src/server.ts` mounts it. The global
   `requireApiKey` gate applies; `/api/health`, `/api/config`, `/api/heartbeat`
   and a short list of others are public. A page authenticates with a
   short-lived browser session token it requests from
   `POST /api/session/token`; the token is issued only to first-party origins
   and bound to the requesting browser, which is why CORS and the token gate
   share one narrow allowlist of exact first-party origins
   (`src/services/auth/firstParty.ts`) rather than a wildcard.
   "First-party" is read from the Origin/Referer headers, which only a
   browser is made to tell the truth about: any script can send them and mint
   a token too. So the token marks a request as *page-shaped*, not as
   trusted — a route that must not be open to anyone checks for more than
   passing the gate (the whisper path takes only the static key; role
   answers at `/api/check-editor` and `/api/check-admin` go only to the
   account itself or to staff, by Supabase JWT).
6. **Draw.** `map.html` fetches `/api/rfs/incidents` and adds Leaflet markers.
   For a set of cheap GETs (`CACHEABLE_PATHS` in `src/server.ts`) a 2xx
   answer carries `Cache-Control: public, max-age=30, stale-while-revalidate=300`,
   so a browser re-reading within 30 s does not ask again. Cloudflare passes
   API answers through uncached (`cf-cache-status: DYNAMIC`). A refusal or a
   failure gets no such header: kept, a 401 would be handed straight back to
   the page's retry with a fresh token.

### Registry contents

About 43 entries on a default boot: the 39 catalogued in
`backend.md`'s source table plus the four weather sub-sources
(`weather_air`, `weather_flood`, `weather_grid`, `weather_marine`) that
register from their own source files. The two Ausgrid sources do not
register when `AUSGRID_DISABLED` is set to `true`
(`backends/node/src/sources/ausgrid.ts:353`).
The other states' electricity distributors (`ausnet`, `citipower`, `powercor`,
`jemena`, `sapn`, `westernpower`, `horizon`) add one entry each, family
`power`, as their source files under `backends/node/src/sources/outages/`
are added — `citipower` and `powercor` share `cppc.ts` — each with its own
`<NAME>_DISABLED` switch. `/api/status` lists the authoritative live count.
Cadences range from 8s (`adsb_aircraft`) to 30m (`weather_current`). The full
list with each cadence is in the
[backend component doc](components/backend.md#the-source-registry).

### Layers that are not registry sources

- **Public transport** — `src/sources/tfnsw.ts` and `src/api/transport.ts`.
  AnyTrip supplies route metadata, colours, shapes and headsigns; official TfNSW
  GTFS-Realtime supplies authoritative vehicle coordinates where it knows the
  trip, plus service alerts. Positions are **off by default**
  (`TFNSW_POSITIONS_DISABLED=true`) because layering the raw TfNSW frame over
  AnyTrip's interpolation made trains jump. Alerts need only `TFNSW_API_KEY`.
  `/api/transport/*` is deliberately excluded from the cacheable-path list: that
  middleware ignores query strings, so a CDN would cross-serve one viewport's
  vehicles to every viewport.
- **MarineTraffic** — needs a real browser session, so it parks a Playwright
  Chromium tab (`src/services/marinetrafficBrowser.ts`). Kill switch
  `MARINETRAFFIC_DISABLED`; a host without Chromium still boots.
- **Central Watch** fire-tower cameras — off by default and not on the map, as
  their terms need a licence for automated use (`CENTRALWATCH_ENABLED`).
- **Essential Energy** — Cloudflare refuses plain requests, so
  `src/services/essentialBrowser.ts` loads the public outage page once every
  5 minutes in a headed Chromium (under its own Xvfb when `DISPLAY` is unset)
  and reads the JSON feeds the page uses. A challenge backs it off for 15 min
  up to 2 h, with no retries. Kill switch `ESSENTIAL_BROWSER_DISABLED`.
- **News RSS** — `src/sources/news.ts`, `/api/news/rss`.
- **Data breaches** — `src/sources/breaches.ts` (registry source `data_breaches`,
  30m, archived as `breach`), `/api/breaches`; the live page's Data breaches
  card (last 48 hours) and the logs page, which shows each edit as a past update.
- **What3Words** proxy, **boundaries**, **agency reference data**.

## Path 2 — a radio transmission reaches the public site

This is the trace the project exists for. Each step names its file.

### 1. In the air

A P25 transmission on the Government Radio Network. A volunteer's antenna and
RTL-SDR pick it up. If the talkgroup is encrypted there is no audio to recover —
the reception is still *observed* (identity, site, encryption flag) but it
carries nothing to listen to or transcribe. Most police traffic is in this
category.

### 2. SDR-Trunk decodes it

The radio node supervises a **forked, headless SDR-Trunk** build
(`AkumasCoffin/sdrtrunk-vce`, branch `feature/node-control`). The agent launched
it, downloaded it, and pinned it: `backends/node/assets/node-versions.json`
carries the version and per-platform sha256.

The fork exists because upstream SDR-Trunk is a GUI application. The fork adds a
headless control server — REST on `127.0.0.1:<P>`, spectrum WebSocket on `P+1` —
so an agent can drive it with no display and no human.
See [`components/forked-runtimes.md`](components/forked-runtimes.md).

### 3. Two things leave SDR-Trunk, on different paths

**Audio** goes to the node's own local rdio-scanner (also a pinned fork, on
`127.0.0.1:17391` — `feeder-nodes/radio-node/cmd/nodeagent/main.go:54-60`).
`internal/configapply` has configured that rdio with exactly one *downstream*,
pointing at the agent itself.

**Metadata** is read by the agent directly from the control server:

- `internal/activityship` GETs `/activity/events` after a persisted cursor every
  ~4s — a cursor-paged feed of reception, data and page activity carrying the
  real P25 identity (system id, talkgroup, source radio, site, encryption flag).
- `internal/siteship` GETs `/site/snapshots` every ~60s — per-P25-site metadata,
  including active patch groups.

### 4. The agent buffers, then relays

`internal/relay` is a localhost HTTP listener impersonating rdio's `call-upload`
endpoint. It **must** answer 200 — the local rdio drops the recording on
anything else — so it accepts, enqueues to `internal/queue` (a disk-backed,
bounded FIFO, one file per reception) and returns.

The queue drains to the backend over HTTPS:

| Agent sends | Backend route |
|---|---|
| audio + metadata | `POST /api/node-ingest/call-upload` |
| activity batches | `POST /api/node-ingest/activity` |
| site snapshots | `POST /api/node-ingest/site-snapshots` |
| site survey results | `POST /api/node-ingest/site-survey` |

All in `backends/node/src/api/node-ingest.ts`. Authentication is
`X-Node-Token` + `X-Node-Install` — **not** the site API key — which is why the
`/api/node-ingest/` prefix is exempt from the global key gate
(`src/services/auth/apiKey.ts`).

The disk queue is what makes a node survive its own internet. A dropped link
delays receptions; it does not lose them.

### 5. The backend forwards the audio and keeps the key

`call-upload` swaps the node's key for the single server-held
`RDIO_INTERNAL_API_KEY` and forwards into the central rdio-scanner at
`RDIO_INTERNAL_URL`.

That indirection is the design: there is exactly **one** key inside the central
instance, so cutting a node's feed is toggling its `enabled` flag in the staff
panel — not juggling rdio keys. The node never holds that credential. The same
applies to the pager path and `PAGERMON_INGEST_API_KEY`.

NSW Police Force talkgroups (10450–10485, 11701–11708, 12001–12275,
12501–12515; `isNswPfTalkgroup`) are acknowledged and **not** forwarded. The
force is encrypted, so an upload on one is a call whose encryption the decoder
missed and its audio is noise. Central rdio has none of these talkgroups and used
to answer 200 and discard them. They are not counted now.

### 6. The backend records the reception

`src/services/nodeEvents.ts` writes `node_radio_events`.

The non-obvious part: those rows come **only** from the activity feed, not from
the audio upload. Activity events carry the real P25 identity; the upload only
folds an automatic patch's calls together (`mergeAutomaticPatch`, from its
`patches` field). So a reception exists in the record whether or not anyone
could hear it — which is exactly right for an encrypted talkgroup.

Nothing records whether a reception's audio reached rdio. It used to: each
upload was matched back to one reception row and flagged it, which never lined
up cleanly (the two sides stamp time from different clocks) and only said which
node's copy got there. The staff Overview's **Ingested** tile now counts every
transmission on a talkgroup rdio is programmed for, encrypted ones excepted;
missing channels are found from rdio's own logs.

**Grouping.** One transmission heard by N nodes arrives as N receptions. Rows
within ±5s on the same `(systemId, target)` share one logical id — the detail-row
id of the first member. Assignment is serialised per key with
`pg_advisory_xact_lock(hashtext(key))` so two simultaneous receptions cannot each
start their own group. The ±5s window is not arbitrary: it is SDR-Trunk's own
`CrossSiteCallDeduplicator.SAME_CALL_WINDOW_MILLISECONDS`.

Each write lands a detail row (30-day retention —
`src/services/nodeEventsPruner.ts`, which drops a whole day's partition at a
time; the table is partitioned by UTC day since migration `135`). The hourly rollups are not written here: an
hourly job (`src/services/nodeHourlyRollup.ts`) derives each completed hour from
the detail rows into `node_radio_hourly`, `_sys`, `_rx`, `_unit` (kept) and
`_heard` (kept 32 days), which is what the staff Data tab reads.

Every `record*` and `mark*` function is fire-safe: a failure is logged and
swallowed. Capture must never affect the relay path.

### 7. Transcription, if there is audio

The central rdio's `transcripts` plugin (from
`AkumasCoffin/rdio-scanner-plugins`) POSTs the audio to
`<backend>/api/whisper/v1/audio/transcriptions`. `src/api/whisper.ts` hands it to
`src/services/whisperRouter.ts`, which picks a healthy, non-draining faster-whisper
server from `WHISPER_BACKENDS` in preference order. Full detail in
[`components/transcription.md`](components/transcription.md).

The transcript is stored by the plugin, in the central rdio's database.

### 8. Where it surfaces

**On the public map — the repeater layer.** That layer is **two** endpoints, and
the split matters: one supplies the geography, the other the liveness.
**Neither carries a reception.**

*Geography* — `GET /api/radio/grn-sites` (`src/api/radio-public.ts:303`) serves
the GRN repeater site list from the `grn_sites` table
(`SELECT id, data FROM grn_sites ORDER BY id`, `:328`), cached in process for
30s and serving stale on a query failure (`:334`). The table is
seeded once at boot from `data/grn/nsw-grn-sites.json` when it is empty
(`seedGrnSitesIfEmpty`, `:225`, called from `index.ts:219`). `map.html:18497`
fetches the list. It is **owner-editable live**:
`PATCH /api/radio/grn-sites/:id` (`:363`) is behind `requireRole(isOwner)` and
constrains the body to the dataset's own 16 keys via `GrnSitePatchSchema`
(`:344`) — `map.html:18625` is that editor, authenticated with the signed-in
person's Supabase JWT rather than a browser session token.

*Liveness* — `GET /api/radio/monitored-sites` (`src/api/radio-public.ts:107`)
lists the P25 GRN sites the fleet is receiving right now. `map.html:18474`
fetches it, inside `_rptLoadMonitored`, and `_rptApplyMonitored` badges each
matching repeater pin as *Monitoring*. The comment block at `map.html:18411` is worth reading before you
touch any of it: the agents re-report every ~60s regardless of traffic, so the
badge is *"a live lock, not a traffic echo"*.

Both are listed in `CACHEABLE_PATHS` (`src/server.ts`), so a browser keeps
each answer for 30 s.

"Right now" is SDR-Trunk's own `site_last_seen_ms` — when the decoder last
actually heard the site — inside a five-minute window. Three predicates are
load-bearing there, and the middle one was found the hard way: the agent
re-reports every site it has ever observed on every poll, so `received_at`
freshness alone badged a stopped channel as live forever. `site_last_seen_ms`
freezes the moment decoding stops, so it carries the liveness.

The response carries **site identity only** — RFSS/site, the GRN's zero-padded
`"004-083"` form, decoded site name, NAC, how many nodes hold it, when it was
last confirmed. Never node identity, never node location. Which receivers exist
and where they are stays role-gated.

**On `/live`.** `js/live.js:140` reads `/api/v1/summaries/latest` every five minutes
(`live.html` is now a thin shell; its logic is in `js/live.js`) — hourly summaries
generated by `src/services/llm.ts` (Gemini, prompt in
`backends/prompts/rdio_hourly.txt`) from the transcripts in the central rdio
database.

**On `/staff`.** `staff.html` holds a WebSocket to `/api/node-ws/staff`
(`src/api/node-ws.ts`, authenticated by a first-message Supabase JWT, `owner` or
`dev` only) for the Live view, and reads `/api/node-data/*` for decode health,
per-site decode, coverage, relationships and history. This is where a reception
is visible as a reception.

Site names in those views come from `siteNames()` (`src/api/node-data.ts`):
first the sdrtrunk channel name a node reports for the site
(`node_site_snapshots.channel_name`, which keeps its last known value when a
node stops naming the site), then the `grn_sites` table by its GRN Site ID
(R3 S116 = `"003-116"`), shortened to the town (`src/services/grnSiteNames.ts`).
So a site no node has a channel for is still named, and fixing a site's GRN
entry in the map editor fixes its name too.

**On `/feeds` — the audio itself, and this is the widest public surface of the
lot.** `feeds.html` is a link page, not a player: it carries no audio element
and calls no AusAware API except `/api/heartbeat` (`feeds.html:215`). It links
out to three services hosted alongside AusAware but **not served by this
backend**:

| Link (`feeds.html`) | What it is |
|---|---|
| `radio.forcequit.xyz` (`:140`) | the **central rdio-scanner's own web UI** — live P25 receptions with per-talkgroup search and playback |
| `nsw-pager.forcequit.xyz` (`:162`) | the NSW Pagermon instance — live POCSAG messages |
| `tas-pager.forcequit.xyz` (`:172`) | the Tasmanian Pagermon instance |

So the audio a radio node uploaded is publicly listenable, with no login, on
the central rdio's own interface. It does not pass through `backends/node` to
get there — the backend reads that same database read-only for transcripts and
summaries, while rdio serves its own UI. `data-sources.html:147` and
`terms.html:174` name the same hosts, and `terms.html:174-176` is the statement
of what they are: streams of *"publicly receivable, non-encrypted radio and
pager transmissions received from over-the-air signals."*

Two things follow that are easy to get wrong. The site badge on the map is
**not** how a reception is heard — it is a liveness lock, and the hearing
happens on an external host this repo does not configure. And nothing in this
repo gates those three links, so do not describe the public surface as
transcript-free or audio-free; it is neither.

**As a personal push, optionally.** `src/services/alerts/transcriptAlerts.ts`
reads new transcripts from the central rdio database and matches them, in
memory, against each subscriber's keywords, presets and talkgroups; a match goes
to that subscriber's own password-protected topic on the self-hosted ntfy
server. Role `alerts:ntfy`. Off unless `TRANSCRIPT_ALERTS_ENABLED=true`. With
`ALERTS_AI_URL` set, a match is only sent once a local LLM (Ollama on the AI
LXC, 10.1.0.62) confirms it from the surrounding receptions. See
[`components/transcription.md`](components/transcription.md#per-user-transcript-alerts).

### 9. What a radio reception does *not* do

**A radio reception does not itself drop an incident pin on the map.** Nothing
in the pipeline geocodes radio traffic into a location — there is no step that
turns a transcript into a coordinate, and no code in `backends/node/src` that
could.

Be careful with the stronger version of that claim, though, because it is false:
**the surface is narrow on the *map*, not narrow in general.** On the map itself
a reception produces only a site badge. Beyond the map it produces an hourly
summary on `/live`, a role-gated staff Live row, a permanent row in the central
rdio database — and, via the `/feeds` links in step 8, **publicly listenable
audio with a transcript search on the central rdio's own web UI, with no login
at all.** AusAware's own API is the narrow part; the rdio instance behind it is
not.

One AusAware route belongs in the same list: `GET /api/rdio/calls/:callId`
(`backends/node/src/api/transcripts.ts:164`) returns a single reception with its
transcript and is advertised in the root endpoint catalogue
(`src/server.ts:595`). It declares no scope, so named API keys cannot read it,
but any first-party page can: a browser session token is minted for any visitor,
so in practice anyone with a browser on the site can call it with a numeric id.
No page in this repo calls it; whether it should stay reachable is under
review.

The radio-adjacent feed that *does* produce pins is pager:

```
POCSAG page → pager node (rtl_fm | multimon-ng, or rtl_sdr | channelize | multimon-ng
              when one SDR carries several frequencies → internal/pagerdecode)
            → POST /api/node-ingest/pager-upload
            → central Pagermon
            → src/sources/pager.ts polls PAGERMON_URL every 60s
            → coordinates + incident id parsed out of the message body
            → LiveStore 'pager' + archive_misc rows
            → GET /api/pager/hits, mirrored at /api/v1/pager/hits  (GeoJSON FeatureCollection)
            → map.html:6180 — a pin
```

**There is no geocoder in that chain, and that is the whole reason it works.**
The dispatch system puts the coordinates *in the message body*, as a trailing
`[lon,lat]` bracket. `parsePagerCoords` (`src/sources/pager.ts:124`) pulls them
out with a regex — two patterns, the bracketed form first and a looser
unbracketed fallback — and returns them swapped to `[lat, lon]`. Nothing is
looked up: no geocoder, no gazetteer, no address matching, no network call.
The fallback pattern's bracket is optional, so it also matches any bare
comma-separated number pair in the body — a unit/lot number next to a street
number (`UNIT 5, 12 SMITH ST`). Every result is therefore range-checked
against the Australian bounding box (`inAuBbox`, shared with the ADS-B source,
`pager.ts:134`) and dropped when it falls outside it, which rejects those
made-up pairs. A pair of small numbers that happens to land inside Australia
would still pass, so the check narrows the risk rather than removing it.

That is also the real difference between the two paths. A pager message arrives
carrying its own coordinates; a voice transmission arrives carrying audio. One
can be mapped by parsing, the other would need something that does not exist
here.

Two consequences worth knowing:

- A page is left off the map when `parsePagerCoords` finds nothing, or finds a
  pair outside Australia, and it is not an FRNSW page: it archives with
  `lat`/`lon` null (nullable in `src/sources/pager.ts`, shown in `/logs`).
- An FRNSW `FRINC` turnout carries no coordinates at all, because it pages a
  fire station rather than describing an incident. It is placed at the station
  that turned out (`TURNOUT: N`, falling back to the paged capcode's station)
  using `assets/frnsw-stations.json`, and flagged `location: "station"` with a
  `station` object, so the map, the API and Discord can say it is the station's
  position, not the incident's. Rows archived before this are resolved to their
  station when `/api/pager/hits` reads them.
- Coordinates are **inherited within an incident**. `src/sources/pager.ts:365`
  runs two passes: parse ids and coords, then group by `incident_id` so every
  message in a group inherits the coords of the EARLIEST message in that group
  that had any (lowest timestamp, then lowest id), so a later page cannot move
  the incident's pin. So a follow-up page with no bracket still lands on the right pin,
  provided something else in its incident carried one.

So the honest one-line answer to "trace a transmission to a pin": a **pager**
transmission becomes a pin; a **voice** transmission becomes a monitored-site
badge, an hourly summary, a staff Live row, and a row in the permanent record.

### Contributing without an agent

`src/api/scanner-ingest.ts` exists for a contributor running their own
rdio-scanner off a desktop scanner, who cannot run the agent or SDR-Trunk. They
point one rdio downstream at `/api/scanner-ingest` and rdio appends
`/api/call-upload` itself. Authentication is a **form field**, not a header,
because rdio's downstream sender cannot set custom headers — which is also why
this cannot reuse `/api/node-ingest/call-upload`.

Their talkgroup and radio ids are the same network, so those are the point. Their
*labels* are not — every display name still resolves from AusAware's own global
config by talkgroup id. A scanner has no control-channel view, so the feed
contributes receptions only and its rows carry a null site. That is a property of
the source, not a gap to fix. Setup: [`scanner-feed-setup.md`](scanner-feed-setup.md).

## Path 3 — the node control plane

Separate from ingest, and bidirectional.

**Enrolment.** The installer writes a single-use code and an empty token. On
first run `internal/enrol` presents the code to `POST /api/node-enrol`
(`src/api/node-enrol.ts`) and gets a node token. That route is authenticated by
the code and nothing else, so its guards are the whole defence: 128 bits of
randomness, single-use, expiring, per-IP rate limited, and failure messages that
say only which of three things went wrong and never anything about a node.

Tokens are random per node (`npsn_` + 40 hex, `services/auth/nodeToken.ts`).
Only their sha256 and a lookup prefix are stored, so a token cannot be
re-derived: rotating one (or enrolling a machine) mints a new token and drops
the agent connected with the old one. `FEEDER_TOKEN_SECRET` is a leftover and
no longer used. A token that is malformed, unknown or held by a node being
deleted is refused; a client address that fails node auth 60 times in 10
minutes is answered 503, without a database lookup, until the window ends.

**The WebSocket.** `internal/wsclient` holds a persistent outbound connection to
`/api/node-ws/agent`: a `hello` on connect, a status heartbeat every 15s,
answers to `cmd` frames, and a ping every 30s because Cloudflare Tunnel kills an
idle WebSocket at around 100s. Reconnects with backoff. The envelope is
`{ "t": type, "id"?: correlation, "data"?: payload }`
(`internal/protocol` on the agent, `src/services/nodes/protocol.ts` on the
backend).

`src/services/nodes/hub.ts` is pure connection plumbing and deliberately imports
neither config nor the database; the Live row shaper is injected into it from
`src/api/node-ws.ts`.

**Config push.** The backend merges global and per-node config
(`src/services/nodes/configMerge.ts`, `globalConfig.ts`, `configSchema.ts`) and
pushes it down. The radio agent's `internal/configapply` turns one payload into:
stable per-agency rdio API keys (`internal/keys`, UUIDv4 per system id,
persisted so they survive restarts), a full rdio config PUT, and a full
SDR-Trunk config import. SDR-Trunk's config is applied **first** — a flaky rdio
must not prevent the channel list from landing.

**Self-update.** Agents fetch `backends/node/assets/node-versions.json` (served
by `/api/node-updates/manifest`, kind-aware: a pager node is served
`pager-agent` as its `agent` component) at start, every 6h, and on
`cmd{action:'update'}`. Download to `.pending`, sha256-verify, swap, restart. An
empty sha256 means "nothing to do" — not an error. The agent sha256 values
committed in that file are empty and are **not** the ones served: the backend
hashes whatever artifact is present in `<webroot>/downloads` when it serves the
manifest, so only an artifact genuinely missing from that directory is skipped.

**A Go agent change does not reach any node until its version is bumped in that
manifest, and bumping it is enough.** `scripts/deploy.sh` skips the Go rebuild
entirely when the built binary already reports the manifest version, so the bump
is what triggers the rebuild — and a running node then fetches, verifies and
self-replaces on its next check. A version bump is a deploy to the live fleet,
gated only by the global auto-update switch for the automatic passes. Details:
[`components/forked-runtimes.md`](components/forked-runtimes.md#how-a-version-bump-reaches-a-running-node).

**Live view.** A staff browser's WebSocket gets shaped node rows
(`src/services/nodeLive.ts`). Those read from `src/services/nodeCallWindow.ts`, a
short rolling memory of what each node reported — because nothing else in the
chain remembers: SDR-Trunk rebuilds its active list from live decoder state per
request, the agent rebuilds its slice from that, and the hub stores only the last
frame. Without the window, a reception was on screen if and only if it happened
to be mid-transmission at the instant of a poll.

## Path 4 — ADS-B, which is two different things

1. **Public aggregators.** `src/sources/adsb.ts` polls the aggregators named
   in `ADSB_UPSTREAMS` (default `adsb_fi,adsb_lol`; airplanes.live went
   feeder-only in Aug 2026 and adsb.one refuses us, so both are opt-in). The
   rotation hosts share the 28 circles at ~1.1 s per request, re-arming 2 s
   after each sweep. Circles are weighted by their own traffic, never by
   state: one with aircraft (or holding one we are carrying) is fetched every
   sweep, an empty one every 3rd sweep and at least once a minute. adsb.lol
   has a 500-a-day quota per IP, so it is paced (`ADSB_LOL_DAILY_LIMIT`, one
   request every ~192 s) beside the rotation, as is FlyItalyADSB when
   `FLYITALY_ADSB_KEY` is set (one every 12 s at most; CC BY-SA 4.0, credited
   on data-sources.html and the map). Paced hosts ask for the busiest circle
   they visited longest ago, anywhere in Australia.
   Serves `/api/adsb/aircraft` and prebuilt `/api/adsb/trails`. Kill switch:
   `ADSB_DISABLED`.
   **Poll nodes** (`kind: 'poll'`, `feeder-nodes/poll-node`) add more IPs:
   each connected one is another rotation upstream that the server sends
   `poll { url }` frames over the node WebSocket, one circle at a time. The
   node makes the one GET and returns the raw body; the server parses and
   plausibility-checks it. See `docs/components/poll-node.md`. Kill switch:
   `POLL_NODES_DISABLED`.
2. **AusAware's own aircraft nodes.** The aircraft agent supervises
   `dump1090-fa`, reads its `aircraft.json`/`stats.json`
   (`internal/decoderjson`) and POSTs snapshots to
   `/api/node-ingest/adsb-upload`. The backend keeps per-node statistics,
   coverage folds, range, tracks and daily counters
   (`src/services/nodes/adsb*.ts`).

The agent adapts gain itself (`internal/autogain`) and measures crystal error
(`internal/sdrppm`), so from `dump1090`'s point of view gain is always fixed.
Notably the agent reads JSON files rather than the SBS socket, so the decoder
needs no network stack at all — there is a test asserting no `--net` flag creeps
back in (`internal/decoder/decoder_test.go`).

Antenna position is mandatory for this node kind: without exact lat/lon
`dump1090` reports no range statistics and cannot decode surface positions.

## Path 5 — The Wire

News and media posts, written in `wire-compose.html` and read at `wire.html`.

- `src/api/wire.ts` + `src/api/wireComments.ts` — CRUD, comments, slugs, view
  counting (per-day de-dupe on `hash(ip + ua + VIEW_HASH_SALT)`).
- Photos go **browser → Cloudflare Images** via a one-time direct-upload URL the
  backend mints; the bytes never touch the origin. Only named variants are
  served, which strips EXIF and GPS on delivery (`src/services/wire.ts`).
- Video goes browser → Cloudflare R2 by presigned PUT, ≤50 MB MP4.
  `src/services/videoProcessor.ts` then runs an ffmpeg pass: watermark burn-in,
  bitrate normalisation, EXIF strip, poster frame. The binary comes from
  `ffmpeg-static`; `scripts/deploy.sh` checks it is usable on every deploy
  because without it videos are served exactly as uploaded, silently.
- Deleted posts have a 5-day recovery window, then
  `src/services/wirePurge.ts` removes them.
- `workers/wire-embed/worker.js` is a Cloudflare Worker on
  `ausaware.forcequit.xyz/wire*`. Real browsers pass through untouched; a social
  crawler asking for a specific post gets the same origin HTML with its `<head>`
  rewritten from `/api/wire/og/...`, so shared links unfurl. It fails open.
- `WIRE_PUBLIC` defaults to `false`, which restricts the read endpoints to the
  owner.

## Data stores

| Store | Owner | Access |
|---|---|---|
| Backend PostgreSQL | AusAware | read/write. 143 numbered migrations in `src/db/migrations`, applied by `src/db/migrate.ts` at boot and by `npm run migrate` on deploy |
| rdio-scanner PostgreSQL | central rdio-scanner | **read-only** via `RDIO_DATABASE_URL` (`src/services/rdio.ts`) |
| Bot PostgreSQL | Discord bot | read via `BOT_DATA_DATABASE_URL` for the dashboard; the bot writes it |
| Supabase | — | **authentication and identity only** |
| `STATE_DIR/*.json` | backend | LiveStore snapshots, atomic writes |
| Cloudflare Images / R2 | — | The Wire's media |

Archive tables are partitioned by month. `src/services/cleanup.ts` creates this
and next month's partitions hourly and drops expired ones — the boot sequence
also runs it once, because the first flush after a month rollover otherwise
fails with "no partition found for row".

Three separate connection pools exist and are closed separately at shutdown:
the main pool, the rdio pool, and the bot-data pool.

### Waze is gone, and the data with it

Waze was retired as a data source and then removed outright: the ingest, the
`/api/waze/*` routes, the map layers and filters, the logs-page labels, the
config keys and the bot's handling of its alert types. Migration
`071_drop_police_heatmap.sql` dropped the two derived heatmap tables and
`074_drop_archive_waze.sql` dropped `archive_waze` and `archive_waze_latest`.

What still mentions it, on purpose:

- the migrations under `src/db/migrations/`, which are a record of what
  happened and must not be edited;
- `CHANGELOG.md`;
- a few tests and comments that use `waze_*` as the example of a **retired
  alert type still stored on a live preset**. Presets saved while Waze existed
  keep those keys in the bot's database; the dashboard API drops them when it
  hands a preset to the page (`rowToPreset` in `src/api/dashboard.ts`) and the
  filter validator drops a filter saved under one.

## Authentication, in layers

1. `optionalSupabaseJwt` runs first (`src/services/auth/supabaseJwt.ts`), so a
   logged-in user is identified before any gate.
2. `requireApiKey` (`src/services/auth/apiKey.ts`) is the credential gate.
   It short-circuits for OPTIONS preflights, a list of public endpoints,
   anything outside `/api`, and any request already authenticated as a
   Supabase user; otherwise it accepts one of three classes — a browser
   session token (`bt1.…`, valid only with a first-party `Origin` and only
   for the browser it was minted for), a named API key (`ak_…`, from the
   `api_keys` table, refused whenever a browser `Origin` is present, and
   GET-only on what its scopes cover — `src/services/auth/apiKeyScopes.ts`;
   a user requests one from their profile, staff approve it and choose its
   scopes, and the user then generates it so only they ever see the
   plaintext — `src/api/apiKeys.ts`), or the
   static `NSWPSN_API_KEY` for the Discord bot and rdio's transcripts
   plugin. Browsers are never given the static key. On `/api/v1/` paths the
   gate's refusals use the versioned API's error shape; on `/api/` they keep
   their old bodies.
3. Role checks (`src/services/auth/roles.ts`) gate the staff surfaces. Roles
   live in the backend PostgreSQL, not in Supabase.
4. Node agents use `X-Node-Token` + `X-Node-Install`
   (`src/services/auth/nodeToken.ts`); the `/api/node-ingest/` and
   `/api/node-enrol` prefixes are exempt from the key gate for that reason.
5. The Discord dashboard uses Discord OAuth with its own session cookie
   (`src/services/dashboardSession.ts`, `discordOauth.ts`).
6. The whisper watcher uses `WHISPER_ADMIN_TOKEN` — a headless script cannot
   hold a user session.

The request log tags every line with the caller it identified — `browser`,
`discord-bot`, `node`, `rdio`, `whisper`, `whisper-node`, `other` — so a busy
tail separates into streams. Path wins over header for `rdio` and `whisper`,
because nothing else posts to those routes and the callers that do cannot carry
anything else (`src/server.ts`).

## Operations

- One pm2 process, `api-node`, fronted by Cloudflare Tunnel on
  `api.forcequit.xyz`. The site is served by Apache straight out of the repo
  root at `ausaware.forcequit.xyz`.
- Deploy is `backends/node/scripts/deploy.sh`, run **by the owner**: discard
  lockfile drift, `git pull --ff-only`, re-exec if the script itself changed,
  `npm install`, reinstall the matching Chromium, build, cross-compile the three
  Go agents into `downloads/` with sha256 sidecars when their manifest version
  changed, `npm run migrate`, then
  `pm2 restart api-node --kill-timeout 30000`.
- The 30-second kill timeout is deliberate and lives in the deploy script, not
  in an ecosystem file: a transcription legitimately runs for seconds, and a
  SIGKILL through one loses that reception's transcript for good.
- `backends/ecosystem.config.js` is **stale and unused**. Nothing on the box
  runs from it. Never cite it for a port, an environment variable, or a timeout.
- `/api/status` answers in Uptime Kuma's shape; recipes are in
  [`uptime-kuma-monitors.md`](uptime-kuma-monitors.md). It returns 200 unless
  the database or the archive writer is broken.

## Component docs

| Component | Doc | Entry point |
|---|---|---|
| Backend | [`components/backend.md`](components/backend.md) | `backends/node/src/index.ts` |
| Public data API (`/api/v1/`) | [`api.md`](api.md) | `backends/node/src/api/v1/` |
| Public site | [`components/public-site.md`](components/public-site.md) | repo-root `*.html` |
| Discord bot | [`components/discord-bot.md`](components/discord-bot.md) | `discord-bot/bot.py` |
| Radio node | [`components/radio-node.md`](components/radio-node.md) | `feeder-nodes/radio-node/cmd/nodeagent/main.go` |
| Pager node | [`components/pager-node.md`](components/pager-node.md) | `feeder-nodes/pager-node/cmd/nodeagent/main.go` |
| Aircraft node | [`components/aircraft-node.md`](components/aircraft-node.md) | `feeder-nodes/aircraft-node/cmd/nodeagent/main.go` |
| Forked runtimes | [`components/forked-runtimes.md`](components/forked-runtimes.md) | — |
| Transcription | [`components/transcription.md`](components/transcription.md) | `backends/node/src/services/whisperRouter.ts` |
| Wire link previews | [`../workers/wire-embed/README.md`](../workers/wire-embed/README.md) | `workers/wire-embed/worker.js` |
| Turnout (separate repo) | [`components/turnout.md`](components/turnout.md) | — |
