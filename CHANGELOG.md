# Changelog

All notable changes to AusAware (formerly NSW PSN) are recorded here. Newest
first. Each entry groups what changed under the conventional headings
(`Added`, `Changed`, `Fixed`, `Removed`, `Security`). Dates are ISO-8601 in
the deployment's local calendar.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

> **Each entry describes the state at the time of that release, and is left
> that way on purpose.** Some of what you read below has since been removed —
> the Python/Flask backend and the Waze ingest both appear here as live, and
> neither exists now. That is what a changelog is for; it is not corrected in
> hindsight. For how the system works **today**, read
> [`docs/architecture.md`](docs/architecture.md) and
> [`docs/project-flow.md`](docs/project-flow.md), which are kept current
> against the code. Where the two disagree, those docs are the live answer
> and this file is the history.

---

## [Unreleased] — Fleet accounts

### Removed (fire tower cameras)
- **map:** The Central Watch fire tower cameras are off the map and the data
  sources page. Their terms don't allow automated collection or republishing
  without a licence.
- **centralwatch:** the server no longer contacts Central Watch unless
  `CENTRALWATCH_ENABLED=true`, which replaces `CENTRALWATCH_DISABLED`. While
  off, its camera and site lists are empty.

### Changed (radio nodes)
- **nodes:** rdio on radio nodes moves from `6.14.1-beta.7` to `6.14.6-beta.7`,
  with auto patch detection on: the same radio on two talkgroups at once is sent
  as one patched call. Calls with a radio ID reach central about 2.5 seconds
  later for it. Radio agent `0.2.50` writes the setting.

### Fixed (radio nodes)
- **nodes:** after a Linux agent updated itself, the rdio it had been running
  stayed up and held its port, so the new one failed with "address already in
  use". Agent `0.2.51` stops a leftover rdio when it starts.
- **node-ingest:** a patch of two talkgroups is now merged into one call. rdio
  leaves the call's own talkgroup out of the list, so it looked like one.

### Changed (map cameras)
- **map:** New look for the camera viewer, matching the alerts and fleet pages.
  Pictures are no longer cropped and are sized so the whole grid fits the
  screen. Enlarging a camera keeps the rest of its grid in a strip, with a way
  back. Airport cameras use the same view.
- **map:** The "cameras selected" and "Add to grid" buttons are restyled to match.

### Fixed (map cameras)
- **map:** Taking a camera out of the grid now clears the outline on its pin,
  adding one from the viewer outlines it, and a refresh no longer drops it.
- **map:** An open camera starts updating again after the idle pause.

### Changed (map tooltips)
- **map:** New tooltips on every layer, without the green glow: a header in the
  warning's or layer's colour, a grid of short facts, and tinted cards for
  warnings and advice. Phones show the same in the bottom card.
- **map:** Tooltips open below or beside a pin when there is no room above, so
  tall ones no longer run off the map or under the toolbar. Long text is cut
  short; on pins with no details panel, a click shows all of it.
- **map:** Roadwork, hazards, events and floods are headed by the road and name
  the state and publisher they came from, instead of all reading LIVE TRAFFIC.
- **map:** Ship subtype filters start again with everything on, as their ids
  now mean the right kinds of ship.

### Fixed (map tooltips)
- **map:** Cargo ships, tankers and others no longer show as tugs (about 1 in 6
  did). The subtype table had the wrong ids.
- **map:** Raw `<br>` tags, "null" and "N/A" no longer show in road tooltips, and
  Live Traffic NSW's start, end and update times now do.
- **map:** Beaches say when they are patrolled today but not right now, and a
  closed beach says so first. Planned outages say Starts and Finishes.
- **dorsal:** A shark length over 8 m (19 m for whale and basking sharks) is
  dropped: a report of 30 sharks had been read as one 30 m shark.

### Fixed (map shapes)
- **map:** Clicking a shape no longer draws a box around it. Clicking a fire
  area now keeps its details open instead of closing them straight away, and
  its tooltip follows the cursor. Airspace boundaries answer within 3px of the
  line, down from 8px.

### Changed (fire overlays)
- **map:** Fire bans and Safer places are now toggles in the Fires filter
  panel instead of layers of their own. Fire bans shows danger ratings too, as
  Fire bans and danger. Both start off and show only while Fires is on.
  `?layer=firebans` and `?layer=saferplaces` still work and turn Fires on;
  `?layer=firedanger` is new and does the same as `firebans`.
- **map:** The fire area tooltip shows each day's danger rating as a card
  tinted in the rating's colour, and its header follows today's rating.

### Added (fire overlays)
- **map:** NSW and ACT fire bans (a heavy border, dashed when it
  starts tomorrow) and fire danger ratings (the fill), on the RFS's 21 fire areas, from the same
  feed the live page reads. Not drawn when the last RFS read is over 3 hours old.
- **map:** the NSW RFS's Neighbourhood Safer Places (`rfs_safer_places`,
  `/api/rfs/safer-places`), beside Tasmania's.

### Added (Christmas Eve)
- **site:** a corner popup on the public pages linking to Lights Down Under and its
  Santa tracker. Shows on 24 December 2026 only, until midnight on the visitor's
  own clock.

### Added (Tasmania)
- **fires:** TasALERT's incidents and public warnings (`tas_incident`,
  `tas_warning`), on the map, logs, live page, `/api/v1/fires` and Discord
  (`tasalert`, `tasalert_warning`). One fire can have several warnings: its pin
  wears the highest level, each warning's area is drawn in its own level's
  colour, and the tooltip and details panel list them. Burnt areas are drawn,
  simplified.
- **roads:** TasALERT's road closures (`roads_tas`), on the incidents feed with
  the other states'. Tasmania's roadworks and crashes are not in that feed.
- **map:** two layers, off by default: fire bans and permit areas, and nearby
  safer places. Tasmania only so far.

### Changed (weather warnings)
- **bom:** warnings for every state and territory, from the Bureau's 15 separate
  land and marine feeds instead of the combined NSW one. The state and
  land/marine come from the feed, not from words in the title. Filter by state
  and warning type on the live page, in the logs and in Discord presets.
- **api:** `/api/v1/bom/warnings` adds `state` and `states` to each warning, and
  `feeds` with when each was last read.

### Fixed (beach warnings)
- **map:** the beach popup shows each BOM warning's name, area and issue time
  instead of raw data. Only the newest issue of each bulletin is listed, and
  cancelled, sheep grazier and frost warnings are left out.

### Fixed (nodes)
- **nodes:** a node failing to log in no longer locks out working nodes at the
  same address. A token already accepted since the backend started is still
  checked while the address is over the failed-login limit.
- **pager-agent 0.1.30:** a batch of pages is kept and retried on a 404, as a
  single page already was, instead of deleted.
- **pager:** pages queued through an outage of more than a day keep their own
  time (the agent now sends its clock with each upload) instead of arriving as
  new. Pages over 24 hours old never make or join a fleet job.

### Fixed (fire status colours)
- **fires:** "Not Under Control" is red; it matched "under control" and would
  have been green. "Patrol" is green.

### Fixed (fire warnings)
- **fires:** SA CFS warning levels are read from the message's `category`. The
  call to action beside it ("Prepare to Leave", "Take Shelter Now") was being
  read as the level, so no CFS warning had a real one and an Emergency Warning
  drew as an ordinary pin. The action is now its own field, `action`, which the
  Discord card shows.
- **bot:** a fire whose warning level rises posts again even when its status has
  not changed (NSW RFS, VIC, SA and NT incidents). A level that falls does not.

### Changed (Essential Energy)
- **power:** Essential Energy's outages are read by loading its public outage
  page in a plain headed Chromium, once every 5 minutes, and taking the JSON
  the page uses (`services/essentialBrowser.ts`). Cloudflare refuses plain
  requests from the web host and challenges headless browsers. No stealth
  plugin and no proxies. When Cloudflare challenges, the next load waits at
  least 15, 30, 60, then 120 minutes. With `DISPLAY` unset the backend starts its own
  Xvfb, so the host needs the `xvfb` package. State shows as
  `checks.essential_browser` in `/api/status` and on the staff dev status.
  Kill switch `ESSENTIAL_BROWSER_DISABLED`.
- **power:** `/api/essential/outages/raw` answers the last page load instead
  of reading Essential on the request.

### Removed (Essential Energy)
- **power:** the Essential Energy proxy pool (`proxyPool.ts`,
  `ESSENTIAL_PROXY_FILE`, `checks.essential_proxies` and its staff card) and
  the `socks` dependency. None of the proxies got through.

### Added
- **staff:** Moderation › Notify users can send to fleet members: owners,
  coordinators and/or drivers, of every approved fleet or one. The form also
  shows a live preview of the notification as it will look in the bell.
  Migration 154.
- **alerts:** fleet pager presets: jobs from pager messages, filtered by
  capcode and incident type, in their own list next to the radio presets with
  their own drivers. Every page of an incident joins one job, and a stop
  message is pushed to its drivers as an update. Migration 153.
- **alerts:** fleet coordinators can assign a job to several drivers, either
  "All go" (everyone who accepts is on it) or "First to accept", add drivers
  to a job under way, add job notes (pushed to the drivers and shown on their
  job card) and set a job location by address search or pin drop (nearest
  address from OpenStreetMap Nominatim; Map button in the push). Open jobs show
  a live countdown. The fleet page now has Jobs, Team and Settings (owner)
  tabs. Migration 152.
- **site:** public `/fleet-accounts` page explaining fleet accounts (tow
  companies, news crews, others) with a sample dashboard; linked from the
  signup fleet option and the Fleet account page, and in the sitemap.
- **staff:** Moderation › Fleets (was Fleet signups) now manages any fleet:
  settings, job routing, member roles and removal, presets and recent jobs
  with cancel. Rejected fleets can be shown.
- **alerts:** fleet accounts for tow companies on the new `/fleet-account`
  page. Owners apply and invite coordinators and drivers (staff approve both),
  set up fleet presets per area with their own drivers, and matches become jobs:
  sent to an on-duty coordinator to assign, or to every on-duty driver on the
  preset, first to accept wins. Accept / Decline work straight from the ntfy
  notification. Jobs time out (5 minutes by default) and are kept with their
  history. Migration 145.
- **alerts:** fleets are registered from the signup page ("Register a Fleet",
  `/signup?as=fleet`), which makes the owner's personal account and files the
  fleet with company name, vehicles, drivers and service area. Staff approve
  fleets and joiners under Moderation › Fleet signups. Migration 146.
- **alerts:** fleets have a Job routing switch (owner or coordinators):
  "Self assign" sends every job straight to on-duty drivers, "Coordinator
  assigns" keeps the coordinator step. The card also shows who is on duty.
  Migration 147.

### Changed (node roles)
- **roles:** one **RF Node** role (`feeder:rf`) replaces `feeder:radio`,
  `feeder:pager` and `feeder:adsb`, so an approved operator can add a radio
  (PSN), pager or ADS-B node without another approval. Poll nodes get their
  own role, **Poller** (`feeder:poller`). Migration 155 moves every holder
  across (former `feeder:adsb` holders get both), and the backend still reads
  the old names until it has run.
- **signup:** the three receiver options sit under one "RF Node operator"
  group, with a separate Poller option that skips the equipment questions.
  Staff approval pre-ticks the matching role.

### Fixed (node roles)
- **signup:** an ADS-B-only applicant skipped the equipment and experience
  checks.
- **staff:** approving an ADS-B request pre-ticked no role.
- **account menu:** ADS-B-only operators had no "Feeder" link.

### Changed (aircraft polling)
- **aircraft:** airplanes.live and adsb.one are no longer polled by default
  (both refuse non-feeders since Aug 2026); `ADSB_UPSTREAMS` turns them back on.
- **aircraft:** adsb.lol is paced to its 500-a-day quota instead of using it
  up by early afternoon (`ADSB_LOL_DAILY_LIMIT`), and a 429 now rests it until
  its daily window resets (`x-ratelimit-reset`).
- **aircraft:** circles are weighted by their own traffic, not by state: busy
  circles every sweep, empty ones every third sweep and at least once a minute.
  The fixed 8 s wait between sweeps is now 2 s. FlyItalyADSB now asks for the
  busiest circles nationwide instead of the four NSW quadrants.
- **aircraft:** upstream pause lines in the log now name the source and the
  error.

### Added (poll nodes)
- **nodes:** a new node kind, the poll node ("Poller (no radio)" on the feeder
  page), for Windows x64 and Linux x64/arm64. It runs on a volunteer's home
  connection and fetches aircraft from adsb.fi when the server asks, one
  circle at a time, so each node adds its own per-IP allowance. The server
  schedules every request, parses the raw answer itself, drops impossible
  positions and pauses a node that keeps sending them. The agent only talks to
  adsb.fi and adsb.lol, at most once a second each. The public snapshot shows
  all poll nodes as one `poll_nodes` entry. Kill switch: `POLL_NODES_DISABLED`.
  Agent `poll-agent` 0.1.0.

### Fixed (review of Dec 16 changes)
- **nodes:** a poll node installs as its own service (`nswpsn-poll-node`), user
  and folders on Linux and Windows. It used the radio/pager/ADS-B agents'
  `nswpsn-node`, so installing one on a machine that already ran a node
  replaced that node and reused its install id, and enrolment was refused.
- **nodes:** the poll agent refuses answers over 480 KB. Its reply has to fit
  the backend's 1 MB limit on one agent message, and a bigger one closed the
  node's whole connection instead of failing that request.
- **nodes:** every agent bumped (radio 0.2.48, pager 0.1.28, adsb 0.1.20, poll
  0.1.1) so the builds carrying the update-signing key reach running nodes:
  agents only update to a newer version.
- **backend:** `ESSENTIAL_PROXY_FILE` is read through `config.ts` like every
  other setting.

### Fixed (pre-merge review, Dec 18)
- **alerts:** someone whose keyword matched an incident already confirmed for
  that keyword waited until the incident closed and was never alerted. They
  are now sent the alert straight away.
- **alerts:** a failed AI check counted towards the 12 re-checks, so a model
  outage of about 12 minutes left its incidents unsent for good. A failure now
  retries once a minute as the same kind of check; only an unreadable answer
  (not an unreachable model) counts.
- **alerts:** a failed check reset the "already checked" mark, so the next
  fleet update could repeat information already sent. It is now kept.
- **alerts:** a matched radio ID pulled in its receptions on every talkgroup
  for up to 75 minutes as context, carrying the unit's other jobs into checks
  and updates. Other talkgroups now count only within 5 minutes of a match.
- **alerts:** a long incident lost its triggering receptions from the stored
  record, pushes and jobs once the shared buffer dropped them. Each incident
  keeps its own copy.
- **fleet pager jobs:** after a restart, an empty or disk-restored pager feed
  made the next fetch turn old pages into jobs and driver offers. The baseline
  waits for a non-empty feed, and pages stamped over 15 minutes before it are
  ignored.
- **poll nodes:** an aircraft only one poll node reported was taken as given,
  so a tampered node could put made-up aircraft on the public map without
  being quarantined. It is now held until another source has it (unless the
  server's own upstreams have been silent for 3 minutes).

### Changed (frontend scripts)
- **site:** the 17 first-party scripts moved from the repo root into `js/`
  (`config.js` stays at the root). Every script tag now carries `?v=N`, so a
  bump reaches browsers past Cloudflare's 2-hour JS cache.

### Changed (search engines)
- **site:** `sitemap.xml` is generated by `scripts/build-sitemap.mjs` with
  lastmod from git; it now lists `/feeds`, `/wire` and `/join`. Bare `/agency`
  lists every agency instead of "Agency not found", and agency pages set their
  own canonical (no static `/agency` one). Account, staff and dashboard pages
  carry `noindex` (as does `/feeder`, which is for accounts with a `feeder:*`
  role and has no link-preview tags), and `robots.txt` no longer disallows pages (it hid their
  `noindex` from crawlers). `/fleet-accounts` has canonical and OG tags.

### Changed (fleet jobs channel)
- **alerts:** fleet jobs no longer arrive on the member's personal alerts
  topic. Each fleet membership gets its own jobs topic on the same ntfy login
  (the app keeps one login per server), shown on the fleet page, so members
  keep their personal alerts separate. Migration 148. Existing members get
  theirs the next time they open the fleet page.
- **fleet-account:** dashboard redesign: overview strip with live counts,
  jobs beside your status and job routing on desktop, status-coloured job
  cards, avatars with duty dots.

### Changed (missed-job notices)
- **alerts:** "missed job" pushes are now opt-in: owners and coordinators
  switch on "Missed job alerts" on the fleet page (off by default), and they
  are never sent while you're At job or Busy. Missed jobs still show on the
  board. Migration 151.

### Changed (fleet members)
- **alerts:** coordinators and drivers a fleet owner invites join straight
  away; only the fleet itself needs staff approval. Migration 150 lets in
  anyone still waiting.

### Changed (driver status)
- **alerts:** fleet drivers have four statuses: Off duty, Available, At job
  and Busy. Only Available drivers are offered jobs; accepting sets At job
  and finishing sets Available again; Busy is set by hand. Migration 149
  (old automatic "busy" rows become At job). Accepting also withdraws the
  driver's other open offers, and the driver's page shows the current job on
  top, then offers, then recent jobs.

### Changed (cooldown)
- **alerts:** the keyword cooldown is now 15 minutes by default (was 2) and
  staff can change it on the Alerts tab. Mentions of a keyword during its
  cooldown are dropped instead of arriving as a new alert when it ends, so an
  ongoing job stops re-alerting every few minutes.

### Changed (fleets)
- **alerts:** a new fleet's owner is no longer made a coordinator
  automatically; the owner sets coordinator / driver for themselves and for
  members.

### Changed
- **alerts:** "Sustained activity" mode is replaced by "Spike + keyword": a
  match only alerts while its talkgroup is busier than its usual rate (3× and at
  least 4 receptions in 5 minutes by default, tunable on the staff page).
  Existing sustained users are moved to it.
- **alerts:** active fleet members can set up their ntfy login without the
  `alerts:ntfy` role; personal keywords still need it.

### Fixed
- **power:** Essential Energy retired the KML files we polled (404 since about
  12 Dec 2026). The poller now reads the JSON feeds behind their outage map, names each outage after the nearest locality
  on their list, and outlines it around the affected premises. Cloudflare
  403s the web host, so with `ESSENTIAL_PROXY_FILE` set the feed is fetched
  through a rotating proxy pool that rechecks itself; its health shows on the
  staff page and in `/api/status` as `checks.essential_proxies`.
- **status:** `/api/status` reports a source as `degraded` or `down` when its
  polls keep failing or its data is old. Every source used to read `ok`,
  including one serving a snapshot restored from disk while every poll failed.
- **centralwatch:** the camera list is read with a plain request, so it no
  longer freezes while the browser cannot get through Vercel's checkpoint. A
  failed checkpoint now logs the page the browser landed on.
- **alerts:** the "Sign in" link on `/alerts` now returns to the page after
  login.
- **alerts:** "Fleet account" now shows in the avatar menu for fleet owners,
  coordinators and drivers (the menu reads `/api/check-editor`, which lacked
  `in_fleet`).
- **alerts:** "New password" always shows the new password once ntfy has
  changed it. Before, a failure in the follow-up topic grant returned an error
  after the old password was already gone, leaving the user locked out.

## [Unreleased] — Per-user transcript alerts

### Added
- **alerts:** personal transcript keyword alerts over the self-hosted ntfy
  server, for the new `alerts:ntfy` role. Each subscriber gets their own ntfy
  login and private topic, picks presets, adds keywords and limits alerts to
  their talkgroups on the new `/alerts` page (avatar dropdown). Matching
  expands staff-curated abbreviations both ways (AFA ↔ automatic fire alarm),
  allows small gaps and one typo in long words, ignores negated hits and
  false alarms, and drops Whisper filler. Staff curate abbreviations, presets
  and negation settings on the staff page's Alerts tab. Migration 144.

### Removed
- **backend:** the single-topic rdio burst notifier (`rdioIncidentAlerts.ts`,
  `npm run ntfy-test`, `NTFY_TOPIC`, `RDIO_INCIDENT_ALERTS_ENABLED`,
  `RDIO_ALERT_*`, `RDIO_BURST_*`). `NTFY_TOKEN` now has to be an ntfy admin
  user's token.

## [Unreleased] — Pager review fixes

### Fixed
- **map:** `map-editor-module.js` changed without its `?v=` bump; now `?v=46`
  so cached phones pick up the FRNSW station header in the pager editor.
- **backend:** `/api/pager/filter-options` widens its window to five-minute
  boundaries before caching, so a rolling "last N hours" window hits the cache
  instead of rescanning the archive every minute; the capcode list is cached
  on its own.
- **backend:** `/api/pager/hits` no longer fetches FRNSW stop notices that can
  never be placed (they used up LIMIT slots), and drops a dead branch that read
  a `location` the archive never stores.
- **backend:** pager filter lists (/logs, dashboard, capcode picker) only offer
  known agencies (NSWRFS, FRNSW, NSWAS, SES, POLICE, VRA); a stray Pagermon
  tag such as "Faulconbridge Brigade" is left out.

### Changed
- **map:** VRA is green (`#22c55e`) everywhere: incident pins, the editor, and
  the pager drawer badge, matching the pager filter and capcode picker.

---

## [Unreleased] — FRNSW pages on the map, at their station

### Added
- **backend:** `assets/frnsw-stations.json`: all 335 FRNSW stations (number,
  zone, roster, capcode, Pagermon address, GPS, address) from the public FRNSW
  station index, read by `services/frnswStations.ts`.
- **backend:** FRNSW `FRINC` pages, which carry no coordinates, are placed at
  the station that turned out (`TURNOUT: N`, else the paged capcode's station).
  Pager messages and `/api/pager/hits` / `/api/v1/pager/hits` features gain
  `location` (`incident` | `station`) and `station` (`number`, `name`, `zone`,
  `via`). Coordless FRNSW rows archived earlier are resolved at read time.
- **map:** FRNSW station pages draw as a red station icon, one pin per
  station, never merged onto an incident pin; the tooltip and details panel
  say the pin is the station, not the incident location.
- **discord-bot:** FRNSW pages are posted; the card names the station and
  says the location is the station's (`test_pager_station_card.py`).
- **map:** pager filter panel has agency pills (FRNSW, RFS, SES, VRA, and
  Other when present) with page counts; hidden agencies are dropped before
  pins are built and the choice is kept in localStorage.

### Changed
- **backend:** pager parser reads the CAD call classes `STRUCTURE FIRE`,
  `VEHICLE FIRE`, `VESSEL FIRE`, `ASSIST AMBOS`, `AGENCY ASSIST`,
  `STORM DAMAGE` and `MVA`, which were folded into the address (about 3,000 of
  22,297 pages in a Sep-Dec 2026 sample); parses SES rescue callouts
  (`GLR`/`VR`/`RCR` ... `at <address>.`) for type and address; reads the
  location of `Stop Message // <location>` notices.
- **map:** pager drawer and tooltips restyled for every agency: a header card
  (agency badge, incident type, call class, page and unit counts), fact rows
  (incident numbers, tidied location, council, station, latest page) and a
  message timeline with the raw text collapsed. FRNSW pages now show their
  incident type and incident number as fields instead of the raw `FRINC`
  text.
- **backend:** `/api/pager/hits` and `/api/v1/pager/hits` features also carry
  `address_text` (the raw parsed address).

## [Unreleased] — Pager capcode picker, incident type and agency filters

### Added
- **discord-bot:** pager subscriptions can filter by incident type and agency
  as well as capcode. Within a filter any listed value matches; across
  filters every one set must match. Stored in the preset's `filters.pager`,
  so no schema change. `/pager` gains `types` and `agencies` options (`none`
  clears one); matching lives in `discord-bot/pager_filters.py`. Capcodes
  compare without leading zeros.
- **dashboard:** the Pager source row's capcode text box is replaced by a
  picker over Pagermon's full capcode list (`GET /api/dashboard/pager-capcodes`):
  search by capcode or name, agency tabs, select all shown, click-and-drag
  and shift-click selection, a selected-only view, and a box for capcodes not
  in the list. Agency and incident-type chips sit below it, fed by
  `GET /api/dashboard/pager-filter-options` (types from the last 14 days of
  archived pages, agencies from the archive and `pager_capcode_aliases`).
- **backend:** the full Pagermon capcode sync (`syncAliasesFromPagermon`,
  previously never called) now runs about once a day: an hourly check runs
  it when the last sync recorded in `app_settings` (`pager_capcode_sync`) is
  a day old, or an hour old after a failure, so restarts don't refetch. Staff
  with node rights can force it from the staff page (Data › Capcodes ›
  Refresh from Pagermon; `POST /api/node-data/pager-capcodes/refresh`, status
  at `GET /api/node-data/pager-capcodes/sync`). This means
  `pager_capcode_aliases` holds every capcode Pagermon knows, not just the
  ones that have paged. Pagermon's `/api/capcodes` needs a key from its
  `auth.keys`; with `PAGERMON_API_KEY` unset the sync uses
  `PAGERMON_INGEST_API_KEY`, but only when `PAGERMON_INGEST_URL` is the same
  Pagermon host. Pagermon's "Volunteer Rescue Association" agency now
  normalises to `VRA`.
- **site:** the `/logs` filter bar gains pager filters when the source is the
  pager: a Capcode picker (the same one as the dashboard, now shared as
  `pager-capcode-picker.js`), an Agency list and an Incident Type list with
  search. Any picked value in a filter matches; filters that are set must all
  match. Picks go into Share links (`capcode`, `agency`, `type`); an older
  link with one capcode as `subcategory` still opens. Choices come from the
  new public `GET /api/pager/filter-options` for the window shown.
- **site:** agencies are colour coded in the capcode picker and the agency
  lists: FRNSW red, RFS orange, VRA green, SES yellow.
- **backend:** `/history` (and `/api/data/history`) take `type=` for pager
  incident types. On a pager-only search, `subcategory` (capcode) matches
  without leading zeros, and an agency in `category` also matches older
  spellings (`Volunteer Rescue Association` for `VRA`).

### Changed
- **discord-bot:** pager posts use the backend's parsed incident `type` and
  `call_class` from `/api/pager/hits`, falling back to the bot's own regex
  only when the backend has none, so the type shown and filtered on matches
  the map and logs.
- **backend:** `validateFilters` accepts and normalises `filters.pager`;
  agency normalisation moved to `src/lib/pagerAgency.ts` so the validator
  and the pager source share it.

## [2026-12-06] — Pager-node cold-crystal PPM fix

### Changed
- **pager-node:** `PPMMeasureDur` ceiling 1 min → 3 min
  (`feeder-nodes/pager-node/internal/pagersdr/pagersdr.go`). Stock R820T2
  dongles without a TCXO can drift 10–30 ppm during the first couple of
  minutes after power-on; one-minute was tripping before cold-start readings
  had settled to the 2-ppm stable window. Ceiling, not duration — healthy
  dongles still return in ~30 s. Shipped as `pager-agent 0.1.25`.

## [2026-11 → 2026-12] — API v1 feed-scoped keys, ADS-B lightcone, interstate roads, project rename

Rolled-up grouping — individual entries elided for the catch-up but the
feature set is here:

### Added
- **Project rename** NSW PSN → **AusAware**. Site host moved
  `nswpsn.forcequit.xyz` → `ausaware.forcequit.xyz` (commit `aa45a2a5`);
  both origins remain first-party while the CF 301 window runs. API host
  unchanged (`api.forcequit.xyz`).
- **API v1 feed-scoped keys.** Feed × window as the primary cache key
  (`fires:live`). Merged `/api/v1/fires` + `/api/v1/outages`;
  `/api/v1/history` for archive reads. Docs page at `/api-docs`. `read`
  stays legacy.
- **Interstate roads.** QLD/SA/ACT/VIC direct feeds, merged into
  `traffic/{incidents,roadwork,flood,majorevent}` by kind. SA per-job
  + road lines deployed 2026-11-02; VIC key works deployed 2026-11-05;
  VIC work-hours-only closures (`6f30586`) + bot seen_alerts last_seen
  fix (`a6946e0`) deployed + verified 2026-11-08.
- **ADS-B review stages A–D** live 2026-11-13 (detail fields live-only,
  `?detail`/`?hex`). Agent `0.1.17` bump + stage E (map perf) pushed,
  need deploy.
- **ADS-B lightcone** — 3D coverage view (`32777f8`): heard/missed cells,
  terrain LOS, per-node antenna height. Migration 142; empty until data
  accrues.
- **ADS-B history in minute chunks** — chunks/139 live; `adsb_tracks`
  dropped (140). Adaptive upstream share (`924f29f`) + daily
  globe_history gap-fill (`5d958b3`) pending deploy.
- **FlyItalyADSB upstream** — 5th gateway, key-gated, 1 req/12 s over
  NSW quadrants, CC BY-SA credit on data-sources + map.
- **adsbdb details public** — `/api/v1/adsb/info` airframe + route
  public by owner decision; airport-data photo backup.
- **Live dashboard rebuild** — thin shell + `live.css` + `live.js`
  (bump `?v=`). National with state filter, per-state trends, colour =
  warning level only. `f0eaa9d` + `2734e33` need deploy.
- **The Wire phase 1** — media/articles feature + `media_feeder` role;
  built on dev-beta. Video is phase 1.5 (R2).
- **Pager feeder-node** — `pager` kind built as Pagermon relay; creds
  server-only, separate `nodeagent-pager` Go module; testing mode
  (hand-set freqs, drawer-only pages) `5962538` needs deploy.
- **Unified talkgroup model** — one row per talkgroup drives both rdio
  and SDR-Trunk. Live only after deploy + `merge-talkgroups.ts --apply`
  clears `sdrtrunkConfig.aliases` (the data-level switch).
- **Radio local listening** — agent allowlist proxy `:17380` →
  rdio listener only (`97875de`); link owner-only on feeder.html,
  staff keep IP; agent `0.2.42` (`914f04b`).
- **Feeder node Nodes-tab model** — per-node tuners (no freq setter;
  Auto by default, sdrtrunk allocates, per-channel SDR pin only for AM
  traffic), channels CRUD; global sdrtrunk aliases + rdio systems /
  talkgroups / units synced to all nodes.
- **`node_radio_events` partitioning** — deploy 1 (`ede4d85`) deployed +
  verified 2026-11-03; deploy 2 daily partitions with DROP retention
  (`8838067`) deployed + verified 2026-11-03.
- **Self-hosted Open-Meteo** — weather grid reads the operator's
  container at `10.1.0.135:8081` (prod `.env` only). Models pinned; UV
  only via CAMS; flood stays public and paced.
- **Live call window** — Live holds ended calls ~5 s by design +
  recovers sub-poll calls from vce events.
- **vce decode metrics** — CC (control) vs VC (voice) are different
  measurements; node ControlServer only exposes CC. Keep
  `isStandardChannel()` gate.

### Changed
- `node-versions.json`: `agent 0.2.45`, `pager-agent 0.1.25`,
  `adsb-agent 0.1.17`, `sdrtrunk 0.7.24`, `rdio 6.14.1-beta.7`.
- Recorded flag removed (`bfb582a`); Ingested = programmed + not ENC;
  column drops `f842bec` / 137 deployed + verified 2026-11-03.
- Transport rendering — keep network fanned, don't lane-offset vehicles;
  they ride their own GTFS shape centreline + drawn auto-track.
- Pager parse refine — parse type/calltype/address + structured stop
  (flag-only) + agency inference; FRINC to logs not map.
- Pager feeder-node: `pager_filter` routing; see
  `services/pagerFilter.ts`.
- rdio direct-DB apply — agent writes `rdio-scanner.db` directly +
  bounces rdio; NOT the flaky HTTP admin endpoint (kept EOF/timeout-ing).
- `autoStart` JSON drop — auto-start-on-restart failed because Jackson
  dropped `autoStart` on `/config/import`; fixed vce 0.7.9; existing
  nodes must re-sync config to rewrite `auto_start=1`.
- Media feeder / The Wire feature (phase 1) BUILT on dev-beta (needs
  CF Images env + deploy to go live).
- `nre_tg_time_calls` dropped (`988fe8f`, needs deploy).
- Re-check `nre_node_tg_time` in December.

### Fixed
- Central Watch view token — fire-tower images need per-camera
  `POST /view-token` → `x-wt-token` header + 15 s-aligned ts (upstream
  anti-scraping; may break again).
- Whisper failover — backend routes rdio to pc/vm whispers; WSL dies
  without a held handle; quarantine for probe-passing-work-failing.

### Removed
- Legacy Python external_api_proxy.py backend (2026-06-12).
- Energex, Ergon, Tasmania (power distributors) removed by owner. Do
  not re-add.
- Users-vs-members: orphan/incomplete-signup deletion removed
  2026-09-26; never reintroduce.
- `adsb_tracks` table (migration 140).

### Security
- Prod runs `NODE_ENV=dev` on purpose (pretty coloured pm2 logs); dev
  behaviour IS prod behaviour.
- Prod pm2 app is `api-node` running `dist/index.js` directly;
  `backends/ecosystem.config.js` is NOT used.

---

## [2026-04-26] — Preset architecture, admin dashboard, project-wide cleanup

Multi-chat refactor moving the Discord bot off the legacy
`alert_configs` / `pager_configs` schema onto a multi-preset-per-channel
design, plus a full Discord-OAuth admin/management web dashboard, retirement
of the in-process Waze scraper, and a memory-leak / dead-code sweep.

### Added
- **Web dashboard** (`/dashboard.html`) — Discord-OAuth-authenticated.
  Sidebar of channels → preset list, per-preset editor with alert-type
  chips, role picker, capcodes, enabled/ping toggles, per-type overrides.
  Mobile-responsive with a hamburger drawer.
- **Multi-preset architecture** — channels can now have many named presets
  with their own subscription bundles. 4-tier mute hierarchy (guild →
  channel → preset → per-type) replaces the flat per-row `enabled` flag.
- **Per-preset filters** — keyword include/exclude, severity floor
  (RFS watch-and-act, BOM major, etc.), and a Leaflet-backed bbox geofilter
  with click-and-drag rectangle. Applied after the mute cascade in
  `preset_alert_matches`.
- **`/summary` paged navigator** — Components V2 view that walks back up
  to 24 hours of hourly radio summaries, or every summary for a given
  `date:YYYY-MM-DD`. Heading shows date + time range + summary count +
  page count. Navigation deletes and re-sends so buttons stay at the
  channel bottom.
- **Admin dashboard** — gated by `DASHBOARD_ADMIN_IDS`. Servers / user
  installs / dashboard users / preset stats; per-source-feed health panel
  with auto-refresh + Clear button; per-guild preset breakdown; recent
  bot-action log; broadcast composer with live preview, per-server
  channel override, and auto-detection of staff channels.
- **Bot action queue** (`pending_bot_actions` Postgres table) — backend
  enqueues `sync` / `test` / `cleanup` / `broadcast`; bot polls every
  10 s and writes results back. Admin actions never block the request worker.
- **Source health monitoring** — every upstream feed (RFS, BOM, traffic_*,
  Endeavour, Ausgrid, Waze, pager, rdio) tracked with last-success /
  last-error / consec-fails, persisted to Postgres so counters survive
  `pm2 restart`.
- **Persistent dashboard sessions** — `dash_sessions` table; logins
  survive `pm2 restart 1`.
- **Fire log** — `preset_fire_log` records every dispatch; the overview
  shows "fired N× in 7d · last fire 3h ago" per preset.
- **Clean URLs in `.htaccess`** — `/live`, `/dashboard`, `/map` etc. work
  without `.html`. Old `.html` URLs 301-redirect to the clean form.
- New surviving `/dev` group: `clear-seen`, `channel`, `setup` — owner-only.
- `/overview` slash command (the old `/summary`'s incident-dashboard payload).

### Changed
- **`/summary` and `/overview` swap** — old `/summary` (incident dashboard)
  renamed to `/overview`; `/summary` is now the radio-summary navigator.
- **`alert_presets` schema** — `TEXT[] alert_types`, `BIGINT[] role_ids`,
  `JSONB type_overrides`, `JSONB filters`, `pager_enabled BOOL`,
  `pager_capcodes TEXT`. GIN-indexed `alert_types` for fast lookup.
- Dispatch path rewritten on presets — role-id union per channel, mute
  resolution (`Database.resolve_preset_effective_state`), per-preset
  filter gate.
- `chunk_containers_for_message` — per-container truncation when a single
  container exceeds the 4000-char V2 cap (busy summaries with 30
  transcripts hit this).
- Ausgrid endpoint rewired with bbox + zoom params; per-outage
  `GetOutage` detail merged into the marker payload to recover Streets,
  Cause, JobId, EndDateTime, and StatusText fields the new map API drops.
- `_dash_bot_guild_ids` cached 30 s; `_AUSGRID_DETAIL_CACHE` bounded with
  LRU eviction; `_DASH_GUILD_META_CACHE` and `_dash_discord_cache`
  evict-on-write; `_permission_error_channels` self-sweeps. All
  unbounded module-level state from the leak audit is now bounded.
- env.sample (both): legacy/dead vars stripped, undocumented live ones
  added (`DASHBOARD_FRONTEND_URL`, `DASHBOARD_COOKIE_DOMAIN`,
  `PUBLIC_BASE_URL` on the bot side, `SUMMARY_TZ`).
- `apply_schema_presets.py` now embeds the schema inline (no external
  `.sql` file) and applies the legacy-table `DROP`s.
- `database.py` shrank from 1308 → 937 lines after the legacy method sweep.

### Fixed
- **CORS PATCH stripped by `@app.after_request`** — the override was
  hard-coding `GET, POST, PUT, DELETE, OPTIONS`, masking the Flask-CORS
  config that included `PATCH`. Preset edits silently failed.
  `Access-Control-Max-Age: 60` added so stale preflights age out fast.
- **404-on-send no longer wipes presets** — was auto-deleting the entire
  preset on a single Discord 404 (transient permission issue / channel
  rename / cache miss). Now debounce-logs only; `on_guild_channel_delete`
  still handles real deletions.
- **Tz-naive vs tz-aware sort crash** in `_get_alert_timestamp` when a
  batch mixed RFS (aware) and Waze (occasionally naive) timestamps.
- **`/summary` 400 on Components V2** — Buttons were added at the
  LayoutView top level (only types 1, 9, 10, 12, 13, 14, 17 are valid
  there). Now wrapped in `discord.ui.ActionRow`.
- **Missing guild names in admin overview** — fallback to bot-token
  `GET /guilds/{id}` (cached 10 min) when no active session covers
  the guild.
- **Ausgrid HTTP 500 for months** — root cause was the upstream API
  starting to require bbox + zoom params; the gateway returned generic
  500s rather than 4xx, hiding the real error.
- **rdio source health flapping "Degraded"** every cycle — soft threshold
  was 30 min but the scheduler runs hourly. Bumped to 65 min.
- Single-session-per-user dedup in admin overview (was showing the same
  user multiple times when they had several active cookies).

### Removed
- **`alert_configs` and `pager_configs` Postgres tables** (Phase 3).
- **18 legacy database methods** in `database.py` (`add_config`, `get_config`,
  `get_pager_config`, `set_alert_enabled`, `count_configs`, `remove_guild_data`,
  etc.).
- **Waze browser scraper** — `_waze_browser_worker`, `_start_waze_browser_worker`,
  `_waze_page_fetch`, `_waze_browser_fetch_regions`, all `_waze_proxy_*`
  state, `WAZE_PROXY_*` env vars. ~1000 LoC. Replaced by the userscript
  POSTing to `/api/waze/ingest`.
- **Waze browser dependencies** — `patchright`, `camoufox`, `playwright-stealth`
  uninstalled. Plain `playwright` retained for Central Watch.
- **`/dev status`, `/dev status-public`, `/dev broadcast`, `/dev test`,
  `/dev sync`, `/dev cleanup`, `/dev cleanup-confirm`** — replaced by
  the dashboard admin panel + bot-action queue. Surviving `/dev` group
  is `clear-seen`, `channel`, `setup`.
- Dead helpers post-`/dev` removal: `build_dev_status_data`,
  `build_dev_status_components`, `BroadcastConfirmView` (~450 LoC).
- Vestigial files: `backends/stats_archive.db`,
  `discord-bot/migrate_sqlite_to_postgres.py`,
  `discord-bot/schema_presets.sql`,
  `discord-bot/migrate_presets.py`,
  `backends/active_units_api.py`.
- `.gitignore` no longer references nonexistent paths
  (`ref_data/`, `repo_stuff/`).

### Security
- `_dash_validate_filters` enforces filter shape on POST + PATCH
  (whitelist for `severity_min`, length caps on keyword arrays, lat/lng
  bounds + min ≤ max on bbox).
- `jsonb_set` paths for `type_overrides` validated against the
  `_DASH_ALERT_TYPES` allow-list before being interpolated into SQL —
  no user input ever reaches a path literal.
- HMAC-signed dashboard session cookie (`DASHBOARD_SESSION_SECRET`) with
  server-side session store; cookie only carries `{sid, exp}`.
- Per-guild permission check (`_dash_guild_guard`) on every preset /
  mute-state / channel / role endpoint; admin paths additionally gated
  by `_dash_require_admin()` against `DASHBOARD_ADMIN_IDS`.

---

## [2026-04-10] — Heartbeat + Waze stability

### Fixed
- Discord bot heartbeat blocking: batched DB queries and ran them in
  the executor so Postgres latency can't starve the gateway.
- Waze browser auto-restart on WAF blocks; Flask debug mode disabled in
  production; region polling order shuffled to even out request load.

---

## [2026-04-09] — Critical memory leaks

### Fixed
- Chromium DOM accumulation in long-running browser sessions.
- Cache eviction misses across multiple in-memory dicts.
- Browser process memory management on the Waze scraper path.

---

## [2026-04-07]

### Added
- Connection pooling.
- Session cleanup pass for the dashboard.
- General Hazard Rating (1–10) on beach tooltips.
- Beachsafe weather, tide, UV, attendance, and patrol info.
- Umami event tracking on the live page; fixed auth config loading order.

### Fixed
- Cache-eviction misses; double-firing of analytics events.

### Changed
- Migrated `incidents` + `incident_updates` from Supabase REST onto the
  local Postgres-backed API.
