# Public site — the repo root

**Entry point: any `*.html` file in the repository root.** There is no single
one. `index.html` is the home page; `map.html` is the product.

Vanilla HTML, CSS and JavaScript with Leaflet. **No build step.** The repo root
**is** the webroot — Apache serves these files directly, and a page you open from
the filesystem is the same page production serves.

Read [`../../OPERATING-RULES.md`](../../OPERATING-RULES.md) before changing anything here.

---

## The constraint

**Do not add a bundler, a framework, a transpiler, a `package.json` or a
toolchain to the site, and do not document one.**

This is a deliberate constraint, not an oversight. A page is an `.html` file you
can open in a browser. There is no `npm run build`, no `dist/`, and nothing to
compile. A contributor who can read HTML can fix a page.

Consequences you have to work with:

- Logic lives in inline `<script>` blocks and a handful of plain `.js` files in
  `js/`. No modules bundling, no imports across files beyond `<script src>`.
- Some pages are large. `map.html` is about 1 MB, `staff.html` about 1.06 MB,
  `logs.html` about 250 KB. That is the cost of the constraint and it is
  accepted. `live.html` is the exception: it is now a small shell, with its
  logic in `js/live.js` and its styles in `live.css`.
- CI parses every classic inline `<script>` in every root `.html` file
  (`.github/workflows/tests.yml`). A syntax error anywhere in a 1 MB page
  fails the build, which is the main thing standing in for a compiler.

## Pages

| URL | File | What it is |
|---|---|---|
| `/` | `index.html` | Home |
| `/map` | `map.html` | The incident map. Every live layer |
| `/live` | `live.html` | Live dashboard — per-source counts, hourly radio summaries, data breaches, news |
| `/logs` | `logs.html` | Searchable historical log, read from the archive |
| `/wire` | `wire.html` | The Wire — news and media posts |
| `/wire-compose` | `wire-compose.html` | Compose a Wire post |
| `/feeds` | `feeds.html` | Direct Feeds — listen-live radio and pager streams |
| `/data-sources` | `data-sources.html` | What is ingested, and from where |
| `/agency` | `agency.html` | Agency reference — reads `agency-data.json` |
| `/feeder` | `feeder.html` | Run a receiver node: enrolment, installer download |
| `/join` | `join.html` | "Feed the map" — the contributor pitch |
| `/fleet-compose` | `fleet-compose.html` | Fleet composer for The Wire |
| `/staff` | `staff.html` | Role-gated operations surface. Its Alerts tab (owner, staff) curates the transcript-alert abbreviations, presets and negation settings, and lists subscribers |
| `/alerts` | `alerts.html` | Personal transcript keyword alerts over ntfy, for `alerts:ntfy` (and owner); linked from the avatar dropdown. See [`transcription.md`](transcription.md#per-user-transcript-alerts) |
| `/fleet-account` | `fleet-account.html` | Fleet accounts for tow companies (registered from `/signup?as=fleet`, joined by invite): duty status, job board, fleet presets, members. Linked from the avatar dropdown for fleet members (`in_fleet` from `/api/check-editor`, also on `/api/check-admin`). See [`transcription.md`](transcription.md#fleet-accounts) |
| `/fleet-accounts` | `fleet-accounts.html` | Public about page for fleet accounts (tow companies, news crews, others): features, how it works and a static sample dashboard with made-up data. Its dashboard CSS is copied from `fleet-account.html`, so keep the two in step. Linked from the signup fleet option and the Fleet account page |
| `/dashboard` | `dashboard.html` | Discord-OAuth management UI for the bot |
| `/login`, `/signup`, `/profile` | … | Accounts. `/signup` offers a plain account, contributor, or "Register a Fleet" (`?as=fleet`) |
| `/api-docs` | `api-docs.html` | The API reference, signed in: what the person's active API keys can read (all of it for staff), in the vendored Scalar viewer. See [`../api.md`](../api.md) |
| `/verify-email`, `/reset-password`, `/change-password` | … | Account flows |
| `/about`, `/contact`, `/links`, `/privacy`, `/terms` | … | Static content |
| `/qr` | `qr.html` | A full-screen QR code pointing at the site, for posters and screens ("Scan to visit"). Draws the code with `qrcode-generator` from unpkg |
| `/map-editor` | `map-editor.html` | **A redirect stub.** The editor merged into `map.html`, which enables editor mode automatically when a signed-in user has the role. The stub only keeps old links working |

### `/feeds` is a link page, not a player

Worth calling out because it is the site's widest public surface and the only
page that does not get its data from this backend. `feeds.html` holds no audio
element and calls no AusAware API except `/api/heartbeat` (`feeds.html:215`).
It links out to three services hosted alongside AusAware but served by
something else: `radio.forcequit.xyz` (`feeds.html:140`), which is the
**central rdio-scanner's own web UI** with live receptions, per-talkgroup
search and playback; and `nsw-pager.forcequit.xyz` (`:162`) and
`tas-pager.forcequit.xyz` (`:172`), the two Pagermon instances.

Nothing in this repo gates those links, so radio audio is publicly listenable
with no login — on a host this repo does not configure. See
[`../architecture.md`](../architecture.md) step 8 before writing anything that
describes the public surface as audio-free.

### Map deep links

`map.html` reads these query parameters on load (`handleUrlParams`):

| Param | Effect |
|---|---|
| `layer` | Shows only the listed layers. One slug or a comma list (`?layer=rfs,adsb`). The default User, Fires and Pager layers are turned off unless listed. Works with or without `lat`/`lng`. Unknown slugs are ignored, and if none are valid the map loads as normal |
| `lat`, `lng`, `zoom` | Pans there after 800 ms (`zoom` defaults to 15). Both `lat` and `lng` are needed |
| `icao` | Turns on Aircraft and pins that aircraft (`?icao=7c6b2d`) |

Layer slugs are the `toggleMapLayer` keys, and the button for slug `x` is
`#btn-x`, except the overlays of the Fires layer at the end of the
table. Each goes through the same function its button calls, so a link
does exactly what a click does, panel included.

| Slug | Button |
|---|---|
| `user` | User |
| `rfs` | Fires |
| `pager` | Pager |
| `outages` | Outages (opens panel) |
| `hazards` | Hazards (opens panel). Alias `incidents` |
| `roadwork` | Roadwork |
| `floods` | Floods |
| `cameras` | Cameras (opens panel) |
| `beachwatch` | Beaches (opens panel). Alias `beaches` |
| `sharksmart` | SharkSmart (opens panel) |
| `weather` | Weather (opens panel and turns on station pins) |
| `firms` | Hotspots |
| `nswpsn` | Repeaters |
| `ais` | Ships |
| `adsb` | Aircraft |
| `transport` | Transport |
| `actambulance` | ACT Ambo |
| `firebans`, `firedanger` | None: turns on Fires with its Fire bans and danger overlay |
| `saferplaces` | None: turns on Fires with its Safer places overlay |

To add a layer, add its entry to `DEEP_LINK_LAYERS` in `map.html` and a row
here. The Discord bot builds these links in `build_map_url`
(`discord-bot/embeds.py`).

## Search engines

- **`sitemap.xml` is generated.** Run `node scripts/build-sitemap.mjs` from the
  repo root after adding, removing or renaming a public page, and commit the
  result. The page list lives in the script; agency URLs come from
  `agency-data.json`. `lastmod` is the date of the last commit that touched the
  page's files, so Google can trust it. It is not run on deploy because the
  server's working tree has to stay clean for `git pull --ff-only`.
- **Public pages** carry a `<link rel="canonical">`, a description, and OG and
  Twitter tags. `agency.html` has no static canonical: its script adds one for
  the `?slug=` it shows (or `/agency` for the index), and adds `noindex` for an
  unknown slug. Bare `/agency` lists every agency by category.
- **Private pages** (dashboard, staff, feeder, account and token pages,
  editors, compose pages, alerts, profile, API reference, contact, QR) carry
  `<meta name="robots" content="noindex">` and stay out of the sitemap.
- **`robots.txt` does not disallow pages.** A crawler blocked there never reads
  the page's `noindex`, so a linked private URL could still be indexed. It only
  disallows `/backends/`, `/data/` and `/external-data/`, and has a single
  `User-agent: *` group so rules can't drift between crawlers. The block between
  the Cloudflare markers is Cloudflare's managed AI-crawler list; it does not
  affect Google Search.

## Shared files

| File | Purpose |
|---|---|
| `styles.css` | Shared styles |
| `logs.css` | Styles specific to the log browser |
| `js/auth-common.js` | Supabase auth helpers. Loaded as `js/auth-common.js?v=N` on every page |
| `js/api-session.js` | Gets and refreshes the page's browser session token (`POST /api/session/token`) and adds it to API calls |
| `js/live.js`, `live.css` | The `/live` dashboard's logic and styles |
| `js/map-editor-module.js` | The map editor, loaded by `map.html` |
| `js/map-weather-module.js` | The gridded weather layer on the map (`/api/v1/weather/grid`, colour wash and wind particles) |
| `js/adsb-radar.js`, `js/adsb-lightcone.js` | A receiver's polar track plot and its 3D coverage "lightcone", on `/feeder` and `/staff` |
| `js/analytics.js` | Umami event tracking |
| `js/scroll-indicator.js`, `js/ui-dialogs.js`, `js/idle-guard.js` | UI helpers |
| `js/pager-capcode-picker.js` | The pager capcode picker (search, agency tabs, drag select, agency colours) used by `dashboard.html` and the `/logs` filter bar |
| `js/map-tooltip.js` | The layout, text cleaning and placement of every map tooltip. Each layer's builder in `map.html` calls it; the styles are the `.tt` rules there |
| `js/ais-vocab.js` | Ship categories, subtype names and flags for the Ships layer |
| `js/agencies.js`, `js/fire-vocab.js`, `js/fleet-vocab.js`, `js/livetraffic-vocab.js` | Vocabulary and label tables |
| `config.sample.js` | Config template — copy to `config.js` |
| `agency-data.json` | Agency directory `agency.html` reads |
| `assets/`, `external-assets/`, `data/`, `external-data/`, `shared/` | Our own images; third-party icons, logos and libraries; our own reference data; third-party geo and reference data; the alert catalog |
| `vendor/scalar/` | The API reference viewer (Scalar, MIT), committed as published — no CDN. Its README says how to update it |

## Third-party scripts from CDNs

Libraries loaded from unpkg or jsdelivr (supabase-js, Leaflet and its plugins,
MapLibre, Chart.js, marked, DOMPurify, qrcode-generator) are pinned to an exact
version and carry a `sha384` `integrity` hash with `crossorigin="anonymous"`, so
a changed file on the CDN is refused by the browser. To upgrade one, change the
version and recompute the hash from the npm tarball's copy of the same file
(`openssl dgst -sha384 -binary FILE | openssl base64 -A`). The Font Awesome kit
can't take a hash, and the cdnjs Font Awesome stylesheet is version-pinned only. `.htaccess` also sends a base
Content-Security-Policy (`object-src 'none'; base-uri 'self'; frame-ancestors
'self'; form-action 'self'`); it does not restrict script sources yet because
the pages use many inline scripts.

## `config.js`

`config.js` is **git-ignored** so each deployment keeps its own values. Copy the
template and fill it in:

```bash
cp config.sample.js config.js
```

It carries the Supabase project URL and anon key and the API base URL — and
**no API key**. Pages authenticate with a short-lived browser session token
from `js/api-session.js` (see below); the backend's `NSWPSN_API_KEY` is for
server-side callers and must not be put in this file. A logged-in user who
needs scripted access requests a personal key from the "API keys" card in the
profile modal (`js/auth-common.js`) instead — it is for curl and scripts, and the
backend refuses it from any web page. `.htaccess` explicitly
allows `config.js`, `js/auth-common.js`, `js/api-session.js` and `js/analytics.js` to
be served while blocking most other paths.

## The cache-busting rule

**Every first-party `<script>` tag carries `?v=N`
(`<script src="js/agencies.js?v=1">`). When a file in `js/` changes, bump its
`?v=` on every page that loads it, in the same commit.** For example
`js/map-editor-module.js` is loaded only by `map.html` (`map.html:21538`):

```html
<script src="js/map-editor-module.js?v=49"></script>
```

while `js/auth-common.js` and `js/agencies.js` are on about 20 pages each
(`grep -l 'js/auth-common.js' *.html`).

`.htaccess` sets `no-cache, must-revalidate` on `.html`, `.css` and `.js`, but
Cloudflare caches JS for 2 hours regardless, and a *cached* script paired with
a *fresh* page is the failure mode: it once served a pre-fix editor build to
phones for days. A changed `?v=` is a new URL, so neither the browser nor
Cloudflare can serve the old copy.

`config.js` is the exception: it stays at the repo root, unversioned, because
it is git-ignored and exists only on the server.

## `.htaccess`

Apache rules at the repo root. It:

- disables directory browsing and serves `index.html` by default;
- gives **clean URLs** — `/live` serves `live.html`, and `/live.html`
  canonically redirects to `/live`;
- blocks `backends/`, `discord-bot/`, `workers/`, `backup/`, `repo_stuff/`,
  `ref_data/` outright;
- blocks dotfiles, and every `.env`, `.md`, `.py`, `.db`, `.sqlite`, `.json` and
  `.sample` file — with named exceptions at `.htaccess:54` for
  `agency-data.json`, `agency-extended.json` and `lga-regions.json`. Only two of
  those three are real: `agency-data.json` is at the repo root and
  `lga-regions.json` is at `external-data/boundaries/lga-regions.json` (the rule matches
  on filename, so it applies there too). **`agency-extended.json` no longer
  exists.** The extended agency tables are now served live from the CSV source
  of truth by `GET /api/agency/extended`, which is public-exempt
  (`backends/node/src/services/auth/apiKey.ts:97`) because the agency page needs
  no login; `js/agencies.js:314` fetches that route and falls back to an empty
  `{ agencies: {} }`, never to a file. The `.htaccess` exception and the
  comments naming the static file in `js/agencies.js:3`, `:294`, `:312` and
  `agency.html:434` are leftovers;
- blocks `config.sample.js`, `ecosystem.config.js`, `README.md`,
  `package.json`;
- sets `Cache-Control: no-cache, must-revalidate` on `.html`, `.css` and `.js`.

Documentation under `docs/` is therefore **not** reachable over the web — the
`.md` block covers it. That is intentional; docs are for people reading the
repository.

### `uploads/` — user images inside the webroot

Incident photos are user-generated content, written by
`backends/node/src/services/incidentImages.ts` to
`<repo>/uploads/incident-images/<incidentId>/` (`UPLOADS_DIR`, default
`../../uploads`, `backends/node/src/config.ts:86`) and streamed to disk by
`src/api/incidents.ts` rather than buffered in memory. Because the repo root
doubles as the Apache webroot, that directory is served directly, at
`https://ausaware.forcequit.xyz/uploads/incident-images/<id>/<img>.jpg`, resized
on demand by Cloudflare Image Transformations (`/cdn-cgi/image/...`).

That means it needs its **own**, second `.htaccess` — the repo-root one above
says nothing about it — and that file is an **allowlist**, not a blocklist:
`uploads/.htaccess` denies every filename by default and grants only a bare
`<uuid>.<jpg|png|webp|gif>` basename, so the allowlist's safety depends on the
uploader only ever writing that exact filename shape. It also explicitly kills
PHP handling on PHP-ish names (`SetHandler none`, not just `RemoveHandler`),
specifically to override an inherited PHP-FPM `SetHandler proxy:fcgi` that
`RemoveHandler` cannot undo.

Contrast with The Wire's media (`docs/architecture.md`, Path 5): Wire photos
and video go browser-to-Cloudflare directly and never touch the origin.
Incident photos do touch the origin disk, so this second `.htaccess` is the
only thing standing between an upload and code execution.

## How a page gets data

Every page talks to the backend over `/api/...` at the API base URL from
`config.js`. The credential is a **browser session token**: `js/api-session.js`
(`window.AusApi`) asks `POST /api/session/token` for one on first use, keeps it
in `sessionStorage`, refreshes it before its 15-minute expiry and retries one
401. The backend issues it only to first-party pages and binds it to the
requesting browser, so it is useless from curl, a scraper or a typed URL. Each
page keeps its own `apiFetch`/`userHeaders` helper and reads the token from
`AusApi`; logged-in users send their Supabase JWT instead, unchanged. Nothing
on the public site reads a database directly.

The profile modal (`js/auth-common.js`) also carries an **API keys** card where a
logged-in user requests a personal key — optionally ticking which feeds it
should read, live or history, in the same feed table staff grant from (staff
choose the key's actual feeds when they approve) — generates it once staff
approve (the plaintext is shown once and never again), re-issues it or deletes
it. Each key and request says what it reads, in words ("Fires · live, history;
Weather · live"), from `GET /api/api-keys/scope-catalog`; against an API that
predates the feed table the card leaves the table out. With an active key the
card offers **API docs**, which opens this site's `/api-docs` in a new tab — the
reference as far as the person's active keys reach, read signed in
([`../api.md`](../api.md)); the one-time reveal of a new key links to it too,
beside a curl example on `/api/v1/fires`. A bell notification about a request
links to `/#api-keys`, which opens that card.

The staff page's API keys tab (`staff.html`) grants from the same table: a row
per feed with what it covers, a box for each window the feed has, All live /
All history / Clear, and the member's ask pre-ticked and marked so it stays
visible after the ticks change. The same table edits a live key's feeds
(`POST /api/staff/api-keys/:id/scopes`); a key on the old `read` list opens on
an empty table, ticking which replaces it.

```
map.html  ──►  /api/rfs/incidents        (RFS fires)
          ──►  /api/{qld-fire/incidents,nt-fire,sa-fire,vic-emergency,wa-emergency/incidents,tas-alert/incidents}
                                         (the other states' fire services — site routes;
                                          API keys read them merged, at /api/v1/fires)
          ──►  /api/{qld-fire,wa-emergency,tas-alert}/warnings  (site routes; keys read them in /api/v1/fires)
          ──►  /api/tas-alert/{fire-bans,safer-places}, /api/rfs/safer-places
                                         (site routes; overlays in the Fires filter panel)
          ──►  /api/v1/rfs/fdr           (NSW and ACT bans and danger ratings, joined on
                                          region_number to external-data/boundaries/nsw-fire-areas.geojson)
          ──►  /api/vic-emergency/fire-danger  (the same for Victoria: site route, joined on
                                          name to external-data/boundaries/vic-fire-districts.geojson)
          ──►  /api/v1/act-ambulance/incidents
          ──►  /api/v1/traffic/*         (seven hazard kinds; incidents, roadwork,
                                          flood and major events for NSW, QLD,
                                          VIC, SA, ACT and TAS)
          ──►  /api/traffic/cameras      (cameras: site routes, never on /api/v1/)
          ──►  /api/endeavour/{current,maintenance,future}, /api/essential/outages
                                         (site routes; keys read them merged, at /api/v1/outages)
          ──►  /api/v1/pager/hits        (pager pins; a 503 keeps the last pins)
          ──►  /api/v1/history           (an incident's change trail)
          ──►  /api/v1/firms/hotspots    (satellite hotspots)
          ──►  /api/v1/adsb/{aircraft,trails,history,photo/:hex}
          ──►  /api/adsb/receivers       (node status — never on /api/v1/)
          ──►  /api/v1/transport/*       (public transport)
          ──►  /api/aviation/cameras, /api/v1/marinetraffic/*
          ──►  /api/{centralwatch/cameras,qld/cameras,qld/flood-cameras}
          ──►  /api/centralwatch/image/:id  (public, for <img src>)
          ──►  /api/v1/{beachwatch,beachsafe,beachsafe/beach/:slug}
          ──►  /api/v1/weather/{current,radar,point,grid/manifest,grid}
          ──►  /api/boundaries/:kind     (boundary overlays — site-only, not /api/v1/)
          ──►  /api/radio/grn-sites      (repeater site geography)
          ──►  /api/radio/monitored-sites  (repeater "Monitoring" badges)
          ──►  /api/v1/dorsal/reports?hours=168  (SharkSmart layer)
          ──►  /api/incidents            (community-added)

live.html ──►  per-source counts, /api/rfs/incidents, /api/v1/bom/warnings
               (weather), /api/v1/traffic/*, /api/{endeavour,essential}/*,
               /api/ausgrid/stats, /api/v1/{beachwatch,beachsafe},
               /api/v1/summaries/latest, /api/news/rss and /api/breaches (site routes),
               /api/stats/history,
               /api/heartbeat

logs.html ──►  /api/v1/history, /api/v1/history/filters,
               /api/v1/pager/hits, /api/v1/summaries,
               /api/pager/filter-options (pager filter choices)
```

The feeds on `/api/v1/` answer as they do on `/api/`, except that a non-GeoJSON
body is wrapped in `data` — so `live.html` reads BOM's warnings, the power
lists, BeachSafe, news and the latest summary from `response.data`, and
`map.html` and `logs.html` unwrap the rest the same way (GeoJSON — traffic,
transport lines, cameras, beaches, sharks, current weather, pager hits — stays
bare). `map.html`'s staged prefetch marks the wrapped feeds `unwrap: true` so
`layerCache` holds what the layer loaders fetch themselves. Stored history's
`*_iso` times are UTC on `/api/v1/`, and a page past the 10,000 offset cap is a
`validation_failed` carrying `details.max_offset`, which `logs.html` checks for.
The council-name list (`/api/boundaries/lga-names`, used by the signup and
location forms) and the boundary overlays stay on `/api/` as site routes
([`../api.md`](../api.md)).

**SharkSmart is its own layer, not a beach feed, and that is deliberate.**
Beachwatch and BeachSafe both describe the standing state of a beach and merge
into one pin per beach (`_allMergedBeaches`, with `hasBeachwatch` /
`hasBeachSafe` flags on a single record). A shark report is a timestamped
*event* at a place — four sightings at one beach in a week are four things that
happened — so it could not join that merge without being flattened. It has its
own `sharkLayer`, button and panel. Only **Sightings, Drone sightings, Warnings
and Tag & release** start switched on — receiver detections (a tagged shark
passing a listening station) are 56% of the feed's volume and would swamp the
rest, and bites, closures and carcasses are deliberately opt-in rather than
pushed at a reader who only wanted to know whether the drone saw anything.

Drone is its own category rather than a kind of sighting. It is the second most
common encounter upstream (~20% of reports), and a lifeguard drone overflight is
a different claim from someone on the sand saying they saw a shape; folding them
together left the drone flights unfilterable and invisible as a group.

Nothing in the layer carries an OFFICIAL badge. Dorsal's `official` flag only
records that the report was posted by their own account rather than by a member
of the public — it is not a verification, and on a layer called SharkSmart a
badge reading OFFICIAL is read as government confirmation. The flag stays in the
feed and the archived row; it is the *display* that was removed, in the map
tooltip, the logs row and the Discord card alike.

The layer requests `?hours=168` explicitly because the endpoint's own default is
48 hours, which exists for the Discord bot's dedup window rather than for the
map.

**The repeater layer is two endpoints, and neither one carries a reception.**
`/api/radio/grn-sites` is the *geography* — the GRN site list, served from the
`grn_sites` table (`backends/node/src/api/radio-public.ts:246`), seeded once at
boot from `data/grn/nsw-grn-sites.json` when the table is empty
(`index.ts:204`), cached 30s. `/api/radio/monitored-sites` is the *liveness* —
which of those sites the fleet is hearing right now. A site badge going green
means a receiver is locked to that repeater, not that anything was said on it.

That dataset is also **editable live by the owner**, which is not something a
new contributor would guess: `PATCH /api/radio/grn-sites/:id`
(`radio-public.ts:287`) is gated by `requireRole(isOwner)` and the body is
constrained to the dataset's own 16 keys by `GrnSitePatchSchema`
(`radio-public.ts:268`). `map.html:18602` is that editor, and it authenticates
with the signed-in person's Supabase JWT rather than the shared site key —
the backend owner-gates on verified identity, not on possession of the key.

```
logs.html ──►  /api/data/history, /api/data/history/{filters,sources,stats},
               /api/pager/hits

staff.html ─►  WebSocket /api/node-ws/staff  (auth: first message carrying a
               Supabase JWT — a browser cannot set headers on a WS handshake;
               owner or dev only)
          ──►  /api/node-data/*  (decode health, per-site decode, coverage,
               ADS-B series, pager overview, capcodes, …)
```

## Auth on the site

Public auth is Supabase (`js/auth-common.js`). A signed-in user's JWT is what the
backend role-checks for editor mode, the staff surface and The Wire's authoring
pages.

The Discord management dashboard (`dashboard.html`) is a separate flow — Discord
OAuth with its own session cookie, which is why the backend's CORS config sets
`credentials: true` and the allowlist is an explicit list of exact origins rather
than a wildcard.

**An account with no roles and no signup request is a normal public user.** Never
write logic that treats either absence as a reason to delete an account. That
heuristic once deleted real people.

## The Wire's link previews

`workers/wire-embed/worker.js` is a Cloudflare Worker on
`ausaware.forcequit.xyz/wire*` (`wrangler.toml`). The site is static behind
Cloudflare, so a social crawler fetching a shared post URL only ever sees the
generic page — it does not run the JS that renders the post, so links never
unfurl.

The Worker passes real browsers straight through untouched. A crawler asking for
a specific post (`?post=<id>` or `?article=<slug>`) gets the same origin HTML
with its `<head>` rewritten from `/api/wire/og/...`. No secrets are involved —
that endpoint returns only Open Graph fields of already-published posts. If
anything fails it serves the untouched origin response.

The route pattern deliberately over-matches (`/wire`, `/wire-compose`,
`/wire/...`), because everything except a crawler with a post parameter passes
through anyway.

## Changing a page

1. Edit the `.html` file. Match the surrounding style.
2. Confirm the inline scripts still parse — CI runs exactly that check.
3. If you touched a file in `js/`, bump its `?v=` on every page that loads it,
   in the same commit.
4. If you added, removed or renamed a public page, run
   `node scripts/build-sitemap.mjs` and commit `sitemap.xml`. A private page
   gets `<meta name="robots" content="noindex">` instead.
5. Commit on `dev-beta`. Changes are live when the **owner** deploys. You do not
   deploy, and you do not restart anything.

## Vocabulary

Ingested radio traffic is a **reception**, never a "call". That applies to UI
copy as much as to code.

Never imply the site is part of the NSW Public Safety Network or affiliated with
any agency. It is *named after* that network and monitors publicly receivable,
unencrypted traffic. Nothing in the copy may read otherwise.

## See also

- [`../architecture.md`](../architecture.md) — where the data comes from.
- [`backend.md`](backend.md) — the API every page calls.
