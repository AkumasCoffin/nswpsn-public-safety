# Forked runtimes

AusAware runs five repositories it does not own the upstream of. A **radio feeder
node downloads and runs two of them**; the other three run centrally.

None of this code lives in this repository. What lives here is the manifest that
pins it: **`backends/node/assets/node-versions.json`**.

Every "commits ahead / behind" figure below is dated **2026-12-12** and goes out of
date the next time anyone pushes to either side. Treat them as a sense of scale,
not a current fact; a `git log` or a GitHub compare against the named upstream is
the live answer. The *pinned versions and digests* in the manifest are the thing
that is authoritative here, and those are in the repo.

Read [`../../OPERATING-RULES.md`](../../OPERATING-RULES.md) before changing anything here.

---

## Which forks, at a glance

| Repository | Upstream | Language | Branch | Who runs it |
|---|---|---|---|---|
| `AkumasCoffin/sdrtrunk` | `DSheirer/sdrtrunk` | Java | `master` (the old `feature/node-control` branch is gone from GitHub) | nobody — historical origin of the headless control server |
| `AkumasCoffin/sdrtrunk-vce` | `tylerwatt12/sdrtrunk-vce` | Java | `feature/node-control` | **every radio node** |
| `AkumasCoffin/rdio-scanner` | `chuot/rdio-scanner` | Go + Angular | `dev-beta` for betas, `master` for releases | **every radio node**, and the central instance |
| `AkumasCoffin/rdio-scanner-plugins` | **not a fork** | JavaScript | `main` | the central rdio-scanner |
| `AkumasCoffin/pagermon` | `pagermon/pagermon` | JavaScript | `master` | the central Pagermon |

The two a node downloads are the two in the manifest: `sdrtrunk` and `rdio`.

## How a node gets them

`backends/node/assets/node-versions.json` declares six entries — `agent`,
`pager-agent`, `adsb-agent`, `poll-agent`, `sdrtrunk`, `rdio` — each with a per-platform URL and
a per-platform sha256. Everything is served as static files; the agent binaries
come off the site webroot (`NODE_DOWNLOADS_BASE`, default
`https://ausaware.forcequit.xyz/downloads`), and the two big forked runtimes come
straight off their GitHub release assets.

The agent (`feeder-nodes/radio-node/internal/update`) checks the manifest:

- at start;
- every 6 hours;
- on a `cmd{action:'update'}` frame over the control WebSocket.

Then: download to `.pending`, **sha256-verify**, swap the component directory (or
self-replace via a detached helper, for its own binary), restart.

**An empty sha256 means "nothing to do".** The agent treats it as "no update" and
skips, so an entry with nothing to fetch is safe and a manifest fetch failure is a
graceful no-op — components resolve from whatever is already installed.

**The digests the agent sees are not always the ones committed here.** For every
entry whose artifact is actually present in `<webroot>/downloads`, the backend
**computes the sha256 at serve time** by hashing the file itself
(`loadManifest` in `backends/node/src/api/node-updates.ts`, cached on mtime and size so a
large zip is hashed once and re-hashed when it is replaced). So a committed value
only ever matters for an artifact hosted somewhere else — a GitHub release asset —
and an artifact that is *not* in the downloads directory still serves an empty
sha256 and is still skipped. Nobody hand-hashes a locally hosted artifact; dropping
the file in is the whole operator action.

The backend serves the manifest at `GET /api/node-updates/manifest`,
node-token authenticated, and the mapping is **kind-aware**: a pager node is
served the `pager-agent` entry *as* its `agent` component, an ADS-B node gets
`adsb-agent`, a poll node gets `poll-agent`, and none of them is offered `sdrtrunk` or `rdio` at all.

### Version comparison ignores pre-release suffixes

For its **own** update the agent compares three numeric parts and ignores any
suffix. The two runtimes are not compared that way: a node installs whatever
version is pinned as soon as the string differs from the one it has.

- **`rdio`** — so a later beta, or going back to an older one, is just a new pin.
- **`sdrtrunk`** — the manifest version line is kept **independent of VCE's own
  version string**. VCE calls itself `0.6.2-alpha-N`; with suffixes ignored that
  would read as `0.6.2` and *lose* to the old fork's `0.6.10`, so the component
  would never install. The manifest uses its own `0.7.x` line for the node-runtime
  releases instead (`node-versions.json:41`).

### Pinned versions as committed

| Entry | Version | What the agent is served as its sha256 |
|---|---|---|
| `sdrtrunk` | `0.7.24` | the committed digests for `windows-amd64` and `linux-amd64` — the artifact is a GitHub release asset, so there is no local file to hash |
| `rdio` | `6.14.6-beta.7` | the committed digests for `windows-amd64` and `linux-amd64`, same reason |
| `agent` | `0.2.50` | computed at serve time from the `linux-amd64`, `linux-arm64` and `windows-amd64` binaries the deploy cross-builds into `<webroot>/downloads`. The committed values are empty and are never what is served |
| `pager-agent` | `0.1.30` | the same, for the two Linux builds |
| `adsb-agent` | `0.1.21` | the same, for the two Linux builds |
| `poll-agent` | `0.1.2` | the same, for `linux-amd64`, `linux-arm64` and `windows-amd64` |

Both runtimes ship `amd64` only. The deploy also builds a `linux-arm64` radio
agent, but there is no `arm64` `sdrtrunk` or `rdio` for it to install, so an ARM
radio node cannot run its components.

**State of the two runtime pins (checked 2026-12-12).** The `node-runtime`
release on `sdrtrunk-vce` was last rebuilt on 2026-11-29 and its published
`linux-amd64` digest matches the one committed for `0.7.24`, so `0.7.24` already
carries the latest `feature/node-control` work. The `rdio` pin moved to
`6.14.6-beta.7`, the newest `dev-beta` pre-release, on 2026-12-31. Its two
digests are the GitHub release assets', as downloaded.

The installer is a separate path, because it has no node token and so cannot ask
for the manifest at all. It verifies a fresh download against the published
`<binary>.sha256` sidecar the deploy writes beside each binary, and when that
sidecar is missing it warns and installs over TLS alone.

### How a version bump reaches a running node

Bumping an agent version in this manifest is how an agent change reaches running
nodes, and **it is sufficient on its own**. Nothing else has to be filled in, and
the empty sha256 values committed against the agent entries do not stop it — they
are not the values served (see above).

The deploy supplies the rest of the chain. `backends/node/scripts/deploy.sh` reads
the version out of this manifest, cross-builds the agent for every platform it
ships into `<webroot>/downloads`, writes a `.sha256` sidecar beside each one, and
stamps the built binary with that same version (`-ldflags -X …/version.Version`)
so an up-to-date node compares *equal* and does not loop. It skips the rebuild
entirely when the published binary already reports the manifest version — which is
precisely why the bump is the trigger: no bump, no rebuild, no new binary. The
backend then hashes the published binary when it serves the manifest, so the
digest the agent verifies against always describes the bytes actually sitting in
the downloads directory.

A node whose own version is numerically lower than the manifest's therefore
downloads the new binary on its next check — start, the 6-hourly pass, or a
`cmd{action:'update'}` — verifies it, and self-replaces. **Treat an agent version
bump as a deploy to every node that is online**, not as a note for the next fresh
install. The one brake on it is the global auto-update switch, which the backend
folds into the served manifest: with it off, the automatic passes (start and the
6-hourly) decline to apply updates, while a manual update command still does.

The single case that genuinely does nothing is an entry whose artifact is absent
from the downloads directory. That serves an empty sha256, and the agent skips it.

The two big forked runtimes work the other way round: they are **fetched straight
off their own GitHub release assets**, against the digests committed here, and
nothing in the deploy rebuilds them. Refreshing one means rebuilding its release
on its own repository, then bumping the version *and* the sha256 values in this
file by hand — there is no local file for the backend to hash on their behalf.

### Signed updates

The sha256 pins the bytes, but it comes from the same API that serves the
binary, so on its own it does not stop someone who can change what the API
serves from pushing a binary to every node. Agents built with a **publisher
signing key** close that gap: every manifest entry must also carry an ed25519
signature, made by a key that never leaves the web host, or the agent refuses
the update and keeps running what it has.

- **What is signed**, per component and platform:
  `ausaware-node-update-v1|<component>|<version>|<platform>|<sha256>`, where
  `<component>` is the key in `node-versions.json` (`agent`, `pager-agent`,
  `adsb-agent`, `poll-agent`, `sdrtrunk`, `rdio`). Naming the component means a radio agent's
  signature can't pass for a pager node, even though both are served as `agent`.
- **The key** is `/root/.ausaware/node-signing.key` on the web host (mode 600;
  `NODE_SIGNING_KEY_FILE` overrides the path). Create it once, as root:
  `node backends/node/scripts/sign-node-artifacts.mjs --generate-key`. It
  refuses to overwrite an existing key. **Back it up offline**: agents built with
  a key only accept that key, so losing it means every node needs a manual
  reinstall.
- **The deploy** (`deploy.sh`) reads the public half and builds it into the four
  agents (`-ldflags -X …/internal/update.SigningPublicKey=…`). It rebuilds an
  agent whose built-in key differs from the current one even without a version
  bump (`nodeagent version` prints an `update-signing-key` line). After the
  builds it runs the signer, which writes `<webroot>/downloads/node-signatures.json`
  covering the agent binaries as built and the sdrtrunk/rdio hashes committed
  here. It runs on every deploy, so a new sdrtrunk/rdio pin is signed too.
- **The API** (`node-updates.ts`) folds those signatures into the manifest as a
  `sig` map, but only where the signature covers exactly the version and sha256
  being served. A stale one is left out, and a signed agent simply skips that
  update until the next deploy signs it.
- **Without a key** (a dev build, or the key file missing at deploy) agents are
  built unsigned and behave as before: sha256 only. The deploy prints a warning.
  Agents from before this change ignore `sig`.

Nodes only take an agent whose **version** is newer than the one they run. A
rebuild of the same version with a new key is published, but no running node
picks it up. So the first deploy after the key is created must also bump every
agent's version in `node-versions.json`, or the fleet keeps its unsigned builds
until the next bump. Nodes on older agents take that update on sha256 alone,
and every update after it is signature-checked. (Dec 16 2026: radio 0.2.48,
pager 0.1.28, adsb 0.1.20 and poll 0.1.1 were bumped for this reason.)

---

## `AkumasCoffin/sdrtrunk` — historical

Fork of `DSheirer/sdrtrunk`, the Java application that actually decodes P25.

No node runs this build. The headless control server was first written here on a
`feature/node-control` branch and then ported onto the VCE line, which is where it
lives and is built today. **That branch no longer exists on GitHub** (checked
2026-12-12). The fork now holds only `master` (2 CI commits ahead of upstream,
254 behind) and `fix/stream-previous-talkgroup-channel` (one fix commit), and
neither contains the control server or the node-runtime workflow. A local clone
may still have the old branch. The node-runtime build workflow now lives in
`sdrtrunk-vce` (below).

What the old branch carried, for reference:

**1. The headless control server** — the reason the fork existed. Upstream
SDR-Trunk is a GUI application; an agent cannot drive it. Added:

```
src/main/java/io/github/dsheirer/control/ControlServer.java
src/main/java/io/github/dsheirer/control/ControlWebSocketServer.java
src/main/java/io/github/dsheirer/control/EventBuffer.java
src/main/java/io/github/dsheirer/control/SpectrumStreamer.java
.github/workflows/build-node-runtime.yml
```

Plus the surrounding work needed to make SDR-Trunk survive with no display and no
human: P25 tuner controls (gain, sample rate, autoppm), call and alias enrichment,
honouring requested spectrum bins up to 4096, per-tuner capabilities on
`GET /tuners`, headless first-run CPU calibration and JMBE auto-install, gating
channel start on both of those being ready, **never persisting the playlist in
headless** (the agent owns it), and stopping an `AudioPlaybackManager` NPE flood on
a box with no audio output.

**2. A theming line** — a dark mode and preset themes under User Preferences,
`ThemeManager.java`, `Theme.java`, `AppearancePreferenceEditor.java`,
`sdrtrunk_dark.css`, a GUI scale slider, and a long tail of fixes for JIDE and
Windows-look-and-feel crashes on non-Windows JDKs. Unrelated to node control; same
branch.

## `AkumasCoffin/sdrtrunk-vce` — branch `feature/node-control`

Fork of `tylerwatt12/sdrtrunk-vce`, itself a fork of SDR-Trunk with extra
features and optimisations. **28 commits ahead, 1,766 behind** its upstream `main`.

**This is the build every radio node actually runs.** Its first commit on the
branch is *"node-control: port headless control server + node-runtime build from
sdrtrunk fork"* — the control server above, moved onto the VCE line.

What the fork added beyond the port, and why each matters here:

| Change | Why AusAware needs it |
|---|---|
| `GET /activity/events` — cursor-paged feed of reception, data and page activity | **This is the source of `node_radio_events`.** `internal/activityship` polls it every ~4s. It carries the real P25 identity — system id, talkgroup, source radio, site, encryption flag — which is how a reception is recorded even when the talkgroup is encrypted and there is no audio |
| `GET /site/snapshots` — per-P25-site metadata, including active patch groups | `internal/siteship` ships it every ~60s. It is what `/api/radio/monitored-sites` and the map's repeater badges are built on |
| `GET /gps?after=<seq>` — the radio positions the decoders reported, with coordinates, plus a `gps` count block on `/status` | The activity log stores a GPS event without its coordinates. `internal/gpswatch` polls this every 15s and reports the counts and the latest positions in the agent's status frame (`status.gps`). It only watches: nothing is stored by the backend yet. Held in memory; the sequence restarts with the process |
| `monitorUplinks` on a P25 channel's decode configuration: uplink monitoring | With it on, every FDMA data channel grant also starts a channel on the **uplink** (the frequency the radios transmit on, the downlink plus the band's transmit offset), decoded as conventional P25 Phase 1. The site does not repeat what radios send on a data channel, so their packets, LRRP position reports among them, are only there. Up to 4 such channels, separate from the traffic pools; each takes a tuner when one is free and gives it back after 45 s of quiet. Set per node by `config_override.uplinkMonitor` (the "Uplink monitoring (GPS)" box in the node's Channels panel); decoded positions appear in `/gps`. Only radios in range of the node's own antenna are heard |
| `systemName` + talker `sourceAlias` on the activity feed | identity that would otherwise have to be re-derived |
| Patched-reception member talkgroups on the activity feed | a patched transmission reports which talkgroups actually carried it |
| Per-channel decode health and signal level (`syncPercent`, `signalDbfs`) | the measurement `internal/chanmgr` and `internal/decodeprobe` judge a channel on. Without it, automatic channel management has nothing to act on |
| Tuners `autoppm` action and real autoPpm readback | per-dongle crystal correction without a human |
| Self-healing channel auto-start timer, with **agent-stop suppression** | a channel the agent deliberately stopped must stay down. Without the suppression, SDR-Trunk's own 30s self-heal sweep restarts it and wins the race |
| Waiting for tuner discovery before channel auto-start | a fresh node otherwise tries to start channels before it knows what hardware it has |
| Not starting channels during a config import or reload | a config push would otherwise race the start |
| Recovering `@JsonIgnore` alias fields on import; decoupling auto-start from JMBE | an import used to silently lose alias data, and auto-start used to depend on JMBE being installed |
| Fixes: a JDBC connection leak, DMR/P25-2 timeslot state aggregation, an HTTP server left parked, a bounded site query, DB failures no longer swallowed | stability on a box nobody is watching |
| "Acquisition is not a decode failure" | a channel mid-acquisition was being scored as failing, which made the channel manager act on noise |

Node runtimes are published as release assets on the `node-runtime` tag:
`sdrtrunk-windows-amd64.zip` and `sdrtrunk-linux-amd64.zip`. They are built by
`.github/workflows/build-node-runtime.yml` on this fork (run by hand, or on a
release), which checks out `feature/node-control` and builds with a BellSoft
JDK 25 (the build targets Java 25, `build.gradle`). Building locally needs a
JDK 25 too; an older JDK on `PATH` fails the toolchain check.

One implementation detail the agent has to tolerate: the app image ships its
launcher as either `bin/sdr-trunk` or `bin/sdrtrunk-vce` (plus `.bat` on Windows),
so `internal/update` tries both in preference order.

## `AkumasCoffin/rdio-scanner` — branches `dev-beta` and `master`

Fork of `chuot/rdio-scanner`, the Go-plus-Angular scanner that stores reception
audio and serves the listening interface. Betas are built from `dev-beta`
(`6.14.6-beta.3`), releases from `master` (`6.14.6-beta.2` on the branch; the
latest tagged release is `v6.14.5`). `dev-beta` is **502 commits ahead, 1,181
behind** upstream `main`. A radio node runs it locally; there is also a central
instance.

### Why the fork is not optional

The manifest says it plainly (`node-versions.json:53`): nodes must run the **same
rdio the central instance does**, because that is where **talkgroup patches** live
(`rdioScannerPatches`, added after upstream 6.13.1), and the backend reads them
from the central instance to group patched receptions.

A patch is a set of talkgroups on one system that carry the same conversation.
When one transmission arrives once per member talkgroup — same audio, same
timestamp — only one is kept. Copies are recognised by timestamp, independent of
duplicate-detection settings, and each patch carries a **delay** for the case
where separate recorders cover the members and keep their own clocks. Members are
listed in display order and that order is the ranking: the surviving reception
files under the highest-listed talkgroup that **actually received a copy**, and
moves up if a copy later arrives on a higher one — so a talkgroup never shows
traffic it did not carry.

The live display cannot get that right first time, because the first copy is sent
on the moment it lands while the others are still in flight. So the reception goes
out at once and the display is corrected when its siblings arrive, rather than
every listener paying a delay on every patched reception. Downstreams get the
finished article instead: a forward is an upload, not a record the upstream can
revise later, so a patched reception waits out its delay before being sent on.

That last sentence is the one that matters for a node: **the node's local rdio is
an upstream, and the backend is its downstream.**

### What else the fork changed

From the fork's own `CHANGELOG.md` (6.14.1 onwards):

- **A rebuilt Search panel** — filters down the side rather than across the top,
  talkgroups grouped by system, picks shown as droppable chips; date ranges across
  several systems and talkgroups at once with presets (today, last 24 hours, this
  week, this month); results as one growing list rather than page numbers; a
  **Live** toggle that joins newly received receptions to the top of an open list,
  holding off while you are scrolled away; receptions on the same talkgroup within
  thirty seconds kept together so one exchange reads as one exchange.
- **Patches** as above, plus CSV export and import from Tools, one row per patch
  with members as a list in one cell because their order is the ranking.
- **A plugin system** — see the plugins repository below. Transcription and the
  OBS overlay moved out of the server and into plugins at 6.14.
- Bulk editing across talkgroups and units.
- Database work for a large install staying responsive: the primary key put back
  on the calls table, an index matching the order search actually asks for,
  bounded walks behind plugin-table search filters, filter options no longer
  rebuilt on every talkgroup click.
- Plugins given somewhere to draw besides the plugin manager, an admin session
  that outlives the tab it was opened in, and a way to stay off their own event
  loop.
- An **Android client** (`android/`, Kotlin and Compose) — not used by AusAware,
  but it is in the fork.
- **6.14.4**: hooks for system messages shown above the scanner display (used by
  the `system-messages` plugin below).
- **6.14.5**: plugin stylesheets load in the order the plugin gives them.
- **6.14.6 betas**: optional **auto-detected patches** (two calls on different
  talkgroups of one system with the same radio id inside the duplicate window are
  treated as one patched transmission; with it on, forwarding of calls that carry
  a radio id is delayed about two seconds), queued calls played and listed in
  the order they happened rather than the order they arrived, and configuration
  saves that only write the rows that changed.

### Auto patch detection on nodes

The preset's `options.autoDetectPatches` is on, so every radio node merges the
same radio on two talkgroups into one patched call before it is forwarded. Radio
agent 0.2.50+ writes it to rdio's `option.autoDetectPatches` row; it is the only
option the agent writes, and the rest of the preset's `options` are not applied.
The copy that arrives first keeps the call. A forwarded call lists the *other*
talkgroups in `patches`, so the backend adds the call's own before merging.
Nodes are not sent the patches declared on central.

### How a node's local rdio is wired

`internal/configapply` writes a full config straight into rdio's SQLite
database, carrying stable per-agency API keys
(`internal/keys`) and **exactly one downstream**, pointing at the agent's own
localhost relay listener. That downstream is the entire mechanism by which audio
leaves the local rdio.

`internal/rdioctl` speaks its admin API. Login exchanges the admin password for a
session token, and authenticated requests send that token in a **raw
`Authorization` header, not `Bearer <token>`** — matching
`rdio-scanner/server/command.go`.

## `AkumasCoffin/rdio-scanner-plugins` — branch `main`

**Not a fork.** An original repository, JavaScript: the official plugin repository
for the rdio-scanner fork above. Plugins are browsed and installed from the rdio
admin panel, stored alongside the server, and take effect **after a restart**.
They can be enabled and disabled without uninstalling, and uninstalling keeps
their settings and data — removing the data is a separate explicit purge.

Four plugins (versions as of 2026-12-12):

| Plugin | Version | What it does |
|---|---|---|
| **`transcripts`** | `1.0.15` | Transcribes reception audio with Whisper and shows it in the scanner. Was part of the rdio server until 6.14; renders identically. Announces transcripts to other plugins |
| **`stream`** | `0.1.4` | The OBS overlay at `/stream` — a configurable canvas of readouts, borders and the transcript, with no application chrome. Also part of the server until 6.14 |
| **`system-messages`** | `1.2.1` | System and maintenance notices shown to listeners above the scanner display, with an HTTP API for posting them. See below |
| **`hello-world`** | `1.0.0` | Reference plugin — config, a table, watching a reception, changing one, a WebSocket command, an HTTP endpoint and a frontend |

### `transcripts` is the one AusAware depends on

`plugin.json`: version `1.0.15`, `minServerVersion` `6.14.0-beta.1`. It offers
three providers — Groq, OpenAI, and **self-hosted Whisper**. The self-hosted
option is the one AusAware uses: its base URL is pointed at
`<backend>/api/whisper/v1`, permanently, and the backend's router chooses a server
per reception. See [`transcription.md`](transcription.md).

Each provider keeps its own base URL, key and model, and switching provider hides
the others rather than clearing them. Several API keys may be given separated by
commas, semicolons or newlines; they are used in rotation and one that comes back
rate-limited is set aside until its retry window passes.

Upgrading from a server with transcription built in needs nothing: existing
`calls.transcript` rows are migrated into the plugin's tables on first start,
verified by count, the plugin is installed and enabled automatically, and the old
settings — API keys included — are carried across under the plugin's own names.

Other plugins consume transcripts over the plugin bus rather than by reading the
plugin's tables, which is deliberate: the schema is the plugin's business to
change. Every transcript is published on a `transcript` topic as it becomes final,
and `has` / `get` / `transcribe` are answerable over RPC. Publishing never waits
and never reports who listened, so a subscriber cannot slow transcription down or
make it fail.

### `system-messages`

Needs rdio `6.14.4-beta.1` or later. An admin posts a message from the plugin's
Settings panel (kind **System** for what is or is not being received,
**Maintenance** for work on the server; a colour from that kind's set of five;
a title up to 80 characters; optional text, link, start and end time). Listeners
see each active message as a line above the display and can close it; an edited
message reappears. At most 20 messages can be live or scheduled at once.

Other programs can post, change and end messages over
`/api/plugin/system-messages/v1/messages`, authenticated with the plugin's **own**
API keys (created in the same panel, shown once, stored as a hash, sent as
`X-API-Key` or `Authorization: Bearer`). These are separate from rdio upload keys
in both directions. The plugin keeps two tables, `messages` and `keys`, and ships
an `openapi.json` describing the API.

Nothing in the AusAware repository posts to it today; an uptime check or the
deploy script announcing a restart are the intended callers.

### Common to all plugins

Each plugin gets its own database tables, created on install and namespaced to it.

Backend plugin code is JavaScript run in-process by an embedded interpreter — one
artifact works on every platform rdio supports, nothing to compile. Frontend code
is plain JavaScript loaded by the webapp at runtime; it is not Angular and does
not require rebuilding the webapp.

The admin panel lists **every branch** of the plugin repository, not just `main`.
Branches other than `main` may hold untested work.

## `AkumasCoffin/pagermon` — branch `master`

Fork of `pagermon/pagermon`, a multimon-ng pager message parser and viewer,
JavaScript. **5 commits ahead, 0 behind**:

- restyle the default theme to match the AusAware dark design;
- remove browser notifications, add a one-hour inactivity timeout;
- revise the client setup instructions in the README;
- (2026-12-11) alias list auto-refresh, inline editing in the alias table, and a
  bulk alias endpoint (`POST /api/capcodeBulk`);
- (2026-12-11) zero-pad short capcodes, with a database migration
  (`20261211120000_pad_short_addresses.js`) that pads the ones already stored.

The first three are cosmetic. The last two change server behaviour: an API
endpoint and how capcodes are stored. There are still **no decoding or protocol
changes** — if you need to know how Pagermon parses a page, read upstream.

This is the self-hosted Pagermon that sits on both sides of the pager path:

- the backend **polls** it for the map (`PAGERMON_URL` →
  `backends/node/src/sources/pager.ts` → `/api/pager/hits`);
- the backend **forwards into** it from pager nodes (`PAGERMON_INGEST_URL`, plus
  per-state pairs such as `PAGERMON_INGEST_URL_QLD`).

`backends/node/src/services/capcodeAliasSync.ts` additionally harvests capcode
aliases from it, falling back to feed harvest when its capcode list is
unavailable.

**Its ingest credentials never leave the server.** A pager node authenticates with
its own node token; the backend substitutes the Pagermon key when it forwards.
Never write anything that implies a node holds them.

## Changing a pinned version

1. Rebuild the release on the fork's own repository.
2. Update `version` **and** the matching `sha256` values in
   `backends/node/assets/node-versions.json`.
3. For a runtime, place the new artifact in the downloads directory. For an
   agent, the deploy builds it — but only because the version changed.
4. Commit on `dev-beta`.
5. **Stop there.** The owner deploys. Do not restart any node, and do not push an
   `update` command to the fleet yourself.

An empty sha256 disables that entry rather than shipping an unverified artifact.
Leave it empty rather than guessing.

## See also

- [`radio-node.md`](radio-node.md) — the agent that downloads and supervises
  these.
- [`transcription.md`](transcription.md) — where the `transcripts` plugin sends
  audio.
- [`../architecture.md`](../architecture.md) — the full trace from a transmission
  in the air to where it surfaces.
