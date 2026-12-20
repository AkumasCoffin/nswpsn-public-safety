# Aircraft (ADS-B) feeder node — `feeder-nodes/aircraft-node`

**Entry point: `feeder-nodes/aircraft-node/cmd/nodeagent/main.go`.**

Go 1.26, module `github.com/AkumasCoffin/nswpsn-node/aircraft-node`. A separate
Go module with its own `go.mod` — build it from its own directory.

What it decodes: **ADS-B Mode S at 1090 MHz**, via a supervised `dump1090`
decoder. It reads the decoder's JSON output files rather than a network socket.

**Install `dump1090-fa`.** That is the default and the preferred build —
`dump1090_bin: "dump1090-fa"` in `feeder-nodes/aircraft-node/agent.example.yaml:51`,
and the installer sets it up. `dump1090-mutability` speaks the same
`--write-json` contract and works too (`agent.example.yaml:44-45`). This doc
says "`dump1090`" generically where either will do, and names `dump1090-fa`
where the exact binary matters.

Read [`../../OPERATING-RULES.md`](../../OPERATING-RULES.md) before changing anything here.

---

## Why it exists when public aggregators already have ADS-B

AusAware already polls the free aggregators (adsb.fi in rotation, adsb.lol
paced to its daily quota, airplanes.live and adsb.one only if listed in
`ADSB_UPSTREAMS`), plus FlyItalyADSB when `FLYITALY_ADSB_KEY` is set
(`backends/node/src/sources/adsb.ts`; see docs/architecture.md, Path 4). The
node fleet is a different thing: its own hardware, several times fresher than
the aggregators' roughly 20-30s effective cadence, and with coverage and range
statistics AusAware owns.

Both exist side by side. Do not conflate them — `/api/adsb/aircraft` is the
aggregator fan-out; the node path is `/api/node-ingest/adsb-upload` and the
`services/nodes/adsb*.ts` family.

## What it is

```
   antenna ─► RTL-SDR ─► dump1090-fa  (--write-json <dir>)
                               │
                   aircraft.json + stats.json, rewritten ~1×/s
                               │
                internal/decoderjson reads both files
                               │
                  snapshot loop, every 2 seconds
                               │
                internal/queue  (disk FIFO, 90s age bound)
                               │
                               ▼
                POST /api/node-ingest/adsb-upload
                               │
            services/nodes/adsb*.ts — per-node stats, coverage
            folds, range, tracks, daily counters
```

Like the pager agent and unlike the radio agent, it **manages no external
installs**: the decoder is a system package, so the agent only ever self-updates
its own binary.

`cmd/nodeagent/aircraftmgr.go` owns the receiver — the supervised child, the
adaptive gain loop, and the snapshots. It is the counterpart of the pager agent's
`readerManager` and plays the same three roles (config applier, status provider,
stats provider), so the shared WebSocket client needs no knowledge of which kind
of node it is running on.

## Build and run

```bash
cd feeder-nodes/aircraft-node
go build ./cmd/nodeagent
go test ./...
```

```
nodeagent [--config <path>] <run|version|install|uninstall|start|stop>
```

OS service integration via `github.com/kardianos/service`, service name
**`nswpsn-node`** — shared with the other agents, which is fine because an
aircraft node runs on its own machine.

Configuration is YAML (`internal/agentcfg`); `agent.example.yaml` is the
template.

**Linux only**, because of the `dump1090` stack. `deploy.sh` builds
`linux-amd64` and `linux-arm64` — the arm64 build is for a Raspberry Pi.

## Enrolment

Identical to the other agents: the installer writes a single-use enrolment code
and an empty token, `internal/enrol` trades it at `POST /api/node-enrol` on first
run, and every later request carries `X-Node-Token` + `X-Node-Install` with
`User-Agent: NSWPSN-NodeAgent/<version>`.

**An exact antenna position is mandatory for this node kind.** Without lat/lon
`dump1090` reports no range statistics at all and cannot decode surface
positions, which is why the backend makes the map pin required here and optional
elsewhere.

## The decoder

`internal/decoder` renders a small `dump1090` launch script into the agent's own
data directory and supervises `bash <script>`, mirroring the pager agent's
`reader.sh` pattern. The supervised child is named **`dump1090`** — the staff UI
keys its restart button on that exact string.

The script path is unique to this agent, and that is what makes `KillStale` safe
at startup: matching a bare `dump1090` would kill a decoder the operator is
running for their own purposes.

Everything interpolated into the script is validated first. The values arrive
from a server config push, so numbers are rendered from parsed floats and never
from the received text — a launcher that pastes remote strings into a shell
command is the kind of thing that becomes a problem later.

Swapping the decoder waits **1500 ms** after the kill before starting the
replacement, so the USB device is released first. Without the settle the new
process hits `usb_claim_interface error` and crash-loops — the same rationale as
the pager agent's reader swap.

## Why JSON files, not the SBS socket

`internal/decoderjson` reads the two files `dump1090 --write-json <dir>` rewrites
about once a second:

- `aircraft.json` — every aircraft currently tracked;
- `stats.json` — decoder counters over several time windows.

This is the same contract `tar1090` and `graphs1090` consume, and it was chosen
over the SBS-1 network output on port 30003 deliberately. SBS delivers a stream of
partial messages a client has to reassemble into aircraft state itself, and
carries neither category nor signal strength. `aircraft.json` **is** the assembled
state, already deduplicated and aged by the decoder that owns the radio.

It also means **the decoder needs no network stack at all**: no `--net`, no
listening sockets, nothing to firewall. There is a test asserting no `--net`,
`--net-only` or `--net-bind-address` flag creeps back in
(`internal/decoder/decoder_test.go`), with the reason written into the test.

Both files are written to a temp name and renamed into place, so a reader never
sees a half-written file — but it *can* see `ENOENT` while the decoder is
starting, which callers treat as "not ready", never as an error.

It can also see a file the decoder has **stopped** writing, and that one is worse,
because it parses perfectly. A decoder that is stopped, disabled or crash-looping
leaves its last `aircraft.json` and `stats.json` behind and nothing inside them
says so: `now` and the window bounds freeze, and every aircraft the receiver last
saw still reads as present. Re-reading them means uploading the same aircraft with
a fresh timestamp every cycle, so the last traffic a dead receiver heard stays
pinned to the public map and is refreshed for as long as the decoder is down —
while the coverage figures, the daily counters and the heartbeat's aircraft count
all report a dead receiver as a healthy one, and the gain loop walks gain down on
the frozen numbers.

So `internal/decoderjson` judges freshness on the file's **modification time** —
asked of the file rather than read out of it, so the rule holds for both supported
decoders and for whatever a future one chooses to put in its JSON — and returns
`ErrStale` once a file is older than `MaxStaleness`, **10 seconds**. The agent runs
dump1090 with `--write-json-every 1`, so ten seconds is two whole upload intervals
of slack: long enough to ride out a slow filesystem or a scheduler hiccup, short
enough that a stopped decoder stops producing map pins almost immediately.

`ErrStale` **wraps `ErrNotReady`**, because that is what it means to a caller:
there is no current decoder output to use. Every existing quiet "not ready" path
therefore covers it with no change, and the snapshot loop — which does want to say
so differently — tests for `ErrStale` first (`cmd/nodeagent/snapshot.go:270-274`).

## Snapshots

The loop in `cmd/nodeagent/snapshot.go` reads what the decoder can currently see,
queues it, and keeps the heartbeat figures current.

**Every upload supersedes the previous one.** A snapshot is a complete restatement
of this receiver's view, not a delta — which is what lets the queue drop stale
entries on age alone, with no reconciliation.

`snapshotInterval` is **2 seconds** (5 seconds before agent 0.1.16), and the
number is chosen against three constraints at once:

- several times fresher than the public aggregators' ~15-20s effective cadence,
  which is much of the point of running the hardware. The public map polls
  `/api/v1/adsb/aircraft?recent=15` and `/api/v1/adsb/trails?recent=15` every 3s
  and moves the aircraft a receiver hears, so this interval is what sets how far
  behind the real aircraft their markers sit;
- well inside the queue's **90s age bound**, so a network blip of ~45 snapshots
  still drains rather than expiring;
- 30 uploads a minute, under the server's 45-per-minute limiter.

The decoder is read every second either way (`sampleInterval`), and the points
between uploads ride along in each snapshot, so the interval changes how soon a
position arrives, not how many there are. The per-day `snapshots` and
`positions` counters do count per upload, so they run about 2.5× higher from
0.1.16 on.

### What each aircraft carries

Up to 0.1.16 an uploaded aircraft was its position and little else: `hex`,
`flight`, `lat`, `lon`, `alt_baro`, `gs`, `track`, `squawk`, `emergency`,
`category`, `seen_pos`, and the positions seen between uploads. From **0.1.17**
it also carries whatever the decoder holds of: `alt_geom`, `baro_rate`,
`geom_rate`, `ias`, `tas`, `mach`, `true_heading`, `mag_heading`, `roll`,
`nav_altitude_mcp`, `nav_altitude_fms`, `nav_heading`, `nav_qnh`, `nav_modes`,
`nic`, `nac_p`, `sil`, `rc`, `version`, `rssi`, `messages`, and `type`.

- Each is omitted when the decoder has no value. Most aircraft send only some.
- `type` says how the position was obtained, in readsb's words. dump1090-fa has
  no such field, so the agent works it out: `mlat` when `lat` is listed in the
  record's `mlat` array, `tisb_icao`/`tisb_other` likewise, else `adsb_icao`.
- The backend range-checks every value (`detailOf` in `sources/adsb.ts`) and
  drops what no aircraft could report. It also checks aircraft one at a time,
  drops any more than 800 km from the receiver's pin, and accepts bodies up to
  512 KB (`api/node-ingest.ts`).
- None of it is stored. It is on the live aircraft only
  (`/api/v1/adsb/aircraft?detail=1` or `?hex=`).

## Adaptive gain

`internal/autogain` adapts gain to the site. There is no single correct gain for
ADS-B: the right value depends on the antenna, the feedline loss, and what else
is radiating nearby.

The loop watches the share of messages arriving **strong** — loud enough that the
front end is being over-driven — and walks gain down when there are too many, up
when there are too few.

| Constant | Value | Meaning |
|---|---|---|
| `StrongHigh` | 0.10 | above this share, the front end is over-driven: gain down |
| `StrongLow` | 0.02 | below this, there is headroom to hear further: gain up |

The gap between the two is a hysteresis band — inside it nothing happens, which
is what stops the loop oscillating around a threshold. The loop is deliberately
**asymmetric**, reacting sooner to overload than to quiet, because overload is the
more damaging failure: a saturated front end loses distant aircraft entirely,
while slightly low gain merely trims the fringe.

This is **not** the dongle's hardware AGC (`--gain -10`). That responds to total
band energy on millisecond timescales, which for short bursty 1090 transmissions
means it rides down on interference and misses the packets that matter. Every
serious ADS-B setup uses a fixed gain; the question is only which one, and this
answers it per site.

From `dump1090`'s point of view gain is **always fixed** — the agent supplies a
concrete value on every restart, so the adaptation lives in the agent, not in the
decoder. Each change restarts the decoder (about 2s of lost reception plus a USB
settle), so the loop runs on a multi-minute cadence and logs every step. Cheap to
get right slowly; expensive to thrash.

Since adsb-agent 0.1.21 each move is saved to `autogain.json` in the data dir, so
a restart or self-update resumes at the last gain instead of searching down from
maximum again. Switching gain to a fixed value deletes it. A config push or gain
move that lands while **Recheck SDR** is measuring the ppm waits for the rescan,
which relaunches with the newest config. A pushed ppm is held to +/-100 and an
impossible antenna position (outside +/-90, +/-180) is ignored.

## Crystal correction

`internal/sdrppm` measures the dongle's crystal error by running `rtl_test` and
reading its cumulative figure. A cheap RTL dongle's oscillator is typically tens
of ppm off its nominal 28.8 MHz and drifts further as the board warms up; at
1090 MHz, 30 ppm is a meaningful offset.

**Waiting for the reading to settle is the whole job.** `rtl_test` prints a
cumulative figure every ten seconds and its own banner says to "press ^C after a
few minutes" — early readings are dominated by USB transfer jitter and startup
transients. An earlier version ran for twenty seconds and took the last line,
which is one or two readings of noise: one node measured −1, 28, −94 and 10 ppm
on four consecutive boots of the same dongle, and −94 ppm is about 102 kHz at
1090 MHz. Applying it would have been far worse than no correction.

So a reading is accepted only once consecutive ones agree, and the run stops as
soon as they do — about thirty seconds on a healthy dongle rather than the full
budget. A dongle that never settles yields an error, and the caller keeps its
previous correction or runs without one.

A **staff-pushed ppm always wins.** The measurement is used only when the backend
has not pushed an explicit value: someone who typed a number meant it.

## The control WebSocket

`internal/wsclient` holds a persistent outbound connection to
`/api/node-ws/agent`: `hello` on connect, a status heartbeat every **15s**,
answers to `cmd` frames, **applies pushed decoder config**, and a ping every
**30s** because Cloudflare Tunnel kills an idle WebSocket at around 100s.
Reconnects with backoff.

Envelope: `{ "t": type, "id"?: correlation, "data"?: payload }`
(`internal/protocol`).

## Self-update

`internal/update` fetches the manifest. No managed external components, so only
the `agent` component — its own binary. `/api/node-updates/manifest` is
kind-aware: an ADS-B node is served the `adsb-agent` entry from
`backends/node/assets/node-versions.json` *as* its `agent` component. Download to
`.pending`, sha256-verify, self-replace, restart. An empty URL or sha256 means
"nothing to do".

**A change to this agent's Go code does not reach any node until
`adsb-agent.version` is bumped in that manifest** — `node-versions.json` says so
in its own comment, because `deploy.sh` skips the Go rebuild when the built
binary already reports the manifest version.

That bump is **also sufficient on its own**. It is what makes the deploy
cross-build the binary into `<webroot>/downloads`, and the backend fills the
entry's sha256 at serve time by hashing whatever is in that directory — so the
empty digests committed in the manifest are never the values an ADS-B node is
served, and a node on an older version fetches, verifies and self-replaces on its
next check. Treat the bump as a deploy to the live fleet. Details:
[`forked-runtimes.md`](forked-runtimes.md#how-a-version-bump-reaches-a-running-node).

## What the backend does with it

`backends/node/src/services/nodes/adsb*.ts`:

| Module | Keeps |
|---|---|
| `adsbNodeStore.ts` | per-node receptions, snapshot range, daily counters (flushed every minute) |
| `adsbCoverage.ts` | coverage folds |
| `adsbSeries.ts` | time series for the staff graphs |
| `adsbNodeView.ts` | the staff-facing shape, including the lightcone in the track responses |
| `adsbLightcone.ts` | the 3D coverage "lightcone" per node (migration `142`), using the node's `antenna_height_m` |
| `adsbTerrain.ts` | terrain line-of-sight for the lightcone |
| `nodeTrackArchive.ts` | archived tracks |

The daily-counter flush is **awaited** at shutdown, so the partial minute is
written out rather than discarded on every restart.

Receiver identity and location are **role-gated** (`/api/adsb/receivers`). The
public surface never reveals which receivers exist or where they are. A node's
source id in the public aircraft list is opaque, `node:` plus the first 8 hex
of its id, never its name. The antenna pin must be inside Australia
(`inAuBbox`), at creation and on every location change.

A feeder node's aircraft are **not trusted outright** (`sources/adsb.ts`):

- `vetFeederRecords` drops a node's registration and type (those come only from
  the server's own upstreams), caps the callsign at 8 characters, and keeps an
  emergency squawk only if a trusted source showed the same squawk recently.
- A node position more than 3,000 km/h away from the last fix the server's own
  upstreams gave for that hex (within 15 minutes) is dropped. Node records never
  become the reference other nodes are checked against.
- Node trails must stay inside Australia and be reachable at 3,000 km/h, and a
  node can only start 300 new trace hexes a minute.
- Negative `seen_pos` is clamped to 0, so it can no longer win the freshest-fix
  merge.

## Internal packages

| Package | Does |
|---|---|
| `agentcfg` | loads, defaults and persists the YAML config |
| `autogain` | adapts receiver gain to the site |
| `decoder` | renders the `dump1090` launch script |
| `decoderjson` | reads `aircraft.json` / `stats.json` |
| `enrol` | single-use code → node token |
| `protocol` | the JSON WebSocket envelope |
| `queue` | disk-backed bounded FIFO, 90s age bound |
| `sdrppm` | measures crystal error |
| `supervise` | child-process supervision, stale-process reaping |
| `update` | manifest fetch and self-update |
| `version` | build version, set with `-ldflags -X …/version.Version` |
| `wsclient` | the persistent control WebSocket |

## Honest limits

- A receiver hears what its antenna hears. 1090 MHz is line-of-sight, so range is
  mostly a question of height and horizon.
- An exact antenna position is mandatory, not optional.
- Linux only.
- `dump1090-fa` must already be installed — the agent does not install it.
- Gain adaptation costs about 2s of reception per step, so it moves slowly by
  design.

## See also

- [`../architecture.md`](../architecture.md) — the ADS-B layer, and why it is two
  things.
- [`backend.md`](backend.md) — `api/node-ingest.ts`, `sources/adsb.ts` and the
  `services/nodes/adsb*.ts` family.
