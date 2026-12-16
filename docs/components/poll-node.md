# Poll node

A poll node is a small agent on a volunteer's machine, on a different home
connection from the server, that fetches aircraft positions from a free
ADS-B aggregator when the server asks. It has no radio and decodes nothing.

Code: `feeder-nodes/poll-node` (Go). Server side:
`backends/node/src/services/nodes/pollNodes.ts` and the poll node upstreams in
`backends/node/src/sources/adsb.ts`.

## Why

The free aggregators limit each IP address (adsb.fi: one request a second;
adsb.lol: 500 a day). The server on its own can only refresh each of the 28
250 nm circles as fast as its one IP allows. Every poll node is another IP
with its own allowance, so the server deals some of each sweep's circles to
the nodes and the map gets positions more often.

## How a poll works

1. `sources/adsb.ts` builds the sweep. Each connected poll node that is
   switched on is one more rotation upstream (`poll:<nodeId>`), dealt circles
   exactly like the server's own adsb.fi, 1.1 s apart, with the same health
   rules (a refusal pauses it for an hour, a 429 pauses it and halves its
   share, repeated failures pause it for 2 minutes).
2. For each circle the server sends the node `poll { url, timeoutMs }` over the
   node WebSocket with a fresh envelope id.
3. The node makes that one GET and answers `pollResult { status, body,
   retryAfter, rateLimitReset, fetchMs, error, refused }` with the same id.
4. The server parses the raw body itself and runs it through the same
   normaliser as its own fetches. Positions are credited to adsb.fi.

The server decides when every request happens. Nodes never poll on their own
and never retry, so no clock on the node is used for scheduling and no time
server is needed. Positions are timed by the upstream's own clock
(`seen_pos`, `now`).

## Safety limits in the agent

`internal/poller` refuses any request that breaks these, whatever the server
asks:

- Host must be `opendata.adsb.fi` or `api.adsb.lol` (compiled in), `https`,
  port 443, no user info.
- At most one request per host every 950 ms.
- Redirects are not followed. Bodies over 8 MB are cut off as an error.
- Timeout is clamped to 1 to 15 s.
- Starts switched off. It only polls while the node's capture and feed
  switches are both on.

## Trust checks on the server

A node is a volunteer's machine, so its answers are checked, not trusted:

- An answer is only accepted from the node that was asked
  (`resolvePoll`). Late or unknown ids are dropped.
- Reply fields are type-checked and size-capped.
- An answer whose `now` is more than 30 s from the server's clock is
  discarded.
- Each position is checked against what the server already holds for that
  aircraft. A jump faster than 3,000 km/h (plus 5 km) is dropped. A node whose
  recent answers hold at least 3 such positions, and at least 20% of the ones
  that could be checked, is quarantined: paused for an hour, then probed.
- The public snapshot (`/api/adsb/aircraft` `upstreams`) lists all poll nodes
  as one `poll_nodes` entry, so no volunteer's node is named publicly.

## Setup

Create the node on `feeder.html` (kind "Poller (no radio)"). It needs a state
and council area like the other kinds. Installers:

- Linux x64 and arm64: a bash installer that downloads
  `nodeagent-poll-linux-<arch>`, checks its `.sha256`, and runs it as the
  unprivileged `nswpsn-node` user under a hardened systemd unit.
- Windows x64: a PowerShell installer that downloads
  `nodeagent-poll-windows-amd64.exe`, checks its `.sha256` and installs the
  service.

The deploy (`backends/node/scripts/deploy.sh`) cross-builds the three
binaries into `<webroot>/downloads`. Updates come through the manifest entry
`poll-agent`, served to a poll node as its `agent` component, signed like the
other agents.

## Switches

- `POLL_NODES_DISABLED=true` in the backend `.env` stops the server dealing
  any circles to poll nodes. Nodes stay connected.
- A node's capture or feed switch off stops that node polling.

## Status

The agent reports `components.poller` (`running` or `disabled`) and the
counters `pollsOk`, `pollsFailed`, `pollsRefused`, `pollLastError`, all since
the agent started. `feeder.html` and `staff.html` show them on the node card.
