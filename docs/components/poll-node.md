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
  port 443, no user info. The path must be that host's point query
  (`/api/v3/lat/<n>/lon/<n>/dist/<n>` or `/v2/point/<n>/<n>/<n>`) with no query
  string (poll-agent 0.1.2+).
- At most one request per host every 950 ms.
- Redirects are not followed. Bodies over 480 KB are refused as an error, and so
  is any answer whose encoded reply would pass 1,000,000 bytes (JSON escaping can
  grow a body far more than double: `<` becomes six bytes). So the reply always
  fits the backend's 1 MB limit on one agent message (a bigger message would
  close the whole connection).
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
- Each position is checked against the last fix the server's OWN upstreams gave
  for that aircraft (feeder and poll nodes never set the reference). A jump
  faster than 3,000 km/h (plus 5 km) is dropped, as is a record more than 20 km
  outside the circle that was asked for, or with a negative `seen_pos`. Registration and
  type are dropped and an emergency squawk needs a trusted match, as for feeder
  nodes. A node whose recent answers hold at least 20 such positions, and at
  least 20% of the ones that could be checked, is quarantined: paused for an
  hour, then probed.
- Only aircraft the server already holds can be checked this way, so an
  aircraft first seen in a poll node's answer is held, not shown, until another
  source has it too: the server's own upstreams or feeder nodes, or a second
  poll node within 5 minutes (`confirmedNewHex` in `sources/adsb.ts`). The
  direct upstreams cover every circle, so a real aircraft shows a pass or two
  later; a lone tampered node can't add made-up aircraft or seed a hex so
  later real positions look implausible. Two nodes run by the same person can
  NOT vouch for each other (the second node must have a different owner). One
  exception: while none of the server's own
  upstreams has answered for 3 minutes (refused or rate limited) poll nodes
  are the only source and new aircraft are taken from a single node again.
  The waiting list is capped at 20,000 entries, oldest dropped first. Only `feeder:poller` holders can run a poll node. That
  is its own role, separate from the RF Node role (`feeder:rf`), because a
  poll node has no radio. Migration 155 gave it to every former
  `feeder:adsb` holder.
- The public snapshot (`/api/adsb/aircraft` `upstreams`) lists all poll nodes
  as one `poll_nodes` entry, so no volunteer's node is named publicly.

## Setup

Create the node on `feeder.html` (kind "Poller (no radio)"). It needs a state
and council area like the other kinds. Installers:

- Linux x64 and arm64: a bash installer that downloads
  `nodeagent-poll-linux-<arch>`, checks its `.sha256`, and runs it as the
  unprivileged `nswpsn-poll` user under a hardened systemd unit,
  `nswpsn-poll-node.service`.
- Windows x64: a PowerShell installer that downloads
  `nodeagent-poll-windows-amd64.exe`, checks its `.sha256` and installs the
  `nswpsn-poll-node` service.

A poll node has its own service name, user and folders (`/opt`, `/etc` and
`/var/lib/nswpsn-poll-node` on Linux; `AusAware Poll Node` under Program Files
and ProgramData on Windows). The radio, pager and ADS-B agents all use
`nswpsn-node`, so a poll node can run beside one of them on the same machine
without replacing it or taking its install id.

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
