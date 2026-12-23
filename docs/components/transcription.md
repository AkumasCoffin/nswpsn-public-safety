# Transcription tier — the Whisper router and its two servers

**Entry point: `backends/node/src/services/whisperRouter.ts`,** with the HTTP
surface in `backends/node/src/api/whisper.ts`.

Radio reception audio is transcribed by faster-whisper. There are **two whisper
servers** and rdio-scanner's transcripts plugin accepts exactly **one** base URL,
so something has to choose between them per reception. That something is this
router, inside the backend.

Read [`../../OPERATING-RULES.md`](../../OPERATING-RULES.md) before changing anything here.

---

## The shape of it

```
   central rdio-scanner
   (transcripts plugin, provider = "Whisper (self-hosted)")
            │
            │  POST <backend>/api/whisper/v1/audio/transcriptions
            ▼
   api/whisper.ts  ──►  services/whisperRouter.ts
                              │
                 ┌────────────┴────────────┐
                 ▼                         ▼
          pc  (preferred)            vm  (always on)
     up only while nobody            the safety net
       is using the machine
```

**Neither whisper server's source is in this repository.** They are external
hosts. The code refers to `whisper_openai_server.py` (the server) and
`whisper_watch.ps1` (the PC's idle watcher), which live on those machines.

A note on where that description comes from, so you know which half to trust.
Everything about the *router* — the preference order, the health probe, the
draining protocol, the quarantine — is read out of
`backends/node/src/services/whisperRouter.ts` and is checkable here. The
characterisation of the **two machines** as "a preferred PC that is up only when
idle" and "an always-on VM safety net" comes from that file's own comments and
from the example `WHISPER_BACKENDS` value, **not** from reading the deployed
environment variable. What is actually configured on the live host is whatever
`WHISPER_BACKENDS` says there; the router does not care how many backends there
are or what they are called.

The router lives inside the backend rather than being its own service because
everything is on one LAN, so the extra hop costs nothing on the network and one
fewer supervised process is worth more than the isolation. The cost that buys is
real and worth knowing: **a backend restart now interrupts transcription**, which
is why the deploy passes `--kill-timeout 30000` and `shutdown()` in
`src/index.ts` lets in-flight requests finish.

## Why the router exists at all

rdio's transcripts plugin takes one base URL. Point it at
`<backend>/api/whisper/v1` once and it never needs reconfiguring again,
whichever server happens to be up.

## Configuration

```
WHISPER_BACKENDS=pc=http://10.1.0.50:8000,vm=http://10.1.0.118:8000
WHISPER_ADMIN_TOKEN=<openssl rand -hex 32>
```

`"name=url,name=url"`, and **order is preference**: the first healthy,
non-draining, non-quarantined backend with a free slot takes the reception. Fast
one first, dependable one last. If that request fails outright the next backend
gets it.

A URL may carry an optional `@N` concurrency ceiling — `pc=http://x:8000@2`. The
`@N` is matched at the **end** only, so it cannot eat an `@` inside credentials.
Omitting it is preferred: the backend then follows whatever it reports as its own
`num_workers`, which keeps one source of truth, on the box.

**Not configured is not an error.** With `WHISPER_BACKENDS` unset, the whole
feature is off and `/api/whisper/status` answers 200 with `configured: false`, so
the staff panel hides its card rather than showing a failure for something nobody
turned on.

## Endpoints

| Route | Caller |
|---|---|
| `POST /api/whisper/v1/audio/transcriptions` | rdio's transcripts plugin |
| `GET /api/whisper/v1/models` | rdio's probe — answered locally |
| `GET /api/whisper/status` | the staff panel, and the PC's watcher |
| `POST /api/whisper/drain` | the PC's watcher, before a stop |
| `GET /api/whisper/history` | the staff throughput dashboard |

### Authentication is two different things here, on purpose

- **The transcription path keeps the ordinary site API key gate.** rdio has no
  login, but it does have an API key field for its whisper provider, so
  `NSWPSN_API_KEY` goes in there and no new secret has to exist. This route is
  deliberately **not** in the public-endpoint list — it is the one that spends GPU
  time. Passing the gate is not enough on its own: `/api/whisper/v1/*` accepts
  **only** the static `NSWPSN_API_KEY` (`authClass` `static`). A browser session
  token, a signed-in user's JWT or a named API key gets 403, because the first
  two are open to anyone (a session token is minted for any client that sends
  the site's Origin header) and the route is on the public API host. The audio
  body is cut off at 25 MB while it streams in, with or without a
  `Content-Length`.
- **`/status` and `/drain` are public to that gate**, because the PC's watcher is
  a headless script with no session and no reason to hold the site key. They
  verify their own credential instead: the panel authenticates as a user with a
  role, the watcher carries `WHISPER_ADMIN_TOKEN` in `X-Whisper-Token`. Either is
  accepted for status; **drain takes the token only**, because it is a machine
  action.

A request body is capped at 25 MB — a sanity ceiling, not a working limit. rdio
sends a few seconds of narrowband audio.

## Health

The probe is `GET /v1/models` on each backend, every **5 seconds**, with a
**3 second** timeout.

That is the right probe precisely because `whisper_openai_server.py` **loads its
model at import, before uvicorn binds**. A backend that answers at all has a
model in memory and is genuinely ready, so there is no warm-up state to guess
about.

`FAIL_THRESHOLD = 2` consecutive probe failures before a backend is taken out. One
is too eager — a single dropped packet would flap the whole feed to the other
server.

The probe also pulls the server's own `GET /v1/stats`, which reports model,
device, compute type, `waiting`, `active`, totals, average and p95, uptime and
`num_workers`. `waiting` is the reason that matters: a reception queued *inside*
whisper looks in-flight to this router, so queue depth — the "is this server
keeping up" signal — is structurally unknowable from here. The server has to say.

Each backend tracks `stateSince`, when `healthy` last flipped, because a backend
flapping every 90 seconds otherwise looks identical to a steady one.

## Quarantine — the failure the probe cannot see

Measured on this deployment: a whisper whose CUDA libraries were missing **loaded
its model, answered `/v1/models`, and 500'd every single transcription**. It
stayed "healthy", stayed preferred, and taxed every reception with a failed
attempt before the retry landed on the other server.

So consecutive *transcription* failures are counted separately:
`WORK_FAIL_THRESHOLD = 3` failures quarantines a backend for
`QUARANTINE_MS = 60_000`.

Quarantine is **deliberately not folded into `healthy`**: `probe()` marks a
backend healthy on every good probe, so a quarantine expressed that way would be
undone within 5 seconds by the very check that cannot see the problem. It is
time-boxed rather than permanent because the fault is usually fixed by a restart,
and the first reception after expiry is the re-test.

## Concurrency

A backend's ceiling comes from its own reported `num_workers`, overridden by an
explicit `@N`, falling back to `DEFAULT_MAX_IN_FLIGHT = 2`.

The default is deliberately small. Over-committing is the failure this whole
mechanism exists to prevent, and a backend that can take more will say so on its
next 5 second probe — whereas guessing high re-creates the
queue-inside-whisper problem for the seconds before the first probe lands.

When every slot is taken, a reception **queues rather than being shed**, for up to
`SLOT_WAIT_MS = 120_000`. That tradeoff is explicit: a dropped transcript is gone
for good, and a reception that waits is only slow. The wait is bounded so a total
stall surfaces as an error instead of holding rdio's connection open
indefinitely.

A single transcription may take up to `REQUEST_TIMEOUT_MS = 180_000`. Generous on
purpose — a long reception on a busy CPU backend is slow, and cutting it off loses
that transcript for good. An honest one measured on this deployment took 16.9s.

`RELAY_TIMEOUT_MS` (default 30s, `src/config.ts`) is the separate ceiling on
outbound relays generally. It exists because relays used to run with no deadline
at all, so a stalled upstream held *our* inbound request — and the sender's
connection — for as long as the socket stayed open. Measured once: four transcript
pushes held 70s, 57s, 47s and 40s before the far end dropped them all together.

## Draining — what makes the PC safe to stop

The PC can only run whisper while nobody is using it, so something has to stop the
service when its owner comes back.

**Killing whisper mid-transcription loses that reception's transcript, and rdio
does not come back for it.** So the stop sequence is:

1. the watcher (`whisper_watch.ps1`) calls `POST /api/whisper/drain` with
   `X-Whisper-Token`;
2. the router sets `draining` on that backend — *finish what you have, take
   nothing new*;
3. the watcher polls `/api/whisper/status` until `inFlight` reaches 0;
4. only then does it stop the service.

A draining backend is skipped for new work but is not unhealthy. The distinction
matters: unhealthy is a fault, draining is a plan.

The watcher identifies itself with `X-Client-Type: whisper-node`, so the backend's
request log tags it `[whisper-node]`. Without the header its
`Invoke-RestMethod` user agent reads as a browser, and its status polls
masqueraded as dashboard traffic (`src/server.ts:128` — the classifier comment,
with the `whisper-node` branch at `:145` and `:153`).

## Durable statistics

`backends/node/src/services/whisperStats.ts` writes `whisper_hourly`
(migration 098) — one row per (hour, backend), incremented **per attempt**, not
per reception. A reception that fails on the PC and succeeds on the VM writes a
failure row for `pc` and a success row for `vm`; one that no backend could take
writes to the reserved backend name `none`.

`ms` is recorded only for a successful attempt. Failed-attempt latency is mostly
timeouts and would poison the average.

Recording is fire-and-forget. Transcription volume is a few receptions a minute,
so a direct upsert per attempt is cheap, and a statistics failure must never fail
or even delay the transcription itself.

The router's own counters are in memory and reset on restart; `whisper_hourly` is
the persistent record the staff dashboard graphs, via `/api/whisper/history`.

## What becomes of a transcript

The transcript is stored by **rdio's `transcripts` plugin**, in the central
rdio-scanner's database — not by AusAware. The backend reads that database
**read-only** (`RDIO_DATABASE_URL`, `src/services/rdio.ts`) for:

- `/api/rdio/calls/:id` — one reception by id, with system, talkgroup and unit
  labels resolved (`src/api/transcripts.ts:164`). **No page in this repo calls
  it.** It is not public-exempt — `requireApiKey` does gate it — but it
  declares no scope, so the credentials that pass are a browser session token,
  a Supabase JWT or the static server key, not a named API key. A session
  token is minted for any visitor to a first-party page, so in practice anyone
  with a browser on the site can call this route with a numeric id. It 503s unless `RDIO_DATABASE_URL` is set. **That is
  intended:** the central rdio hides no talkgroups from its public scanner
  (confirmed by nox, Dec 2026), so this route exposes nothing the scanner does
  not. If central ever starts hiding talkgroups, this route must filter them
  out before it serves a reception;
- the **hourly summaries** (`src/services/llm.ts`, Gemini, prompt in
  `backends/prompts/rdio_hourly.txt`), surfaced at `/api/summaries/latest` and
  shown on `/live` and in the bot's `/summary`;
- `src/services/alerts/transcriptAlerts.ts` — per-user keyword alerts over
  ntfy, below. Off unless `TRANSCRIPT_ALERTS_ENABLED=true`.

**Never add a write path against that database.**

### Transcript search was removed

`/api/rdio/transcripts/search` is **gone** (2026-09). Its browse mode ran an
unbounded `COUNT(*)` plus a leading-wildcard `ILIKE` over the whole
calls-joined-transcripts set, every 30 seconds per open staff tab — which blew the
rdio pool's 30 second statement timeout and starved its five connections.

The staff Transcripts view is now a whisper **throughput dashboard**
(`/api/whisper/history`) that never touches the rdio database, and the Discord
bot's `/ts` command was retired with it. Do not reinstate either without solving
the query first.

## Per-user transcript alerts

Replaced the single-topic burst notifier (`rdioIncidentAlerts.ts`, removed with
its `ntfy_incident_cooldown` table left in place, unused). Each subscriber gets
their own ntfy login and topic and chooses what they hear about.

**Who.** Role `alerts:ntfy` (or owner), granted on the staff page like any other
role. The page is `/alerts` (`alerts.html`), linked from the avatar dropdown.
Staff (owner, staff) curate the shared lists on the staff page's Alerts tab.

**ntfy.** Self-hosted, with `auth-default-access: deny-all`. `NTFY_TOKEN` must
belong to an ntfy user with the **admin** role: the backend uses it to create a
regular ntfy user per subscriber (`POST /v1/users`, add-only, so a name clash
can never re-password someone else's login), grant that user read-only
access to one random topic (`POST /v1/users/access`), and publish. Needs ntfy
2.11 or later (production runs 2.24). The subscriber's password is shown once
and never stored; "New password" sets another. Removing alerts deletes the ntfy
user.

**Matching** (`src/services/alerts/matcher.ts`), all in memory:

- cleanup: lowercase, punctuation out, number words to digits, `vs` to
  `versus`, spelt-out letters joined (`A F A` → `afa`);
- abbreviations: staff-curated groups of equivalent terms (`alert_vocab`). Any
  term expands to its whole group, both ways; a keyword can be marked exact;
- phrases match with up to two extra words between their words;
- words of seven or more letters tolerate one wrong, missing, extra or swapped
  letter; shorter words and codes must be exact;
- a hit with a negator in the three words before it does not count
  (`no persons trapped`); a cancel phrase anywhere in the transcript
  (`false alarm`) cancels all its hits. Both lists are staff-editable;
- Whisper filler (`thanks for watching`, one looped word) never matches.

**The loop** (`src/services/alerts/transcriptAlerts.ts`) runs every
`ALERTS_POLL_SECS` (15). Each tick is one bounded read of the last
`ALERTS_WINDOW_MIN` (10) minutes of transcribed receptions, the same shape the
burst notifier ran; nothing is searched in SQL. Per subscriber:

- only their talkgroups count (TGIDs, from the node talkgroup catalog;
  encrypted ones are not offered); none picked means all;
- mode `any` pushes on the first match; `spike` only while the talkgroup is
  busier than usual: at least `ALERTS_SPIKE_MIN` (4) receptions in the last
  `ALERTS_SPIKE_WINDOW_MIN` (5) minutes and at least `ALERTS_SPIKE_RATIO` (3)
  times its usual rate for that window. The usual rate is learnt in memory from
  the receptions the loop already reads, over `ALERTS_SPIKE_BASELINE_MIN` (60)
  minutes, so it costs no extra query; for the first
  `ALERTS_SPIKE_WARMUP_MIN` (30) minutes after a restart only the floor applies.
  Staff can override the floor and ratio on the Alerts tab. (`spike` replaced an
  earlier `sustained` mode, a flat N-receptions rule that false-triggered on
  busy talkgroups; migration 145 moved its users across);
- matches on one talkgroup are batched into one push. The cooldown is per
  talkgroup and per keyword: a keyword that pushed on a talkgroup stays quiet
  there for that user for `ALERTS_COOLDOWN_MIN` (15) minutes, or the staff
  override on the Alerts tab (`alert_settings.matcher.cooldown_min`). Its
  matches in the meantime are dropped (the same job still being talked about),
  not pushed when the cooldown ends; another keyword on that talkgroup still
  alerts;
- at most `ALERTS_MAX_PER_MIN` (10) pushes per user a minute and
  `ALERTS_MAX_PER_TICK` (100) overall; extra matches wait a tick;
- receptions already in the window at start-up, or from before a subscriber
  first appears, are never pushed.

Tables (main DB, migration 144): `alert_subscribers`, `alert_keywords`,
`alert_vocab`, `alert_presets`, `alert_settings`. The migration seeds starting
abbreviations and presets (crash, persons trapped, vehicle fire, rollover,
heavy vehicle, tow requested, road closed, breakdown, pedestrian, structure
fire, AFA) into empty tables only.

Personal alerts are awareness, not dispatch, and the page says so.

Limits worth knowing:

- losing the role stops pushes at once (the loop checks it), but the ntfy
  login stays until staff press Revoke on the Alerts tab or the user removes
  their alerts;
- talkgroups are matched by TGID alone, not system + TGID, the same key the
  node talkgroup catalog uses;
- changing what someone alerts on starts them fresh: matches already in the
  window are not replayed.

### AI check before sending

With `ALERTS_AI_URL` set, no keyword match is sent until a local model has
checked it; with it unset the loop sends matches straight away as described
above. Code: `src/services/alerts/aiCheck.ts` (prompt, reply parsing, location
rules), `incidents.ts` (incidents, queue, sending), `aiStore.ts` (tables);
migration 156.

- **Model.** Ollama on the AI LXC (CT 160 `ai-llm`, 10.1.0.62, firewall allows
  port 11434 from the web host only), model alias `qwen3-4b-ausaware`
  (`ALERTS_AI_MODEL`): Qwen3-4B-Instruct-2507 Q4_K_M from Hugging Face. Not
  Ollama's own `qwen3:4b` tags: they think regardless of `think: false`. Set
  `num_thread` in the Modelfile; inside the LXC Ollama sees every host core and
  stalls. Ollama does not enforce a JSON schema, so the prompt spells out the
  shape and the parser accepts the usual variations (and keeps the start of a
  reply it can't read, for the staff view). Each request asks Ollama to keep
  the model loaded for 30 min. On CPU it reads about 88 tokens a second and
  writes about 12: roughly 35 s a check at 10 either side, 50 s at 20.
  Set `LLAMA_ARG_CACHE_RAM=1024` in the ollama service: its prompt cache
  otherwise grows to 8 GB and the container is OOM-killed (seen Dec 18 2026;
  ollama/ollama#18264).
- **Incidents.** A match joins an open incident on the same talkgroup if that
  incident's last match or key reception was under 10 minutes before;
  otherwise it starts a new one. Radio IDs are used for context but not for
  linking, because a dispatcher's ID is on every job. In this mode the
  per-keyword cooldown is off: each person gets one alert per incident
  instead, so a keyword the model turned down can still alert on a real job
  minutes later. Each incident is checked once with
  every matched keyword in one request, with `ALERTS_CONTEXT_EITHER_SIDE` (10)
  receptions either side of the first match, from the same talkgroup, or from
  the matched radio IDs on other talkgroups within 5 minutes of a match (a unit
  goes on to talk about other jobs, which must not reach the model); staff can set 10 to 30 on the Alerts tab, and it drops to
  10 while three or more checks are queued. One check runs at a time, oldest
  first. An incident closes `ALERTS_INCIDENT_OPEN_MIN` (30) minutes after its
  last match or key reception (other chatter on the talkgroup doesn't keep it
  open). An RFS "<street> Control" name links incidents heard
  on two talkgroups and is used as the street when no address is said; it is
  never shown as the incident's name; people already alerted about one of them
  aren't alerted about the other.
- **Verdicts.** Per keyword: `confirmed`, `reported`, `possible` or
  `not_incident`. Only `confirmed` is sent. `reported` / `possible` stay open
  and are re-checked (at most once a minute, 12 times) as receptions arrive.
  Someone whose keyword matches an incident that is already confirmed for that
  keyword is sent the alert straight away, with no new check.
  The model's own confidence was flat and is not used; pushes and pages show no
  score.
- **Address.** The model's location is filtered by rules: a field must have
  been said in the receptions it marked relevant, and a suburb that is only a
  callsign ("Blacktown Firecom", "Firecom Blacktown", "Seven Hills 1") is
  dropped unless said right after the street. Shown as "Detected possible
  address", never as confirmed.
- **Sending.** Push title is type and place; the body has incident type,
  detected possible address, overview, one key reception with the keyword in
  bold and a count of the rest, with View incident, Report false detection
  and Map buttons. Fleet presets get a job with the type and overview
  instead (`fleet_jobs.ai_type`, `ai_overview`), and updates as job notes.
- **Model down.** Nothing is sent unchecked. A failed check is retried once a
  minute as the same kind of check and doesn't mark receptions as already
  checked, so an update never repeats old news. The model being unreachable
  doesn't count towards the 12 re-checks, so an outage can't strand an
  incident; an answer it can't read does count, so one bad incident stops. A waiting match is
  checked once the model answers again; if the incident closes first, it is
  dropped. (The earlier "send marked Unverified after 2 min" fallback was
  removed Dec 18: only verified alerts go out.)
- **Updates are for fleet jobs only.** Personal alerts get the first alert and
  nothing more, so the model is never asked for an update for them. Fleets have
  an Incident updates switch (owner's Fleet settings, on by default, migration
  157; `alert_subscribers.updates` is unused). Once a driver has accepted, job
  updates and notes go only to whoever accepted; before that, to everyone
  still holding the offer. An update carries only what is new: the model's
  `update_text` (one sentence), and none is sent when it mostly repeats the
  alert's overview or earlier updates. An update check is pinned to its incident (the
  prompt gets its location and first report, and is told other jobs share the
  channel); the model must cite NEW receptions in `update_from` or the update
  is dropped, and an update check never changes the incident's type, overview,
  location or receptions.
- **Pages.** `/alerts` lists the person's alerts (30 days) and
  `/alerts?alert=<id>` shows one: type, detected possible address, overview,
  key receptions with radio ID and talkgroup, context folded, each linking to
  the reception on rdio. Only the person it was sent to can open it. Report
  false detection logs it and stops updates to that person. Keywords the model
  mostly rejects, or that people often report, get a hint on the page. Staff
  see model status, keyword stats and recent checks under Alerts › Personal
  alerts, where they can also open anyone's alert settings and change them.
- **Skipped matching.** Fleet presets with no driver Available and no
  coordinator on duty are not matched at all (`FleetPresetMatchRow.active`), so
  they cost no model time; paused personal alerts were already skipped.
- **Testing the model.** `npm run ai-alert-check [-- <either side>]` on the
  web host runs synthetic scenarios (real, negated, cancelled, training, other
  senses, callsign vs address, RFS Control) through the real prompt and
  filter. Reads no database.

Tables (migration 156): `alert_incidents`, `alert_deliveries` (who got which
incident, report token hash, reported time), `alert_ai_checks` (every model
call, for the stats). Kept 30 days.

### Fleet accounts

For tow companies. Page `/fleet-account` (`fleet-account.html`), linked from the
avatar dropdown for fleet members as "Fleet account". Not the Wire's fleet
vehicles (`api/fleet.ts`, `wire?tab=fleet`), which are unrelated. Code:
`src/services/alerts/fleets.ts` (store and job logic), `src/api/fleetAccounts.ts`
(routes), migrations 145 to 149.

- **Registering.** A fleet is registered from the signup page's "Register a
  Fleet" option (`signup?as=fleet`): company name, vehicles, drivers and service
  area (vehicles are kept for fleet tracking later). It makes the person's own
  account and files the fleet with them as owner; a signed-in user gets the
  same form. Email signups that need confirming carry the application in the
  Supabase user metadata (`fleet_application`) and it is filed on the account's
  first `/api/profiles/sync`; Discord signups keep it in localStorage across
  the OAuth redirect. Staff approve fleets (only the fleet, not its members) under the staff page's
  Moderation › Fleets, which also manages any fleet: Manage opens its
  settings (name, area, size, timeout, job routing), members (roles, remove;
  the owner can't be removed), presets (read only) and recent jobs (cancel
  open ones), via the staff-only `/api/fleets/admin/:id` routes. Rejected
  fleets are hidden unless "Show rejected" (`?all=1`) is ticked. The owner can
  edit size and area in Fleet settings. The public `/fleet-accounts` page
  explains fleets and shows a sample dashboard.
- **Joining.** The owner then makes single-use invite links (7 days, only a hash
  stored) for coordinators and drivers; whoever redeems one joins straight
  away, with no staff approval (migration 150 let in anyone still waiting). A person can be in several fleets. A driver is a normal account:
  joining needs no role, and an active member can set up the same personal ntfy
  login as `/alerts` without `alerts:ntfy` (personal keywords still need the
  role). Fleet jobs never use the personal alerts topic: each membership gets
  its own jobs topic (`fleet_members.jobs_topic`, `aj-…`, migration 148), made
  when the member opens the fleet page with an ntfy login and granted read
  access on that same login. One login, not a second one, because the ntfy
  Android app holds one login per server. Leaving or being removed revokes the
  topic; removing the ntfy login clears all of them. A driver without a jobs
  topic is never offered a job; the page tells them, and owners see a "No
  ntfy" flag.
- **Fleet presets.** One per area: name, staff presets, keywords, talkgroups,
  mode, and the drivers assigned to it. Owner and coordinators edit them. They
  are matched by the same loop as personal alerts, as pseudo-subscribers keyed
  `fleet:<presetId>`, so they share the start-up baseline, the per talkgroup and
  keyword cooldown and the per-minute cap. A match creates a job instead of a
  push.
- **Telling fleets things.** Staff page Moderation › Notify users has a
  "Fleet members" audience: owners, coordinators and/or drivers (any mix,
  each person once), of all approved fleets or one; active members only
  (`staff_notices.target_fleet_id` / `target_fleet_roles`, migration 154).
  It lands in the site bell like any notice, not ntfy.
- **Pager presets** (`fleet_presets.kind = 'pager'`, migration 153). Kept
  apart from the radio presets (their own list and editor, their own drivers):
  capcodes (no leading zeros) and incident types (upper-case, single-spaced).
  A page matches any picked capcode and any picked type; with both set it must
  match both. `services/alerts/pagerJobs.ts` runs at the start of each alerts
  tick and reads the in-memory pager feed (`pagerSnapshot()`, Pagermon polled
  every 60s), so it adds no upstream load; pages already in the feed at start-up
  never make jobs (the baseline waits for a non-empty feed), and no page
  stamped more than 15 minutes before the baseline ever makes or joins a job,
  so a feed restored from disk after a restart can't turn old pages into
  driver offers. Pages that arrive late after a Pagermon outage while running
  still count, up to 24 hours old; an undated page counts only after the first new page. One job per incident per preset (`fleet_jobs.incident_key`,
  pager incident id, within 12 hours): later pages join it with no new push, and
  a stop message adds an "Update on Job" note pushed to its drivers. A stop on
  its own makes no job. Only pages with incident coordinates pin the job
  (FRNSW station positions don't). Routing, timeouts and Accept / Decline are
  the same as radio jobs; job cards and pushes are tagged Pager. The editor's
  choices come from `GET /api/fleets/:id/pager-options` (types seen in 14 days
  and every Pagermon capcode; owner or coordinator). Pager presets still need
  the alert loop running (`TRANSCRIPT_ALERTS_ENABLED`, rdio and ntfy set).
- **Roles.** The owner is not a coordinator or driver by default; they tick
  those for themselves, and for each member, in the Members list. Owner and
  coordinators manage presets, see the job board and a Job routing card with
  who is on duty, and switch the routing mode.
- **Routing.** Each fleet has `assign_mode` (migration 147), switched on the
  page by the owner or a coordinator (`PUT /api/fleets/:id/assign-mode`).
  `self`: every job goes straight to the preset's on-duty drivers as below,
  even with a coordinator on duty (coordinators can still assign or reassign
  open jobs). `fc` (default): with a coordinator on duty the job waits for one
  to assign it (`awaiting_fc`). The assigned driver gets Accept / Decline; a decline or no
  answer hands it back to the coordinators. With no coordinator on duty, every
  on-duty driver on the preset gets it and the first to accept takes it (row
  lock, so two accepts can't both win); the others get "taken". If a coordinator
  doesn't assign in time, it goes to the preset's on-duty drivers. Nobody taking
  it marks it missed. Missed-job pushes are opt-in per owner / coordinator
  ("Missed job alerts" on the fleet page, `fleet_members.notify_missed`, off by
  default, migration 151) and never sent while that person is At job or Busy.
  Missed jobs always stay on the board. The timeout is per fleet (`job_timeout_min`, default 5).
  Expired jobs are swept every 5 s on their own timer (`sweepExpiredJobs`),
  not only on the alert tick. The fleet page is live: it polls
  `GET /api/fleets/:id/version` (a fingerprint of job events, members, presets
  and settings) every 4 s and reloads the board when it changes, holding off
  while an editor, panel or text field is open.
- **Coordinator tools** (migration 152). A coordinator assigns a job to one or
  more drivers (`POST .../jobs/:jobId/assign` with `user_ids` and `kind`):
  `all` ("All go": every picked driver who accepts is on the job, e.g. several
  trucks) or `first` (the first picked driver to accept takes it, the rest are
  withdrawn); stored as `fleet_jobs.assign_kind`. Assigning more drivers to an
  accepted job adds them ("Add driver", always all go). On an all-go job each
  driver marks their own part done (offer status `done`, back to Available);
  the last one, or a coordinator's "Mark done" (`{all:true}`), closes the job
  and frees everyone on it. Picked drivers who never answer drop off at the
  timeout while the job carries on. Coordinators add **notes**
  (`POST .../notes`, `fleet_job_notes`), pushed to the job's drivers and shown
  on the job card, and a **location** (`PUT .../location`: pin and/or address,
  `{clear:true}` to remove), pushed with a Map button (Google Maps link) and
  shown on the card. On the page the pin is dropped on a Leaflet map and the
  nearest address is filled in by OpenStreetMap Nominatim reverse geocoding
  in the browser (free, no key, 1 request a second; address search uses
  Nominatim search, `countrycodes=au`). Open jobs show a live countdown to the
  timeout. The fleet page is split into Jobs, Team (& presets) and Settings
  (owner only) tabs.
- **Driver status** (`fleet_members.duty`, migration 149): Off duty (`off`),
  Available (`on`), At job (`at_job`) and Busy (`busy`). Only Available drivers
  are offered jobs (an assigned job still reaches whoever the coordinator
  picks). Accepting sets At job and withdraws that driver's other open
  broadcast offers in the fleet (other drivers keep theirs; a coordinator's
  direct assignment stays); done or cancelled sets them back to Available.
  Busy is set by hand: on shift but not taking jobs. Coordinators only use Off
  duty / Available; "on duty" for a coordinator means Available.
- **Accept / Decline from the notification.** ntfy `http` action buttons POST to
  `/api/fleet-jobs/respond?t=<token>&a=accept|decline`, which is public (in
  `PUBLIC_ENDPOINT_PREFIXES`): the single-use token per offer is the credential,
  and only its hash is stored. The same actions are on the page. On use it also
  re-checks that the person is still an active driver of an approved fleet;
  removing a driver or their driver role withdraws their open offers, and
  suspending a fleet cancels its open jobs.
- Timeouts are swept every loop tick, so they only run while
  `TRANSCRIPT_ALERTS_ENABLED=true`.

Tables: `fleets`, `fleet_members`, `fleet_invites`, `fleet_presets`,
`fleet_preset_drivers`, `fleet_jobs`, `fleet_job_offers`, `fleet_job_events`.
Tracking drivers' positions is not built.

## The plugin side

The transcripts plugin lives in `AkumasCoffin/rdio-scanner-plugins`
(`plugins/transcripts`) — version `1.0.15`, `minServerVersion`
`6.14.0-beta.1`. It offers Groq, OpenAI and **self-hosted Whisper**; the
self-hosted option is the one pointed at this backend. Each provider keeps its own
base URL, key and model, and the server appends `/audio/transcriptions` itself —
which is why the configured value is `<backend>/api/whisper/v1` and not the full
path.

Transcription moved out of the rdio server and into this plugin at 6.14. Full
detail: [`forked-runtimes.md`](forked-runtimes.md).

## Honest limits

- **An encrypted transmission has no audio**, so there is nothing to transcribe.
  Most police traffic on the network is encrypted. The reception is still recorded
  with its full identity — see [`../architecture.md`](../architecture.md) — but it
  will never have a transcript.
- **One of the two servers is only up part of the day.** The PC runs whisper when
  nobody is using it. Capacity is genuinely variable.
- A transcript lost to a mid-transcription kill is lost permanently. rdio does not
  retry.
- Whisper is wrong sometimes. A transcript is a lead, not a record of what was
  said.

## See also

- [`forked-runtimes.md`](forked-runtimes.md) — the plugin and the rdio fork.
- [`radio-node.md`](radio-node.md) — where the audio came from.
- [`backend.md`](backend.md) — the config and the rdio pool.
- [`../architecture.md`](../architecture.md) — the full trace from a transmission
  in the air to where it surfaces.
