# Uptime Kuma monitor recipes

All monitors below hit the same endpoint:

```
GET https://api.forcequit.xyz/api/status
```

Use Uptime Kuma's **HTTP(s) - JSON Query** monitor type. Paste the
`Expression` into the JSON Query Expression field, and the literal
`Expected` value (no quotes) into Expected Value. JSONata is the query
language — see https://jsonata.org for syntax docs.

The endpoint always returns 200 unless backend infrastructure (DB or
archive writer) is broken, in which case it returns 503. The JSON body
carries the finer ok/degraded/down detail used by these expressions.

## Overall

| Monitor | Expression | Expected |
|---|---|---|
| Backend ok | `status` | `ok` |
| Backend not down | `status != "down"` | `true` |
| Uptime > 60s | `uptime_secs > 60` | `true` |

## Backend internals

The check keys written by `backends/node/src/api/status.ts` are `database`,
`archive_writer`, `archive_buffer`, `filter_cache`, `ingest`, `cleanup`,
`ram_cache`, `rdio_scheduler` and `sources`.

| Monitor | Expression | Expected |
|---|---|---|
| Database | `checks.database.ok` | `true` |
| Archive writer | `checks.archive_writer.ok` | `true` |
| Archive buffer | `checks.archive_buffer.ok` | `true` |
| Filter cache | `checks.filter_cache.ok` | `true` |
| rdio summary scheduler | `checks.rdio_scheduler.ok` | `true` |

`cleanup` and `ram_cache` are present for response-shape parity with the
pre-rewrite backend, which had those subsystems. They report informational
fields and `ok: true` so a dashboard panel renders rather than showing a dash,
and they never trip the overall status — so there is nothing useful to monitor
on them.

## Essential Energy browser

`checks.essential_browser` reports the headed Chromium that reads Essential
Energy's outage page: `state` (`ok`, `starting`, `challenged`, `failing`,
`disabled`), `display` and `display_source` (`env` or `xvfb`),
`last_ok_age_secs`, `loads_ok` / `loads_failed`, `challenges_in_a_row`,
`last_challenge_age_secs`, `last_challenge`, `next_try_in_secs` (while backing
off), `future_error` and `last_error`. `ok` is false while Cloudflare is
challenging it or its page loads fail. It counts towards `checks_failed` but
never moves the overall `status`.

| Monitor | Expression | Expected |
|---|---|---|
| Essential browser | `checks.essential_browser.ok` | `true` |

## Sources

The `sources` block is built from the **source registry**
(`backends/node/src/services/sourceRegistry.ts`), so each key is a registry
source name. Each entry carries `status`, `ok`, `consec_fails`,
`last_success_age_secs` and the two thresholds it is judged by,
`soft_threshold_secs` and `hard_threshold_secs`. These come from
`sourceStateFor` in `backends/node/src/services/sourceHealth.ts`, the same
rules the staff panel uses: the `SOURCE_THRESHOLDS` table, never tighter than
2× / 4× the poll interval plus a minute.

`status` per source:

| status | When | `ok` |
|---|---|---|
| `unknown` | no snapshot in LiveStore and no failures yet | `false` |
| `ok` | a snapshot is held, and the last poll was not failing | `true` |
| `degraded` | 2+ polls failing in a row, or the last good poll is older than the soft threshold | `true` |
| `down` | 5+ polls failing in a row, or the last good poll is older than the hard threshold | `false` |

A source that has failed every poll since the last restart reads `down` even
when it is still serving a snapshot restored from disk. Before Dec 2026 every
source read `ok: true` no matter what (`getData` returns `null`, and the check
compared against `undefined`); that is fixed.

`degraded` keeps `ok: true` so one or two bad polls don't fire a monitor. Watch
`status != "down"` instead of `ok` if you want degraded to fire too.

| Monitor | Expression | Expected |
|---|---|---|
| RFS | `checks.sources.rfs_incidents.ok` | `true` |
| BOM | `checks.sources.bom_warnings.ok` | `true` |
| Pager | `checks.sources.pager.ok` | `true` |
| LiveTraffic incidents | `checks.sources.traffic_incidents.ok` | `true` |
| LiveTraffic roadwork | `checks.sources.traffic_roadwork.ok` | `true` |
| LiveTraffic flood | `checks.sources.traffic_flood.ok` | `true` |
| LiveTraffic fire | `checks.sources.traffic_fire.ok` | `true` |
| LiveTraffic majors | `checks.sources.traffic_majorevent.ok` | `true` |
| LiveTraffic council roads | `checks.sources.traffic_lga.ok` | `true` |
| Endeavour | `checks.sources.endeavour_current.ok` | `true` |
| Essential | `checks.sources.essential_current.ok` | `true` |
| NASA FIRMS | `checks.sources.firms_hotspots.ok` | `true` |
| ACT Ambulance | `checks.sources.act_ambulance.ok` | `true` |
| Aircraft (aggregators) | `checks.sources.adsb_aircraft.ok` | `true` |

Any other registry source works the same way — use its registry name. A
rollup is available too: `summary.sources_total`, `summary.sources_ok`,
`summary.sources_degraded`, `summary.sources_down` and
`summary.sources_unknown`.

**The `ausgrid` key can be switched off.** The two Ausgrid sources (`ausgrid`,
`ausgrid_stats`) register by default. With `AUSGRID_DISABLED=true`
(`backends/node/src/sources/ausgrid.ts:359`) they do not register at all, and
an expression pointing at `checks.sources.ausgrid.ok` does not resolve against
the live payload.

## Notes

- **Group these in Uptime Kuma**: Settings → Add Monitor → Type: Group →
  drag related monitors in. Two natural groups: "Backend Internals" and
  "Data Sources". Keeps the dashboard scannable.

- **rdio-scanner stays unknown for ~65 min after a backend restart**
  because the rdio summary scheduler runs hourly. It'll flip green on
  the first successful summary cycle.

- **A source-level outage does not change the overall `status`.** It does
  not 503 and it does not flip `degraded`: only `database`, `archive_buffer`
  and `filter_cache` move `status`, and `sources` has no top-level `ok`, so it
  never counts towards `checks_failed`. Monitor sources by their own entries.

- **Thresholds are constants in the backend**, not environment variables —
  changing one is a code change and a deploy, not a restart.
  `STATUS_DB_TIMEOUT_SECS`, `STATUS_WRITER_STALE_SECS`,
  `STATUS_BUFFER_WARN_RECORDS` and `STATUS_FILTER_CACHE_STALE_SECS` are at
  the top of `backends/node/src/api/status.ts`.

- **Per-source thresholds** come from `SOURCE_THRESHOLDS` in
  `backends/node/src/services/sourceHealth.ts`, floored at 2× (soft) and 4×
  (hard) the poll interval plus 60s. Sources not in the table default to
  5 / 15 minutes, subject to the same floor.

- **There is no Waze monitor to keep.** Waze was removed as a source, so
  `/api/status` has no `sources.waze`. Drop that monitor if it still exists.

- **Endpoint is unauthenticated** so external monitors can hit it without
  juggling API keys. The information surface is intentionally just
  health booleans + ages, not data — no incident contents.
