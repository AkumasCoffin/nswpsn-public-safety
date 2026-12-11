# Turnout

Turnout is a separate game project, **`AkumasCoffin/turnout`** (default branch
`main`), planned to be served from inside the AusAware webroot at `/turnout/`.
None of its code lives in this repository. This page says what it is, how far it
has got, and what this repository would need before it can be served.

Status checked **2026-12-12**.

## What it is

A continuous NSW Rural Fire Service **district-management game**: take jobs as
they come in, turn out brigades, and command trucks and crews through bush and
grass fires, trees down and road crashes, from a top-down camera that orbits and
zooms to the ground. It is a game. It uses public NSW RFS reference material as
flavour only, is not a training tool, and is not affiliated with or endorsed by
the RFS or any agency. Anything AusAware says about it has to keep that line
(see [`../../OPERATING-RULES.md`](../../OPERATING-RULES.md)).

Its design lives in the turnout repository: `README.md`, `GLOSSARY.md`,
`docs/DESIGN.md`, `docs/MAP.md`, `docs/DEPLOY.md` and four ADRs. The decisions
that touch AusAware:

- **Godot 4**, one codebase exported to the web (embedded in AusAware) and to
  desktop downloads (turnout ADR-0001).
- **Server-authoritative simulation from day one, single-player first**
  (ADR-0003). v1 needs no AusAware backend; a later multiplayer phase would.
- **Served from the AusAware webroot at `/turnout/`** so it can share the site's
  sign-in, but kept in its own repository and deployed separately (ADR-0004).

## How far it has got

The turnout README still says "Status: design. No code yet." That is out of
date. As of 2026-12-04 the repository has 74 commits and roughly 6,500 lines of
GDScript (Godot 4.7, GL Compatibility renderer):

- **Phase 0 smoke test** (`PHASE0.md`): project skeleton, orbit camera, physics,
  and a headless test harness (`godot --headless --script res://tests/run_tests.gd`).
- **Headless simulation** (`src/sim/`): deterministic tick, world model, intent
  queue and snapshots, brigades, appliances, members and qualifications,
  rosters, incidents and tasks, a fire grid with fuel types, and weather.
- **A real district** (`src/district/`, `scenes/`): the Lower Hunter RFS zone,
  built by `tools/build-district.py` from OpenStreetMap (roads, buildings,
  stations, via rotating Overpass mirrors) and a DEM for terrain, clipped to the
  zone polygon, with road labels and bridges.
- **Tests** for the sim, fire, fuel, map, movement, terrain, time, and the
  bushfire, MVA and tree-down incident types.

## What is not done yet

The deploy in turnout's `docs/DEPLOY.md` is a **plan**; none of it exists yet:

| Planned | State |
|---|---|
| CI that exports the Web build and force-pushes it to an orphan `web-dist` branch | no `.github/workflows` in the repo; no `web-dist` branch on GitHub |
| Desktop builds published to GitHub Releases | none |
| Owner's box-side script rsyncing `web-dist` into `/var/www/nswpsn/turnout` | not written |
| `turnout/` in this repo's `.gitignore`, so the rsynced build never gets committed and never blocks `deploy.sh`'s pull | **not added** |
| `.htaccess` serving `.wasm` as `application/wasm`, and the clean-URL rewrites leaving `/turnout/` files alone | **not added** |
| An owner-only gate (role check against the backend, plus a staff toggle) and a nav link | not built; no backend route or page mentions Turnout |

The last three are changes to **this** repository. When the web build is ready,
make them on `dev-beta` together, before the first rsync lands in the webroot.

## See also

- [`public-site.md`](public-site.md) — the webroot it would live in, and
  `.htaccess`.
- [`../architecture.md`](../architecture.md) — the system it would sit beside.
