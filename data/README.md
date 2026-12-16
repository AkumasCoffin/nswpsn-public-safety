# data/

Reference data compiled for AusAware: the agency talkgroup CSVs
(`agencies/`), the extended agency reference tables (`agencies-extended/`),
pager capcode aliases (`pager/`), the emergency fleet list (`fleet/`) and the
NSW GRN site list (`grn/`), compiled from our own scanning of the PSN network.

Copyright © 2026 Forcequit. All rights reserved. This data is not covered by
the GPL licence that applies to the code.

Third-party datasets live in [`external-data/`](../external-data/) instead.

## Used by

- `agencies/`: `scripts/build-agency-data.py` builds `agency-data.json` from it.
- `agencies-extended/`: seeds the backend's `agency_extended` table on first
  boot (`backends/node/src/services/agencyData.ts`, override with
  `AGENCY_EXTENDED_DIR`), and `scripts/build-rfs-zones.mjs`,
  `scripts/merge-aircraft.py` and `scripts/reorganize-fleet-by-country.py`.
- `pager/Capcode-Aliases.csv`: `backends/node/src/api/node-data.ts`
  (override with `PAGER_CAPCODE_CSV`).
- `grn/nsw-grn-sites.json`: `map.html`, and seeds the backend's `grn_sites`
  table (`backends/node/src/api/radio-public.ts`).
- `fleet/emergency-vehicles.csv`: the source for the vehicle lists in
  `js/fleet-vocab.js`.
