# external-data/

Third-party datasets the site uses. Each keeps its original licence; none of
it is covered by this repository's GPL licence or by the Forcequit copyright.

| Folder | Contents | Source | Licence | Used by |
|---|---|---|---|---|
| `aviation/` | Airports, airspace and navaids GeoJSON | openAIP (openaip.net), trimmed by `scripts/build-aero-geojson.py` | CC BY-NC 4.0 | `map.html` aero layers |
| `boundaries/` | NSW LGA, planning region and RFS fire area outlines | NSW Spatial Services, NSW DPHI and NSW RFS (see its README) | CC BY 4.0; fire areas as published | `wire-compose.html`; `map.html` fire bans and ratings; `backends/node/scripts/import-boundaries.mjs` caches here |
| `facilities/` | Emergency facilities and Neighbourhood Safer Places | NSW Government | NSW Government | Not loaded by any code at present |
| `rf/` | Paging sites and the UHF CB channel list | NSW Government / ACMA | As published | Not loaded by any code at present |
