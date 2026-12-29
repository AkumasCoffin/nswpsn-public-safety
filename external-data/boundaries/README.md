# NSW boundary overlays

Simplified GeoJSON used by the map's "Region" and "LGA" border toggles. Loaded
lazily (only when a toggle is first switched on) and drawn as thin outlines.

## Files

- `nsw-lga.geojson` — 132 NSW Local Government Areas. Property: `name` (LGA name).
- `nsw-regions.geojson` — the 10 NSW planning regions (Greater Sydney, Hunter,
  Central Coast, Illawarra-Shoalhaven, North Coast, New England North West,
  Central West and Orana, Riverina Murray, South East and Tablelands, Far West).
  Property: `name` (region name).
- `nsw-fire-areas.geojson` — the 21 NSW RFS fire areas (the ACT is one).
  Properties: `id`, which is `RegionNumber` in the RFS's `fdrToban.xml`, and
  `name`. The map's fire ban and danger rating overlays colour it.

- `vic-fire-districts.geojson` — Victoria's 9 fire weather (Total Fire Ban)
  districts. Property: `name`, as the CFA's forecast feed spells it. The same
  overlays colour it.

## Sources (CC BY 4.0)

- **LGA** — NSW Spatial Services, *NSW Administrative Boundaries Theme*
  (`LocalGovernmentArea`, layer 8), FeatureServer on portal.spatial.nsw.gov.au.
- **Regions** — NSW Dept of Planning, Housing and Infrastructure,
  *Planning Regional Growth Boundary* (Administrative_Boundary MapServer, layer 2),
  mapprod3.environment.nsw.gov.au.
- **Fire areas** — NSW Rural Fire Service, *NSW Fire Area*, FeatureServer
  `Hosted/NSW_Fire_Area` on portal.data.nsw.gov.au. The portal states no licence
  for it.
- **Victorian fire districts** — Vicmap Admin, *Country Fire Authority (CFA)
  Total Fire Ban District Polygon* (`open-data-platform:cfa_tfb_district`, WFS on
  opendata.maps.vic.gov.au). Not the *CFA District* set: that one is the CFA's
  21 operational districts.

## Regenerating

The LGA and region files were pulled as GeoJSON (`outSR=4326`) and simplified with mapshaper to keep
the browser payload small:

```
mapshaper <raw>.geojson -rename-fields name=<srcField> -filter-fields name \
  -simplify 3% keep-shapes -o precision=0.0001 format=geojson <out>.geojson
```

Raw full-resolution downloads are ~67 MB (LGA) / ~28 MB (regions); simplified they
are ~1.2 MB / ~0.45 MB (≈305 KB / 123 KB gzipped).

The fire areas were pulled as Esri JSON (the service has no GeoJSON output,
about 20 MB; `where=fireareaid>0` leaves out Lord Howe Island, which has no
number), converted, and simplified together so neighbours still meet:

```
mapshaper <raw>.geojson -clean -simplify 0.6% keep-shapes -clean \
  -o precision=0.0001 format=geojson nsw-fire-areas.geojson
```

The result is ~125 KB (≈37 KB gzipped). Bump `?v=` on `NSW_FIRE_AREAS_URL` in
`map.html` after rebuilding it.

The Victorian districts were pulled as GeoJSON (`srsName=EPSG:4326`, ~6 MB),
their `tfb_district` names put in title case ("West and South Gippsland"), and
simplified the same way at 2% (~110 KB, ≈31 KB gzipped). Bump `?v=` on
`VIC_FIRE_DISTRICTS_URL` after rebuilding it.
