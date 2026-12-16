# external-assets/

Third-party icons, logos and libraries the site serves. Each keeps its
original licence; none of it is covered by this repository's GPL licence or by
the Forcequit copyright in [`assets/BRAND-NOTICE.md`](../assets/BRAND-NOTICE.md).
Third-party datasets are in [`external-data/`](../external-data/README.md).

| Path | What | Source | Licence | Used by |
|---|---|---|---|---|
| `icons/flaticon/fire-sheild-icon-3913893-512.svg` | Burn-off map marker | Flaticon (flaticon.com), icon 3913893 | Flaticon licence, attribution required (credited on `data-sources.html`) | `js/fire-vocab.js` |
| `icons/flaticon/driptorch-icon-1179815-512.svg` | Prescribed-burn map marker | Flaticon (flaticon.com), icon 1179815 | Flaticon licence, attribution required (credited on `data-sources.html`) | `js/fire-vocab.js` |
| `icons/nsw-rfs/rfs-*.svg` | Advice, Watch and Act, Emergency Warning icons | NSW Rural Fire Service | NSW Government | `js/fire-vocab.js` |
| `partners/psnau-logo.png` | Logo of Public Safety Network AU, a community partner | publicsafetynetwork.com.au | Theirs, used to credit their feed | `data-sources.html` |
| `partners/watermark-preview.webp` | Public Safety Network AU logo (same image) | publicsafetynetwork.com.au | Theirs | `js/auth-common.js`, as the background of the Wire watermark preview |

When a page references a file here and the path changes, bump that script's
`?v=` so browsers don't keep the old path (for example `js/fire-vocab.js?v=` in
`map.html` and `logs.html`).
