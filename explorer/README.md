# Wetland basin report

The map app's **Basin details** and **Leaderboard** tabs (GLEN v5). Pick a HydroBASINS basin and
see where it ranks among all basins at that level on four pillars: Biodiversity, Carbon,
Resilience and Coexistence. The *Basin size* slider sets the basin size, from HydroBASINS
level 3 (about 290 major river basins) to level 6 (about 16,200 sub-catchments). Ramsar sites
are shown for comparison: every basin is ranked, whether or not it holds a Ramsar site.

Until December 2026 this was a separate glen-charts page at `/explorer/`, which now forwards
to the map app. glen-charts is deprecated; the report is configured in `layers-input.json`
(`subject`, `sections`, `table`, and the *Basin size* control under `plugins`), and this
directory holds only its SQL: `config/basins-list.sql` and one `config/themes/<t>/<t>-all.sql`
per pillar plus the Ramsar overview. Each section's text (blurb, method, card labels) is in
`layers-input.json`.

**Status: provisional.** The variables in each pillar, their direction and the scoring are a
first cut for discussion.

## How the report picks a basin

glen loads a subject list once and draws one outline layer, so:

- The list holds every basin at levels 3 to 6, and the search box finds any of them by name
  or code.
- The *Basin size* control sets `{{LEVEL}}`, the level every pillar query ranks and the
  leaderboard shows. Change it to rank another level.
- The outlines a click chooses from are HydroBASINS level 4, drawn only while the basin size
  is level 4. At other levels, find a basin by name.
- A basin chosen at another level than the control's shows a note saying so, and no scores
  until the control is set to its level.

## Queries run live

Every pillar query runs live through the app's own MCP path (`/api/mcp`), at most three at a
time, and nothing is precomputed. glen runs a pillar's query once per level, so after the
first basin, choosing another runs nothing. Measured on 2026-12-22, three at a time:

| Level | Slowest query | Rows sent to the browser, all five queries |
|---|---|---|
| 3 | 90 s (Carbon) | 11 MB |
| 4 | 213 s (Resilience; 17–78 s for the others) | 33 MB |
| 5 | 100 s (Carbon) | 102 MB |
| 6 | 269 s (Coexistence) | 339 MB |

The basin list, every level at once, takes about 45 s and sends 18 MB, once per visit. The
server stops a query at 300 s, so level 6 is close to the limit, and its results are
large: the MCP path sends them uncompressed, as a markdown table that repeats the JSON.

## Units

The unit is a [HydroBASINS v1c](https://www.hydrosheds.org/products/hydrobasins) basin at
level 3, 4, 5 or 6 (the *Basin size* control, token `{{LEVEL}}`, default 4), as H3 res-6 cells
(~36 km²):

- Level-6 basins are polyfilled by cell centre, with multipolygons split into parts first so
  islands are kept. Each res-6 cell belongs to one basin.
- Each coarser basin is the union of its level-6 basins, matched by Pfafstetter code (a
  level-n code is the first n digits of its level-6 codes) within the same HydroBASINS region
  (the first digit of `HYBAS_ID`). Code 353, Chukotka, is split at the antimeridian into two
  basins, one in region 3 and one in region 8; the list calls them "Basin 353-3" and "353-8". Polyfilling level 3 directly
  takes ~400 s on its full-resolution coastlines; the two methods agree on 99.9% of cells.
- About 1% of level-6 basins (186, all smaller than one cell, mostly small islands) get no
  cell and are not ranked. Antarctica and Greenland's ice sheet are not in HydroBASINS.
- Basins have no names. The list (`config/basins-list.sql`) names each one by its Pfafstetter
  code and the countries (Overture) holding 5% or more of it, up to three: "Basin 6224
  (Brazil, Peru)". A code has as many digits as its basin's level.

Wetland, wherever it is used, is GLWD v2 classes 8–32: lacustrine, riverine, palustrine,
ephemeral, peatland and coastal wetlands. Open water (1–7) and rice paddies (33) are left out.

## Tokens

| Token | Meaning |
|---|---|
| `{{LEVEL}}` | HydroBASINS level: 3, 4, 5 or 6, from the *Basin size* control (`plugins` in `layers-input.json`) |
| `{{BASIN_LEVEL}}` | the chosen basin's own level, from the list's `basin_level` column |

## Themes and scores

Each pillar has one query, `config/themes/<t>/<t>-all.sql`, over every basin at `{{LEVEL}}`.
It is a peers query of its section in `layers-input.json`: glen runs it once per level and
shows each basin's rows from it, so choosing another basin runs nothing. The saved report
shows the query filtered to the chosen basin.

Rows have `id, variable, label, value, unit, fmt, scale, dir, pct, pillar_score`: `pct` is the mid-rank percentile (0–100, direction applied, ties share the
midpoint), `pillar_score` the mean of the unit's `pct`. `value` is NULL for no data and 0
for a measured absence. Values are kept to four significant figures.

| Pillar | Variable | Higher pct when |
|---|---|---|
| Biodiversity | Wetland area (GLWD v2 classes 8–32) | more wetland |
| | Wetland share of basin area | more |
| | Threatened species richness, area-weighted mean (IUCN 2025) | more species |
| | Amphibian species richness, area-weighted mean (IUCN 2025) | more species |
| Carbon | Irrecoverable carbon in wetlands (CI v2, 2024) | more carbon |
| | Irrecoverable carbon per hectare of wetland | more carbon |
| | Vulnerable carbon in wetlands (comparison; off by default) | more carbon |
| | Manageable carbon in wetlands (comparison; off by default) | more carbon |
| | Irrecoverable carbon in the whole basin (comparison; off by default) | more carbon |
| Resilience | Human modification of wetlands (gHM, wetland-weighted) | less modified |
| | Projected intactness 2050 (GLOBIO MSA SSP5-8.5) | more intact |
| | Projected warming by 2041–2070 (CHELSA SSP3-7.0) | less warming |
| | Projected change in dry-season rainfall by 2041–2070 | less drying |
| Coexistence | Wetland area protected or conserved (WDPA + OECM) | more protected |
| | Nature's contributions to people, mean count | more |
| | Population density 2020 (GHS-POP) | fewer people |

### Carbon

Conservation International's v2 (2025) carbon has three nested pools: **manageable ⊃
vulnerable ⊃ irrecoverable** (global totals in this catalog: 777, 470 and 132 Gt C).
Manageable carbon is what human land use can affect; vulnerable is what a typical conversion
would release; irrecoverable is the part of that which could not be recovered by 2050. The
score uses irrecoverable carbon, the most decision-specific of the three: it is what a loss of
the wetland would cost for good. Manageable and vulnerable carbon are shown for comparison, at
weight 0, one click away in the leaderboard. Scoring more than one pool would count the same
carbon twice. To score manageable carbon instead, set `carbon.manageable_wetland_mt` in
`table.weights` to `{ "weight": 1 }` and the irrecoverable ones to 0, and change the `FILTER`
on `pillar_score` in `carbon-all.sql`.

Each res-8 cell's carbon is weighted by the cell's wetland share (capped at 1). The carbon
rasters are ~300 m, so a cell that is 40% wetland contributes 40% of its carbon. Licence CC
BY-NC 4.0.

Totals (wetland area, carbon) favour large basins; the share and per-hectare variables are
their size-free counterparts.

## Ramsar sites (overview and leaderboard scope)

`config/themes/ramsar/` is the Ramsar section at the top of every basin's report, outside the
Pillars menu: the Ramsar sites in the basin,
their area there, the share of the basin (and of its wetland) inside any site, and the count
on the Montreux Record. Ramsar does not enter any pillar score.

In the leaderboard, **All basins** ranks everything; **Basins with Ramsar sites** keeps basins
holding any part of a site and recomputes percentiles among them. The **Ramsar share** column
sorts, so high-scoring basins with no Ramsar site are easy to find. Ramsar sites are also a
layer in the View tab.

While the leaderboard is open, the map colours the outlines of the level-4 basins by overall
score on a viridis ramp.

Protected area (Coexistence) includes Ramsar sites listed in the WDPA.

## Data and licences

Every layer is public, so this app can be public. KBAs and the UNEP-WCMC seagrass and coral
layers used by the coastal ecoregion explorer are left out: their licences do not allow redistribution.
