-- Every HydroBASINS basin at levels 3 to 6, for the report's subject list: one row per basin
-- with its level (basin_level), a name and a bounding box. All four levels are listed because
-- glen loads a subject list once; the Basin size control picks the level the pillars rank.
-- The basins are built as in the pillars' SQL: level-6 basins are polyfilled by cell centre
-- (multipolygons split into parts first), and each coarser basin is the union of its level-6
-- basins by Pfafstetter code within the same HydroBASINS region. A basin is named by its
-- Pfafstetter code and the countries (Overture) holding 5% or more of it, up to three:
-- "Basin 6224 (Brazil, Peru)". Code 353 is split at the antimeridian into regions 3 and 8 and
-- named "Basin 353-3" and "Basin 353-8". These are the names the glen-charts explorer used.
WITH cells6 AS MATERIALIZED (
  SELECT DISTINCT PFAF_ID AS pfaf6, HYBAS_ID // 1000000000 AS region,
         UNNEST(h3_polygon_wkt_to_cells_experimental(ST_AsText(geom), 6, 'center'))::UBIGINT AS h6
  FROM (SELECT PFAF_ID, HYBAS_ID, UNNEST(ST_Dump(geometry), recursive := true)
        FROM read_parquet('s3://public-hydrobasins/level_06.parquet'))
),
levels AS (
  SELECT 3 AS level, HYBAS_ID, PFAF_ID FROM read_parquet('s3://public-hydrobasins/level_03.parquet')
  UNION ALL SELECT 4, HYBAS_ID, PFAF_ID FROM read_parquet('s3://public-hydrobasins/level_04.parquet')
  UNION ALL SELECT 5, HYBAS_ID, PFAF_ID FROM read_parquet('s3://public-hydrobasins/level_05.parquet')
  UNION ALL SELECT 6, HYBAS_ID, PFAF_ID FROM read_parquet('s3://public-hydrobasins/level_06.parquet')
),
basins AS MATERIALIZED (
  SELECT l.level, l.HYBAS_ID AS id, l.PFAF_ID AS pfaf, c.h6, h3_cell_area(c.h6, 'km^2') AS a
  FROM cells6 c
  JOIN levels l
    ON l.PFAF_ID = c.pfaf6 // CAST(POW(10, 6 - l.level) AS INTEGER)
   AND l.HYBAS_ID // 1000000000 = c.region
),
ctry AS (
  SELECT c.h8, ANY_VALUE(c.name) AS cname
  FROM read_parquet('s3://public-overturemaps/hex/countries.parquet') c
  SEMI JOIN (SELECT DISTINCT h3_cell_to_center_child(h6, 8) AS h8 FROM cells6) k ON c.h8 = k.h8
  GROUP BY c.h8
),
bc AS (
  SELECT b.id, t.cname, SUM(b.a) AS km2
  FROM basins b JOIN ctry t ON t.h8 = h3_cell_to_center_child(b.h6, 8)
  GROUP BY ALL
),
bn AS (
  SELECT id, STRING_AGG(cname, ', ' ORDER BY km2 DESC) FILTER (WHERE rk <= 3 AND share >= 0.05) AS countries
  FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY km2 DESC) AS rk,
               km2 / SUM(km2) OVER (PARTITION BY id) AS share FROM bc)
  GROUP BY id
),
p AS (SELECT level, id, pfaf, h3_cell_to_lng(h6) AS x, h3_cell_to_lat(h6) AS y FROM basins),
g AS (
  SELECT level, id, ANY_VALUE(pfaf) AS pfaf, MIN(x) AS ax0, MAX(x) AS ax1,
         MIN((x + 360) % 360) AS sx0, MAX((x + 360) % 360) AS sx1, MIN(y) - 0.2 AS ymin, MAX(y) + 0.2 AS ymax
  FROM p GROUP BY level, id
)
SELECT g.id,
       'Basin ' || g.pfaf
         || CASE WHEN COUNT(*) OVER (PARTITION BY g.level, g.pfaf) > 1 THEN '-' || (g.id // 1000000000) ELSE '' END
         || COALESCE(' (' || bn.countries || ')', '') AS name,
       g.level AS basin_level,
       -- the box only fits the map to the basin, so three decimals (about 100 m) are enough
       ROUND(CASE WHEN sx1 - sx0 < ax1 - ax0 THEN (CASE WHEN sx0 > 180 THEN sx0 - 360 ELSE sx0 END) ELSE ax0 END - 0.2, 3) AS xmin,
       ROUND(ymin, 3) AS ymin,
       ROUND(CASE WHEN sx1 - sx0 < ax1 - ax0 THEN (CASE WHEN sx1 > 180 THEN sx1 - 360 ELSE sx1 END) ELSE ax1 END + 0.2, 3) AS xmax,
       ROUND(ymax, 3) AS ymax
FROM g LEFT JOIN bn USING (id)
ORDER BY g.level, name
