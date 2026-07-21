-- modo = incremental: MERGE por la PK determinística (row_hash = md5(url|precio)).
-- - fila nueva en Silver        -> INSERT
-- - fila existente cuyas FKs cambiaron (por ejemplo, se reconstruyó una dim) -> UPDATE
-- - fila que ya no está en Silver -> DELETE, para que la fact siga siendo un espejo de Silver
-- Correrlo dos veces seguidas no cambia nada: la segunda vez no hay diferencias.
MERGE INTO bootcamp.gold.fact_propiedades AS t
USING (
SELECT
  md5(concat_ws('|', s.url, CAST(s.precio AS STRING))) AS row_hash,
  dz.zona_id, dt.tipo_operacion_id, dc.caracteristicas_id, dor.orientacion_id, dti.fecha_id,
  s.url, s.moneda, s.precio, s.precio_por_m2, s.metros_cuadrados_totales, s.metros_cuadrados_cubiertos,
  s.ambientes, s.expensas,
  coalesce(to_timestamp(nullif(:fecha_carga, '')), current_timestamp()) AS _refresh_timestamp
FROM bootcamp.silver.propiedades s
LEFT JOIN bootcamp.gold.dim_zona            dz  ON dz.partido = s.partido AND dz.region = s.region
LEFT JOIN bootcamp.gold.dim_tipo_operacion  dt  ON dt.tipo_operacion = s.tipo_operacion
LEFT JOIN bootcamp.gold.dim_caracteristicas dc  ON dc.estado <=> s.estado AND dc.cochera <=> s.cochera
LEFT JOIN bootcamp.gold.dim_orientacion     dor ON dor.orientacion <=> s.orientacion
LEFT JOIN bootcamp.gold.dim_tiempo          dti ON dti.fecha = s.fecha_publicacion
) AS s
ON t.row_hash = s.row_hash
WHEN MATCHED AND NOT (
       t.zona_id <=> s.zona_id AND t.tipo_operacion_id <=> s.tipo_operacion_id
   AND t.caracteristicas_id <=> s.caracteristicas_id AND t.orientacion_id <=> s.orientacion_id
   AND t.fecha_id <=> s.fecha_id)
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
