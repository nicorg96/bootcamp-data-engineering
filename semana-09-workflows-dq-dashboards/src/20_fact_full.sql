-- modo = full: reconstrucción completa de la fact. Idempotente por INSERT OVERWRITE.
-- :fecha_carga (YYYY-MM-DD) queda como _refresh_timestamp; vacío = ahora.
CREATE TABLE IF NOT EXISTS bootcamp.gold.fact_propiedades (
  row_hash STRING NOT NULL, zona_id BIGINT, tipo_operacion_id BIGINT, caracteristicas_id BIGINT,
  orientacion_id BIGINT, fecha_id BIGINT, url STRING, moneda STRING, precio DECIMAL(18,2),
  precio_por_m2 DECIMAL(18,2), metros_cuadrados_totales DECIMAL(18,2), metros_cuadrados_cubiertos DECIMAL(18,2),
  ambientes INT, expensas DECIMAL(18,2), _refresh_timestamp TIMESTAMP,
  CONSTRAINT pk_fact_propiedades PRIMARY KEY (row_hash)
);

INSERT OVERWRITE bootcamp.gold.fact_propiedades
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
LEFT JOIN bootcamp.gold.dim_tiempo          dti ON dti.fecha = s.fecha_publicacion;
