-- Data quality como última task del workflow (ejercicios 2.1 a 2.3).
-- Cada check devuelve cuántas filas fallan. Todos quedan registrados en bootcamp.ops.dq_resultados;
-- si falla un check con severidad ERROR, la task termina en error y el workflow queda en rojo (y avisa por mail).
-- Los WARN solo quedan registrados: son datos sospechosos de la fuente que no frenan la carga.
CREATE SCHEMA IF NOT EXISTS bootcamp.ops;

CREATE TABLE IF NOT EXISTS bootcamp.ops.dq_resultados (
  run_id     STRING,
  check_ts   TIMESTAMP,
  check_name STRING,
  severidad  STRING,
  filas_con_falla BIGINT,
  detalle    STRING
);

-- Re-correr la task con el mismo run_id (repair run) no duplica resultados
DELETE FROM bootcamp.ops.dq_resultados WHERE run_id = :run_id;

INSERT INTO bootcamp.ops.dq_resultados
WITH f AS (SELECT * FROM bootcamp.gold.fact_propiedades),
checks AS (
  -- 2.1 Conteo por capa: la fact tiene que ser un espejo de Silver
  SELECT 'fact_igual_silver' AS check_name, 'ERROR' AS severidad,
         abs((SELECT count(*) FROM f) - (SELECT count(*) FROM bootcamp.silver.propiedades)) AS filas_con_falla,
         'diferencia de filas entre fact y silver' AS detalle
  UNION ALL
  SELECT 'pk_unica', 'ERROR', (SELECT count(*) - count(DISTINCT row_hash) FROM f), 'row_hash repetidos'
  -- 2.2 Integridad referencial: FKs que no existen en su dimensión (o nulas)
  UNION ALL
  SELECT 'fk_zona', 'ERROR', count(*), 'zona_id huérfano o nulo'
  FROM f LEFT ANTI JOIN bootcamp.gold.dim_zona d ON f.zona_id = d.zona_id
  UNION ALL
  SELECT 'fk_tipo_operacion', 'ERROR', count(*), 'tipo_operacion_id huérfano o nulo'
  FROM f LEFT ANTI JOIN bootcamp.gold.dim_tipo_operacion d ON f.tipo_operacion_id = d.tipo_operacion_id
  UNION ALL
  SELECT 'fk_caracteristicas', 'ERROR', count(*), 'caracteristicas_id huérfano o nulo'
  FROM f LEFT ANTI JOIN bootcamp.gold.dim_caracteristicas d ON f.caracteristicas_id = d.caracteristicas_id
  UNION ALL
  SELECT 'fk_orientacion', 'ERROR', count(*), 'orientacion_id huérfano o nulo'
  FROM f LEFT ANTI JOIN bootcamp.gold.dim_orientacion d ON f.orientacion_id = d.orientacion_id
  UNION ALL
  SELECT 'fk_tiempo', 'ERROR', count(*), 'fecha_id huérfano o nulo'
  FROM f LEFT ANTI JOIN bootcamp.gold.dim_tiempo d ON f.fecha_id = d.fecha_id
  -- 2.3 Rangos de dominio
  UNION ALL
  SELECT 'rango_precio', 'WARN', count_if(precio < 0 OR precio > 50000000), 'precio negativo o > 50 millones' FROM f
  UNION ALL
  SELECT 'rango_m2', 'WARN', count_if(metros_cuadrados_totales <= 0 OR metros_cuadrados_totales > 10000),
         'm2 totales <= 0 o > 10.000' FROM f
  UNION ALL
  SELECT 'rango_ambientes', 'WARN', count_if(ambientes < 0 OR ambientes > 20), 'ambientes < 0 o > 20' FROM f
)
SELECT :run_id, current_timestamp(), check_name, severidad, filas_con_falla, detalle FROM checks;

-- Resultado de esta corrida
SELECT check_name, severidad, filas_con_falla, detalle
FROM bootcamp.ops.dq_resultados
WHERE run_id = :run_id
ORDER BY severidad, check_name;

-- Corte: si algún ERROR falló, la task falla
SELECT CASE WHEN count(*) > 0
            THEN raise_error(concat('Data quality: fallaron ', count(*), ' checks ERROR: ', array_join(collect_list(check_name), ', ')))
            ELSE 'ok' END AS resultado
FROM bootcamp.ops.dq_resultados
WHERE run_id = :run_id AND severidad = 'ERROR' AND filas_con_falla > 0;
