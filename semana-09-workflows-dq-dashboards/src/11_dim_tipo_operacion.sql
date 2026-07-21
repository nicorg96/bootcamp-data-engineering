-- dim_tipo_operacion: misma lógica que la semana 5 (ejercicios 2.1 a 2.3). Idempotente.
CREATE OR REPLACE TABLE bootcamp.gold.dim_tipo_operacion (
  tipo_operacion_id BIGINT NOT NULL COMMENT 'SK',
  tipo_operacion    STRING NOT NULL COMMENT 'BK',
  categoria         STRING NOT NULL,
  _created_at       TIMESTAMP,
  CONSTRAINT pk_dim_tipo_operacion PRIMARY KEY (tipo_operacion_id)
);

INSERT OVERWRITE bootcamp.gold.dim_tipo_operacion
SELECT
  ROW_NUMBER() OVER (ORDER BY tipo_operacion) AS tipo_operacion_id,
  tipo_operacion,
  CASE tipo_operacion WHEN 'alquiler' THEN 'temporal' WHEN 'venta' THEN 'residencial' ELSE 'otro' END AS categoria,
  current_timestamp()
FROM (SELECT DISTINCT tipo_operacion FROM bootcamp.silver.propiedades WHERE tipo_operacion IS NOT NULL);
