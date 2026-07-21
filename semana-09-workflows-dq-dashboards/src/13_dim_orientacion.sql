-- dim_orientacion: BK = orientacion tal cual viene de Silver (texto libre de la fuente, sucio).
-- tipo_orientacion la agrupa en algo analizable: punto cardinal, posición dentro del edificio o sin especificar.
CREATE OR REPLACE TABLE bootcamp.gold.dim_orientacion (
  orientacion_id   BIGINT NOT NULL COMMENT 'SK',
  orientacion      STRING COMMENT 'BK',
  tipo_orientacion STRING NOT NULL,
  _created_at      TIMESTAMP,
  CONSTRAINT pk_dim_orientacion PRIMARY KEY (orientacion_id)
);

INSERT OVERWRITE bootcamp.gold.dim_orientacion
SELECT
  ROW_NUMBER() OVER (ORDER BY orientacion) AS orientacion_id,
  orientacion,
  CASE
    WHEN o RLIKE '(nor|sud|sur)(este|oeste)'            THEN regexp_extract(o, '(nor|sud|sur)(este|oeste)', 0)
    WHEN o RLIKE '\boeste\b'                          THEN 'oeste'
    WHEN o RLIKE '\beste\b'                           THEN 'este'
    WHEN o RLIKE '\bnorte\b'                          THEN 'norte'
    WHEN o RLIKE '\b(sur|sud)\b'                      THEN 'sur'
    WHEN o RLIKE 'contra ?frente|cfte|pulm'             THEN 'contrafrente'
    WHEN o RLIKE 'frente|calle'                         THEN 'frente'
    WHEN o RLIKE 'lateral'                              THEN 'lateral'
    WHEN o RLIKE 'interno|fondo'                        THEN 'interno'
    ELSE 'sin especificar'
  END AS tipo_orientacion,
  current_timestamp()
FROM (SELECT DISTINCT orientacion, lower(replace(orientacion, '_', ' ')) AS o FROM bootcamp.silver.propiedades);
