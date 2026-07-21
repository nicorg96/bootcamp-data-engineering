-- dim_tiempo: misma lógica que la semana 5 (ejercicios 2.1 a 2.3). Idempotente.
CREATE OR REPLACE TABLE bootcamp.gold.dim_tiempo (
  fecha_id         BIGINT  NOT NULL COMMENT 'SK inteligente: YYYYMMDD',
  fecha            DATE    NOT NULL,
  anio             INT,
  mes              INT,
  trimestre        INT,
  dia_semana       STRING,
  es_fin_de_semana BOOLEAN,
  _created_at      TIMESTAMP,
  CONSTRAINT pk_dim_tiempo PRIMARY KEY (fecha_id)
);

INSERT OVERWRITE bootcamp.gold.dim_tiempo
SELECT
  CAST(date_format(fecha, 'yyyyMMdd') AS BIGINT) AS fecha_id,
  fecha,
  year(fecha), month(fecha), quarter(fecha),
  date_format(fecha, 'EEEE')                     AS dia_semana,
  dayofweek(fecha) IN (1, 7)                     AS es_fin_de_semana,   -- 1 = domingo, 7 = sábado
  current_timestamp()
FROM (SELECT DISTINCT fecha_publicacion AS fecha FROM bootcamp.silver.propiedades WHERE fecha_publicacion IS NOT NULL);
