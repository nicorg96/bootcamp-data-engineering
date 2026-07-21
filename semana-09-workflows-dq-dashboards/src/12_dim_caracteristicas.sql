-- dim_caracteristicas: misma lógica que la semana 5 (ejercicios 2.1 a 2.3). Idempotente.
CREATE OR REPLACE TABLE bootcamp.gold.dim_caracteristicas (
  caracteristicas_id BIGINT NOT NULL COMMENT 'SK',
  estado             STRING COMMENT 'BK: valor tal cual viene de Silver',
  cochera            BOOLEAN COMMENT 'BK',
  estado_normalizado STRING NOT NULL,
  _created_at        TIMESTAMP,
  CONSTRAINT pk_dim_caracteristicas PRIMARY KEY (caracteristicas_id)
);

INSERT OVERWRITE bootcamp.gold.dim_caracteristicas
SELECT
  ROW_NUMBER() OVER (ORDER BY estado, cochera) AS caracteristicas_id,
  estado,
  cochera,
  CASE
    WHEN e IS NULL OR e IN ('-1', '0', '-2', 'null', '')                         THEN 'sin dato'
    WHEN e IN ('a estrenar', 'nuevo', 'en pozo', 'en construccion')              THEN 'a estrenar'
    WHEN e IN ('excelente', 'impecable', 'perfecto', 'muy bueno', 'muy buen estado',
               'muy buena', 'muy buen', 'reciclado', 'recien pintado')           THEN 'excelente'
    WHEN e IN ('bueno', 'moderno', 'luminoso', 'muy luminoso', 'hermosa', 'estandar') THEN 'bueno'
    WHEN e IN ('regular')                                                        THEN 'regular'
    WHEN e IN ('a refaccionar')                                                  THEN 'a refaccionar'
    ELSE 'otro'
  END AS estado_normalizado,
  current_timestamp()
FROM (SELECT DISTINCT estado, cochera, lower(trim(replace(estado, '_', ' '))) AS e
      FROM bootcamp.silver.propiedades);
