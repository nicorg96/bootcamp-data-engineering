-- dim_zona: misma lógica que la semana 5 (ejercicios 2.1 a 2.3). Idempotente.
CREATE OR REPLACE TABLE bootcamp.gold.dim_zona (
  zona_id    BIGINT NOT NULL COMMENT 'SK',
  partido    STRING NOT NULL COMMENT 'BK (junto con region)',
  region     STRING NOT NULL COMMENT 'BK (junto con partido)',
  ciudad     STRING,
  provincia  STRING,
  pais       STRING,
  _created_at TIMESTAMP,
  CONSTRAINT pk_dim_zona PRIMARY KEY (zona_id)
);

INSERT OVERWRITE bootcamp.gold.dim_zona
SELECT
  ROW_NUMBER() OVER (ORDER BY region, partido) AS zona_id,
  partido,
  region,
  CASE WHEN region = 'capital federal' THEN 'CABA' ELSE 'GBA' END AS ciudad,
  CASE WHEN region = 'capital federal' THEN 'Ciudad Autónoma de Buenos Aires' ELSE 'Buenos Aires' END AS provincia,
  'Argentina' AS pais,
  current_timestamp() AS _created_at
FROM (SELECT DISTINCT partido, region FROM bootcamp.silver.propiedades
      WHERE partido IS NOT NULL AND region IS NOT NULL);
