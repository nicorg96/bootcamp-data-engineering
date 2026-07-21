-- Ejercicio 2.1 como primera task: si Bronze o Silver están vacías no tiene sentido reconstruir Gold.
-- Bronze y Silver se cargaron en las semanas 2-3 desde un CSV estático; acá se validan, no se recargan.
SELECT
  (SELECT count(*) FROM bootcamp.bronze.properties_bronze) AS filas_bronze,
  (SELECT count(*) FROM bootcamp.silver.propiedades)       AS filas_silver,
  CASE
    WHEN (SELECT count(*) FROM bootcamp.silver.propiedades) = 0
      THEN raise_error('Silver está vacía: no se reconstruye Gold')
    WHEN (SELECT count(*) FROM bootcamp.silver.propiedades) > (SELECT count(*) FROM bootcamp.bronze.properties_bronze)
      THEN raise_error('Silver tiene más filas que Bronze: revisar duplicados en el ETL de Silver')
    ELSE 'ok'
  END AS estado;
