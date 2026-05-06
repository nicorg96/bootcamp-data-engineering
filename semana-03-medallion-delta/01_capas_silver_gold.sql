-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Semana 3: Arquitectura Medallion
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 - Creación de las distintas capas Medallion

-- COMMAND ----------

--Verifico la existencia del catálogo
SHOW SCHEMAS IN bootcamp

-- COMMAND ----------

-- Identifico las tablas que tengo dentro de mi capa Bronze


SHOW TABLES IN bootcamp.bronze;

-- COMMAND ----------

--Conteo de registros en mi capa Bronze

SELECT COUNT(*) FROM bootcamp.bronze.properties_bronze

-- COMMAND ----------

-- Creo la capa Silver con comentario aclaratorio
CREATE SCHEMA IF NOT EXISTS bootcamp.silver
COMMENT 'Datos limpios, tipados y deduplicados. Listos para modelar.'

-- COMMAND ----------

-- Creo la capa Gold con comentario aclaratorio
CREATE SCHEMA IF NOT EXISTS bootcamp.gold
COMMENT 'Datos modelados para análisis de negocio. Fact tables y dimensiones.'

-- COMMAND ----------

-- Verifico la existencia de las capas Bronze, Silver y Gold que acabo de crear
SHOW SCHEMAS IN bootcamp

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 - Creación de la tabla Silver

-- COMMAND ----------

-- MAGIC %md
-- MAGIC La capa silver debe contar con datos de:
-- MAGIC - ubicación
-- MAGIC - precio
-- MAGIC - características de la propiedad
-- MAGIC - metadata (source table, timestamp)

-- COMMAND ----------

-- DELTA FORMAT: ACID transactions, schema enforcement, time travel, 
-- efficient MERGE/UPDATE/DELETE, auto-compaction. Crítico para 
-- pipelines ETL robustos: si falla Bronze→Silver, se revierte todo.
-- Sin DELTA: datos corruptos y sin recuperación.

DROP TABLE IF EXISTS bootcamp.silver.propiedades;

CREATE TABLE bootcamp.silver.propiedades (
    propiedad_id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1) COMMENT 'ID único auto-generado',
    partido      STRING COMMENT 'Partido/municipio estandarizado',
    region       STRING COMMENT 'Región: capital federal, gba zona norte/oeste/sur',
    tipo_operacion STRING COMMENT 'alquiler, venta, alquiler_temporario',
    precio       DECIMAL(15,2) COMMENT 'Precio de la propiedad',
    moneda       STRING COMMENT 'USD o ARS',
    expensas     DECIMAL(15,2) COMMENT 'Expensas mensuales',
    ambientes    INT COMMENT 'Cantidad de ambientes',
    metros_cuadrados_totales   DECIMAL(15,2) COMMENT 'Superficie total',
    metros_cuadrados_cubiertos DECIMAL(15,2) COMMENT 'Superficie cubierta',
    antiguedad   INT     COMMENT 'Años de antigüedad (999 si no disponible)',
    cochera      BOOLEAN COMMENT 'Tiene cochera',
    orientacion  STRING COMMENT 'Orientación del inmueble',
    estado       STRING COMMENT 'Estado de la propiedad',
    url          STRING COMMENT 'URL de la propiedad',
    fecha_publicacion DATE COMMENT 'Fecha de publicación',
    precio_por_m2 DECIMAL(15,2) COMMENT 'Precio por metro cuadrado',
    _source_table STRING DEFAULT 'bootcamp.bronze.properties_bronze' COMMENT 'Tabla origen',
    _processing_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP() COMMENT 'Timestamp de procesamiento'
)
USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
COMMENT 'Propiedades inmobiliarias - Capa Silver (datos limpios y validados)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC

-- COMMAND ----------

-- Puedo comprobar que mi capa Silver aún no tiene data cargada.

SELECT * FROM bootcamp.silver.propiedades

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Voy a mi capa Bronze, la anterior a la Silver, y me fijo los _data_types_ asociados a cada campo que la compone. 

-- COMMAND ----------

DESCRIBE bootcamp.bronze.properties_bronze

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Voy a mi capa Silver y elaboro un DESCRIBE EXTENDED para ver metadata completa. Incluyendo TBLPROPERTIES

-- COMMAND ----------

DESCRIBE EXTENDED
bootcamp.silver.propiedades 

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ### *Preguntas de Diseño
-- MAGIC
-- MAGIC
-- MAGIC **Objetivo:**
-- MAGIC
-- MAGIC
-- MAGIC Pensar en decisiones de arquitectura antes de construir el pipeline.
-- MAGIC
-- MAGIC
-- MAGIC **Pregunta:** ¿Por qué vamos a crear vistas temporales (Ejercicio 3.1) antes de insertar en Silver? ¿Qué pasaría si hiciéramos INSERT INTO Silver directamente desde 
-- MAGIC
-- MAGIC Bronze?
-- MAGIC
-- MAGIC
-- MAGIC **Pensá en:**
-- MAGIC
-- MAGIC
-- MAGIC ¿Qué pasa si el CAST falla en mitad de la inserción? 
-- MAGIC
-- MAGIC
-- MAGIC ¿Cómo verificás que los datos transformados son correctos antes de persistirlos?
-- MAGIC
-- MAGIC
-- MAGIC ¿Qué ventaja tiene poder hacer SELECT sobre la vista antes de insertar?
-- MAGIC
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercico 3.1 - Limpieza de datos

-- COMMAND ----------

-- Vista 1: casting básico
-- Convierte campos string a números, rechaza valores inválidos (contienen letras)

CREATE OR REPLACE TEMPORARY VIEW propiedades_clean AS
SELECT
  -- PRECIO: string -> double si contiene solo números
  CASE WHEN precio RLIKE '^[^a-zA-Z]+$' THEN precio::double ELSE NULL END AS precio,
  moneda,
  -- AMBIENTES: string -> double si es numérico
  CASE WHEN ambientes RLIKE '^[^a-zA-Z]+$' THEN ambientes::double ELSE NULL END AS ambientes,
  -- METROS TOTALES: string -> double si es numérico
  CASE WHEN metros_cuadrados_totales RLIKE '^[^a-zA-Z]+$' THEN metros_cuadrados_totales::double ELSE NULL END AS metros_cuadrados_totales,
  -- METROS CUBIERTOS: string -> double si es numérico
  CASE WHEN metros_cuadrados_cubiertos RLIKE '^[^a-zA-Z]+$' THEN metros_cuadrados_cubiertos::double ELSE NULL END AS metros_cuadrados_cubiertos,
  -- ANTIGÜEDAD: string -> double si es numérico
  CASE WHEN antiguedad RLIKE '^[^a-zA-Z]+$' THEN antiguedad::double ELSE NULL END AS antiguedad,
  tipo_de_operacion, id, ubicacion, numero, calle, expensas,
  orientacion_cardinal, orientacion_inmueble, piso, cochera, estado,
  tipo_vendedor, url, zona, fecha, hora
FROM bootcamp.bronze.properties_bronze;

-- COMMAND ----------

-- Vista 2: filtro de outliers por percentiles
-- Elimina precios extremos: mantiene entre p01 y p99 (descarta 1% arriba y abajo)

CREATE OR REPLACE TEMPORARY VIEW propiedades_clean_2 AS (
  WITH limites AS (
    -- Calcula percentil 1 y 99 agrupado por moneda y tipo de operación
    SELECT moneda, tipo_de_operacion,
      PERCENTILE(precio, 0.01) AS p01,  -- Límite inferior (1% más bajo)
      PERCENTILE(precio, 0.99) AS p99   -- Límite superior (1% más alto)
    FROM propiedades_clean
    WHERE precio > 0
      AND moneda IN ('USD', 'ARS')
      AND tipo_de_operacion IN ('venta', 'alquiler')
    GROUP BY moneda, tipo_de_operacion
  )
  -- Mantiene solo registros dentro del rango de percentiles
  SELECT p.*
  FROM propiedades_clean p
  JOIN limites l
    ON p.moneda = l.moneda
    AND p.tipo_de_operacion = l.tipo_de_operacion
  WHERE p.precio BETWEEN l.p01 AND l.p99
);

-- COMMAND ----------

-- Vista 3: limpieza detallada
-- Validaciones específicas por campo + filtros de ubicación geográfica

CREATE OR REPLACE TEMP VIEW bronze_EDA AS (
  SELECT
    edl.id, edl.ubicacion,
    -- PRECIO: valida formato numérico y rango 0-2.1B
    CASE
      WHEN edl.precio = 'NaN' OR edl.precio NOT RLIKE '^-?[0-9]+\.?[0-9]*$' THEN NULL
      WHEN edl.precio::float BETWEEN 0 AND 2147483648 THEN edl.precio::float
      ELSE NULL
    END AS precio,
    -- NÚMERO: valida rango -10k a 50k (típico direcciones GBA)
    CASE
      WHEN edl.numero = 'NaN' OR edl.numero NOT RLIKE '^-?[0-9]+\.?[0-9]*$' THEN NULL
      WHEN edl.numero::float BETWEEN -10000 AND 50000 THEN edl.numero::float
      ELSE NULL
    END AS numero,
    edl.calle,
    -- EXPENSAS: valida rango 0-20M (costo mantenimiento mensual)
    CASE
      WHEN edl.expensas = 'NaN' OR edl.expensas NOT RLIKE '^-?[0-9]+\.?[0-9]*$' THEN NULL
      WHEN edl.expensas::float BETWEEN 0 AND 20000000 THEN edl.expensas::float
      ELSE NULL
    END AS expensas,
    edl.tipo_de_operacion,
    -- MONEDA: normaliza variaciones (dolares/USD -> 'USD', pesos/ARS -> 'ARS')
    CASE
      WHEN lower(edl.moneda) LIKE '%dolares%' THEN 'USD'
      WHEN lower(edl.moneda) LIKE '%us%' THEN 'USD'
      WHEN lower(edl.moneda) LIKE '%pesos%' THEN 'ARS'
      WHEN lower(edl.moneda) LIKE '%ars%' THEN 'ARS'
      ELSE edl.moneda
    END AS moneda,
    -- AMBIENTES: valida formato numérico
    CASE
      WHEN edl.ambientes = 'NaN' OR edl.ambientes NOT RLIKE '^-?[0-9]+\.?[0-9]*$' THEN NULL
      ELSE edl.ambientes::float
    END AS ambientes,
    -- METROS TOTALES: valida formato numérico
    CASE
      WHEN edl.metros_cuadrados_totales = 'NaN' OR edl.metros_cuadrados_totales NOT RLIKE '^-?[0-9]+\.?[0-9]*$' THEN NULL
      ELSE edl.metros_cuadrados_totales::decimal
    END AS metros_cuadrados_totales,
    -- METROS CUBIERTOS: valida formato numérico
    CASE
      WHEN edl.metros_cuadrados_cubiertos = 'NaN' OR edl.metros_cuadrados_cubiertos NOT RLIKE '^-?[0-9]+\.?[0-9]*$' THEN NULL
      ELSE edl.metros_cuadrados_cubiertos::decimal
    END AS metros_cuadrados_cubiertos,
    edl.orientacion_cardinal, edl.orientacion_inmueble,
    -- PISO: valida NULL y 'NaN'
    CASE
      WHEN edl.piso IS NULL THEN NULL
      WHEN edl.piso = 'NaN' THEN NULL
      ELSE edl.piso::float
    END AS piso,
    -- COCHERA: binario (1 si tiene, NULL si no)
    CASE WHEN edl.cochera = 'tiene' THEN 1 ELSE NULL END AS cochera,
    edl.antiguedad, edl.estado, edl.tipo_vendedor, edl.url, edl.zona,
    -- FECHA: convierte a DATE, usa hoy si falta dato válido
    COALESCE(CAST(edl.fecha AS DATE), CURRENT_DATE()) AS fecha
  FROM propiedades_clean_2 edl
  WHERE edl.url RLIKE 'https'  -- Solo URLs válidas con HTTPS
    AND (edl.zona LIKE '%gba%' OR edl.zona LIKE '%caba%' OR edl.zona LIKE '%capital%')  -- GBA, CABA o Capital
    AND edl.zona LIKE '%-%'  -- Zona debe contener guión (formato válido)
    AND LENGTH(edl.zona) < 50  -- Zona no muy larga (descarta mal parseados)
);

SELECT COUNT(*) as registros_bronze_eda FROM bronze_EDA;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercico 3.2 - Limpieza de datos

-- COMMAND ----------

-- MAGIC %md
-- MAGIC El siguiente paso toma como base los datos recabados una vez hecho el _data cleaning_. 
-- MAGIC
-- MAGIC Convierte mi data Bronze Curada en data Silver. 

-- COMMAND ----------

WITH datos_tipados AS (
    SELECT
        LOWER(TRIM(zona)) as zona,
        LOWER(TRIM(tipo_de_operacion)) as tipo_operacion,
        CAST(precio AS DECIMAL(15,2)) as precio,
        moneda,
        COALESCE(CAST(expensas AS DECIMAL(15,2)), 0) as expensas,
        CAST(ambientes AS INT) as ambientes,
        CAST(metros_cuadrados_totales AS DECIMAL(15,2)) as metros_cuadrados_totales,
        CAST(metros_cuadrados_cubiertos AS DECIMAL(15,2)) as metros_cuadrados_cubiertos,
        CASE
            WHEN antiguedad RLIKE '^[0-9]' AND CAST(antiguedad AS FLOAT) BETWEEN 0 AND 200
                 THEN CAST(antiguedad AS INT)
            ELSE 999
        END as antiguedad,
        CASE WHEN cochera = 1 THEN TRUE ELSE FALSE END as cochera,
        COALESCE(TRIM(orientacion_inmueble), '-1') as orientacion,
        COALESCE(TRIM(estado), '-1') as estado,
        url,
        fecha as fecha_publicacion
    FROM bronze_EDA
    WHERE precio > 0
      AND metros_cuadrados_totales > 0
      AND tipo_de_operacion IS NOT NULL
)
SELECT *, typeof(precio) as tipo_precio, typeof(ambientes) as tipo_ambientes
FROM datos_tipados
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC En la siguiente query reviso la cantidad de filas duplicadas que aparecen en mi base de _datos tipados_.
-- MAGIC La clave está en la CTE datos deduplicados, donde tomo una partición por URL. 
-- MAGIC Si un URL tiene más de un registro (independientemente del precio), es considerado duplicado.

-- COMMAND ----------

WITH datos_tipados AS (
    SELECT
        LOWER(TRIM(zona)) as zona,
        LOWER(TRIM(tipo_de_operacion)) as tipo_operacion,
        CAST(precio AS DECIMAL(15,2)) as precio,
        moneda,
        COALESCE(CAST(expensas AS DECIMAL(15,2)), 0) as expensas,
        CAST(ambientes AS INT) as ambientes,
        CAST(metros_cuadrados_totales AS DECIMAL(15,2)) as metros_cuadrados_totales,
        CAST(metros_cuadrados_cubiertos AS DECIMAL(15,2)) as metros_cuadrados_cubiertos,
        CASE
            WHEN antiguedad RLIKE '^[0-9]' AND CAST(antiguedad AS FLOAT) BETWEEN 0 AND 200
                 THEN CAST(antiguedad AS INT)
            ELSE 999
        END as antiguedad,
        CASE WHEN cochera = 1 THEN TRUE ELSE FALSE END as cochera,
        COALESCE(TRIM(orientacion_inmueble), '-1') as orientacion,
        COALESCE(TRIM(estado), '-1') as estado,
        url,
        fecha as fecha_publicacion
    FROM bronze_EDA
    WHERE precio > 0
      AND metros_cuadrados_totales > 0
      AND tipo_de_operacion IS NOT NULL
),
datos_deduplicados AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY precio, url ORDER BY precio) as rn
    FROM datos_tipados
)
SELECT
    COUNT(*) as total,
    COUNT(CASE WHEN rn = 1 THEN 1 END) as unicos,
    COUNT(CASE WHEN rn > 1 THEN 1 END) as duplicados
FROM datos_deduplicados;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Ahora vamos a impactar la capa Silver con todos los ajustes que fui identificando como necesarios en las CTE´s anteriores

-- COMMAND ----------

INSERT INTO bootcamp.silver.propiedades (
    partido, region, tipo_operacion, precio, moneda, expensas,
    ambientes, metros_cuadrados_totales, metros_cuadrados_cubiertos,
    antiguedad, cochera, orientacion, estado, url, fecha_publicacion,
    precio_por_m2, _source_table, _processing_timestamp
)
WITH datos_tipados AS (
    SELECT
        LOWER(TRIM(zona)) as zona,
        LOWER(TRIM(tipo_de_operacion)) as tipo_operacion,
        CAST(precio AS DECIMAL(15,2)) as precio,
        moneda,
        COALESCE(CAST(expensas AS DECIMAL(15,2)), 0) as expensas,
        CAST(ambientes AS INT) as ambientes,
        CAST(metros_cuadrados_totales AS DECIMAL(15,2)) as metros_cuadrados_totales,
        CAST(metros_cuadrados_cubiertos AS DECIMAL(15,2)) as metros_cuadrados_cubiertos,
        CASE
            WHEN antiguedad RLIKE '^[0-9]' AND CAST(antiguedad AS FLOAT) BETWEEN 0 AND 200
                 THEN CAST(antiguedad AS INT)
            ELSE 999
        END as antiguedad,
        CASE WHEN cochera = 1 THEN TRUE ELSE FALSE END as cochera,
        COALESCE(TRIM(orientacion_inmueble), '-1') as orientacion,
        COALESCE(TRIM(estado), '-1') as estado,
        url,
        fecha as fecha_publicacion
    FROM bronze_EDA
    WHERE precio > 0
      AND metros_cuadrados_totales > 0
      AND tipo_de_operacion IS NOT NULL
),
datos_deduplicados AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY precio, url
            ORDER BY precio
        ) as rn
    FROM datos_tipados
),
datos_finales AS (
    SELECT
        CASE
            WHEN zona = 'capital-federal' THEN 'capital federal'
            WHEN zona = 'bsas-gba-norte/vicente-lopez' THEN 'vicente lopez'
            WHEN zona = 'bsas-gba-norte/pilar' THEN 'pilar'
            WHEN zona = 'bsas-gba-norte/tigre' THEN 'tigre'
            WHEN zona = 'bsas-gba-norte/san-isidro' THEN 'san isidro'
            WHEN zona = 'bsas-gba-norte/general-san-martin' THEN 'general san martin'
            WHEN zona = 'bsas-gba-norte/san-fernando' THEN 'san fernando'
            WHEN zona = 'bsas-gba-norte/san-miguel' THEN 'san miguel'
            WHEN zona = 'bsas-gba-norte/malvinas-argentinas' THEN 'malvinas argentinas'
            WHEN zona = 'bsas-gba-norte/escobar' THEN 'escobar'
            WHEN zona = 'bsas-gba-oeste/caseros' THEN 'tres de febrero'
            WHEN zona = 'bsas-gba-oeste/castelar' THEN 'moron'
            WHEN zona = 'bsas-gba-oeste/general-rodriguez' THEN 'general rodriguez'
            WHEN zona = 'bsas-gba-oeste/hurlingham' THEN 'hurlingham'
            WHEN zona = 'bsas-gba-oeste/ituzaingo' THEN 'ituzaingo'
            WHEN zona = 'bsas-gba-oeste/la-matanza' THEN 'la matanza'
            WHEN zona = 'bsas-gba-oeste/merlo' THEN 'merlo'
            WHEN zona = 'bsas-gba-oeste/moreno' THEN 'moreno'
            WHEN zona = 'bsas-gba-oeste/moron' THEN 'moron'
            WHEN zona = 'bsas-gba-oeste/tres-de-febrero' THEN 'tres de febrero'
            WHEN zona = 'bsas-gba-sur/almirante-brown' THEN 'almirante brown'
            WHEN zona = 'bsas-gba-sur/avellaneda' THEN 'avellaneda'
            WHEN zona = 'bsas-gba-sur/berazategui' THEN 'berazategui'
            WHEN zona = 'bsas-gba-sur/esteban-echeverria' THEN 'esteban echeverria'
            WHEN zona = 'bsas-gba-sur/ezeiza' THEN 'ezeiza'
            WHEN zona = 'bsas-gba-sur/florencio-varela' THEN 'florencio varela'
            WHEN zona = 'bsas-gba-sur/lanus' THEN 'lanus'
            WHEN zona = 'bsas-gba-sur/la-plata' THEN 'la plata'
            WHEN zona = 'bsas-gba-sur/lomas-de-zamora' THEN 'lomas de zamora'
            WHEN zona = 'bsas-gba-sur/quilmes' THEN 'quilmes'
            WHEN zona RLIKE 'vicente-lopez' THEN 'vicente lopez'
            WHEN zona RLIKE 'pilar' THEN 'pilar'
            WHEN zona RLIKE 'general-san-martin' THEN 'general san martin'
            WHEN zona RLIKE 'tigre' THEN 'tigre'
            WHEN zona RLIKE 'san-fernando' THEN 'san fernando'
            WHEN zona RLIKE 'san-miguel' THEN 'san miguel'
            WHEN zona RLIKE 'malvinas-argentinas' THEN 'malvinas argentinas'
            WHEN zona RLIKE 'escobar' THEN 'escobar'
            WHEN zona RLIKE 'caseros' THEN 'tres de febrero'
            WHEN zona RLIKE 'castelar' THEN 'moron'
            WHEN zona RLIKE 'general-rodriguez' THEN 'general rodriguez'
            WHEN zona RLIKE 'hurlingham' THEN 'hurlingham'
            WHEN zona RLIKE 'ituzaingo' THEN 'ituzaingo'
            WHEN zona RLIKE 'la-matanza' THEN 'la matanza'
            WHEN zona RLIKE 'merlo' THEN 'merlo'
            WHEN zona RLIKE 'moreno' THEN 'moreno'
            WHEN zona RLIKE 'moron' THEN 'moron'
            WHEN zona RLIKE 'tres-de-febrero' THEN 'tres de febrero'
            WHEN zona RLIKE 'almirante-brown' THEN 'almirante brown'
            WHEN zona RLIKE 'avellaneda' THEN 'avellaneda'
            WHEN zona RLIKE 'berazategui' THEN 'berazategui'
            WHEN zona RLIKE 'esteban-echeverria' THEN 'esteban echeverria'
            WHEN zona RLIKE 'ezeiza' THEN 'ezeiza'
            WHEN zona RLIKE 'florencio-varela' THEN 'florencio varela'
            WHEN zona RLIKE 'lanus' THEN 'lanus'
            WHEN zona RLIKE 'la-plata' THEN 'la plata'
            WHEN zona RLIKE 'lomas-de-zamora' THEN 'lomas de zamora'
            WHEN zona RLIKE 'quilmes' THEN 'quilmes'
            WHEN zona = 'gba-zona-norte--vicente-lopez' THEN 'vicente lopez'
            WHEN zona = 'gba-zona-norte--pilar' THEN 'pilar'
            WHEN zona = 'gba-zona-norte--san-isidro' THEN 'san isidro'
            WHEN zona = 'gba-zona-norte--tigre' THEN 'tigre'
            WHEN zona = 'gba-zona-norte--san-fernando' THEN 'san fernando'
            WHEN zona = 'gba-zona-norte--san-miguel' THEN 'san miguel'
            WHEN zona = 'gba-zona-norte--malvinas-argentinas' THEN 'malvinas argentinas'
            WHEN zona = 'gba-zona-norte--escobar' THEN 'escobar'
            WHEN zona = 'gba-zona-norte--general-san-martin' THEN 'general san martin'
            WHEN zona = 'gba-zona-oeste--general-rodriguez' THEN 'general rodriguez'
            WHEN zona = 'gba-zona-oeste--hurlingham' THEN 'hurlingham'
            WHEN zona = 'gba-zona-oeste--ituzaingo' THEN 'ituzaingo'
            WHEN zona = 'gba-zona-oeste--la-matanza' THEN 'la matanza'
            WHEN zona = 'gba-zona-oeste--merlo' THEN 'merlo'
            WHEN zona = 'gba-zona-oeste--moreno' THEN 'moreno'
            WHEN zona = 'gba-zona-oeste--moron' THEN 'moron'
            WHEN zona = 'gba-zona-oeste--tres-de-febrero' THEN 'tres de febrero'
            WHEN zona = 'gba-zona-sur--almirante-brown' THEN 'almirante brown'
            WHEN zona = 'gba-zona-sur--avellaneda' THEN 'avellaneda'
            WHEN zona = 'gba-zona-sur--berazategui' THEN 'berazategui'
            WHEN zona = 'gba-zona-sur--esteban-echeverria' THEN 'esteban echeverria'
            WHEN zona = 'gba-zona-sur--ezeiza' THEN 'ezeiza'
            WHEN zona = 'gba-zona-sur--florencio-varela' THEN 'florencio varela'
            WHEN zona = 'gba-zona-sur--lanus' THEN 'lanus'
            WHEN zona = 'gba-zona-sur--la-plata' THEN 'la plata'
            WHEN zona = 'gba-zona-sur--lomas-de-zamora' THEN 'lomas de zamora'
            WHEN zona = 'gba-zona-sur--quilmes' THEN 'quilmes'
            ELSE 'no especifica'
        END as partido,
        CASE
            WHEN zona IS NULL THEN 'no especifica'
            WHEN zona = 'capital-federal' THEN 'capital federal'
            WHEN zona LIKE 'bsas-gba-norte/%' THEN 'gba zona norte'
            WHEN zona LIKE 'bsas-gba-oeste/%' THEN 'gba zona oeste'
            WHEN zona LIKE 'bsas-gba-sur/%' THEN 'gba zona sur'
            WHEN zona LIKE 'gba-zona-norte--%' THEN 'gba zona norte'
            WHEN zona LIKE 'gba-zona-oeste--%' THEN 'gba zona oeste'
            WHEN zona LIKE 'gba-zona-sur--%' THEN 'gba zona sur'
            ELSE zona
        END as region,
        tipo_operacion, precio, moneda, expensas, ambientes,
        metros_cuadrados_totales, metros_cuadrados_cubiertos,
        antiguedad, cochera, orientacion, estado, url, fecha_publicacion,
        ROUND(precio / metros_cuadrados_totales, 2) as precio_por_m2
    FROM datos_deduplicados
    WHERE rn = 1
)
SELECT
    partido, region, tipo_operacion, precio, moneda, expensas,
    ambientes, metros_cuadrados_totales, metros_cuadrados_cubiertos,
    antiguedad, cochera, orientacion, estado, url, fecha_publicacion,
    precio_por_m2,
    'bootcamp.bronze.properties_bronze' as _source_table,
    CURRENT_TIMESTAMP() as _processing_timestamp
FROM datos_finales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.3 - Valido datos insertados en cada capa

-- COMMAND ----------

SELECT 'Bronze' as capa, COUNT(*) as registros
FROM bootcamp.bronze.properties_bronze
UNION ALL
SELECT 'Silver' as capa, COUNT(*) as registros
FROM bootcamp.silver.propiedades;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.4 - Verifico calidad de datos en **Silver**

-- COMMAND ----------

SELECT 
COUNT(*) AS total_propiedades,
COUNT(CASE WHEN precio <=0 THEN 1 END) AS precio_no_valido,
COUNT(CASE WHEN metros_cuadrados_totales <=0 THEN 1 END) AS metros_cuadrados_no_validos,
COUNT(CASE WHEN antiguedad = 999 THEN 1 END) AS antiguedad_no_valida,
COUNT(CASE WHEN partido IS NULL THEN 1 END) AS partido_vacio
FROM bootcamp.silver.propiedades

-- COMMAND ----------

SELECT
    COUNT(*) as total_silver,
    COUNT(CASE WHEN precio <= 0 THEN 1 END) as precio_invalido,
    COUNT(CASE WHEN metros_cuadrados_totales <= 0 THEN 1 END) as m2_invalido,
    COUNT(CASE WHEN antiguedad = 999 THEN 1 END) as antiguedad_desconocida,
    COUNT(CASE WHEN partido IS NULL OR partido = '' THEN 1 END) as partido_vacio,
    COUNT(CASE WHEN precio_por_m2 IS NULL THEN 1 END) as precio_m2_nulo
FROM bootcamp.silver.propiedades;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## ⚠️ Problemas críticos a detectar:
-- MAGIC
-- MAGIC 1. **PARTITION BY incorrecto**: Cambiar `PARTITION BY precio, url` → `PARTITION BY url`
-- MAGIC    - Actual: cada combinación (precio, url) obtiene rn=1 → no detecta duplicados
-- MAGIC    - Correcto: un URL con múltiples registros obtiene rn=1,2,3... → detecta duplicados
-- MAGIC
-- MAGIC 2. **División por cero en precio_por_m2**: Si `metros_cuadrados_totales` es NULL después del CAST, causará error
-- MAGIC    - WHERE filtra `metros_cuadrados_totales > 0`, pero ¿validar post-CAST?
-- MAGIC    - Considerar: `CASE WHEN metros_cuadrados_totales > 0 THEN ROUND(...) ELSE NULL END`
-- MAGIC
-- MAGIC 3. **Filtros incompletos en datos_finales**: 
-- MAGIC    - ✅ Filtra rn=1 (debería estar en WHERE, no implícito)
-- MAGIC    - ❌ No valida: `metros_cuadrados_cubiertos > 0`, `precio_por_m2` outliers, `partido != 'no especifica'`, fechas válidas
-- MAGIC    - Considerar agregar validaciones antes del INSERT a silver

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 4.2: Ranking de partidos por precio
-- MAGIC

-- COMMAND ----------

WITH precios_partido AS (
    SELECT
        partido,
        tipo_operacion,
        moneda,
        COUNT(*) as total_propiedades,
        ROUND(AVG(precio), 2) as precio_promedio,
        ROUND(AVG(precio_por_m2), 2) as precio_m2_promedio
    FROM bootcamp.silver.propiedades
    GROUP BY partido, tipo_operacion, moneda
    HAVING COUNT(*) >= 10
)
SELECT
    partido,
    tipo_operacion,
    moneda,
    total_propiedades,
    precio_promedio,
    precio_m2_promedio,
    ROW_NUMBER() OVER (
        PARTITION BY tipo_operacion, moneda
        ORDER BY precio_promedio DESC
    ) as ranking
FROM precios_partido
ORDER BY tipo_operacion, moneda, ranking
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 4.3: Distribución por ambientes
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT
    ambientes,
    tipo_operacion,
    moneda,
    COUNT(*) as total_propiedades,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY tipo_operacion, moneda), 2) as pct_del_total,
    ROUND(AVG(precio), 2) as precio_promedio,
    ROUND(AVG(metros_cuadrados_totales), 2) as m2_promedio
FROM bootcamp.silver.propiedades
WHERE ambientes IS NOT NULL AND ambientes > 0
GROUP BY ambientes, tipo_operacion, moneda
ORDER BY tipo_operacion, moneda, ambientes;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Ejercicios Parte 5: Verificar el Pipeline Completo
-- MAGIC
-- MAGIC Las queries de Parte 4 son el tipo de análisis que un área de negocio correría sobre sus datos. En Semana 4 vamos a modelar la capa Gold para que cada departamento tenga su propio data mart gobernado — donde pueden generar sus métricas sin tocar Silver directamente.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 5.1 - Resumen de objetos por capa
-- MAGIC

-- COMMAND ----------

SELECT 'BRONZE' as capa, table_name, table_type
FROM bootcamp.information_schema.tables
WHERE table_schema = 'bronze'

UNION ALL

SELECT 'SILVER' as capa, table_name, table_type
FROM bootcamp.information_schema.tables
WHERE table_schema = 'silver'

UNION ALL

SELECT 'GOLD' as capa, table_name, table_type
FROM bootcamp.information_schema.tables
WHERE table_schema = 'gold'

ORDER BY capa, table_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 5.2 - Resumen de registros por capa
-- MAGIC

-- COMMAND ----------

SELECT 'Bronze (properties_bronze)' as tabla, COUNT(*) as registros
FROM bootcamp.bronze.properties_bronze

UNION ALL

SELECT 'Silver (propiedades)' as tabla, COUNT(*) as registros
FROM bootcamp.silver.propiedades;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 5.3 - Encontrar registros filtrados por el pipeline
-- MAGIC

-- COMMAND ----------

SELECT
    'precio <= 0' as motivo_filtro,
    COUNT(*) as registros_excluidos
FROM bootcamp.bronze.properties_bronze
WHERE CAST(precio AS DOUBLE) <= 0 OR precio IS NULL

UNION ALL

SELECT
    'm2 <= 0' as motivo_filtro,
    COUNT(*) as registros_excluidos
FROM bootcamp.bronze.properties_bronze
WHERE CAST(metros_cuadrados_totales AS DOUBLE) <= 0 OR metros_cuadrados_totales IS NULL

UNION ALL

SELECT
    'tipo_operacion NULL' as motivo_filtro,
    COUNT(*) as registros_excluidos
FROM bootcamp.bronze.properties_bronze
WHERE tipo_de_operacion IS NULL

UNION ALL

SELECT
    'zona no mapeada' as motivo_filtro,
    COUNT(*) as registros_excluidos
FROM bootcamp.bronze.properties_bronze
WHERE zona IS NULL OR zona = ''

UNION ALL

SELECT
    'TOTAL Bronze' as motivo_filtro,
    COUNT(*) as registros_excluidos
FROM bootcamp.bronze.properties_bronze;
