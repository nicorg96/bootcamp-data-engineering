-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Ejercicios Semana 5: Facts, Dimensions, SCDs y Construcción del Modelo

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Prerequisito

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Tener bootcamp.silver.propiedades poblada (resultado de Semana 3-4)

-- COMMAND ----------

SELECT COUNT(*) 
FROM bootcamp.silver.propiedades;


-- COMMAND ----------

DESCRIBE TABLE bootcamp.silver.propiedades;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.1: Clasificar campos como Fact o Dimension

-- COMMAND ----------

SELECT
COUNT(*) AS total_filas,
COUNT(DISTINCT(partido)) AS partidos_distintos,
COUNT(DISTINCT(tipo_operacion)) AS tipos_de_operacion,
COUNT(DISTINCT(estado)) AS estados_distintos,
COUNT(DISTINCT(moneda)) AS monedas_distintas,
COUNT(DISTINCT(precio)) AS precios_distintos,
COUNT(DISTINCT(metros_cuadrados_totales)) AS metros_cuadrados_totales_distintos,
COUNT(DISTINCT(url)) AS urls_distintas
FROM bootcamp.silver.propiedades




-- COMMAND ----------

-- MAGIC %md
-- MAGIC Acá vale la pena llevar a dimensiones específicas los partidos, el tipo de operación, estados, monedas y listo.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.2: Degenerate Dimension — ¿cuándo SÍ y cuándo NO?

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Degenerate Dimension
-- MAGIC
-- MAGIC Atributo descriptivo que vive en la fact table sin tabla propia.
-- MAGIC
-- MAGIC **SÍ** → alta cardinalidad + sin atributos propios (ej: url, nro_factura)  
-- MAGIC **NO** → tiene atributos descriptivos dependientes (ej: moneda con nombre, símbolo, país)
-- MAGIC
-- MAGIC **Criterio:** no es cardinalidad, es si el campo "abre" una tabla con vida propia.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.3: SK vs BK — ¿Por qué necesitamos ambas?
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Business Key (BK):** identificador natural del negocio (ej: "Montevideo"). 
-- MAGIC **Surrogate Key (SK):** ID numérico artificial generado por el sistema (IDENTITY/MD5).
-- MAGIC
-- MAGIC ### El problema de usar solo BK como PK/FK:
-- MAGIC - **(a) Cambio de nombre** → hay que actualizar la FK en millones de filas de la fact
-- MAGIC - **(b) SCD2** → no podés tener dos versiones del mismo partido (colisión de PK)
-- MAGIC - **(c) JOIN compuesto** → si la BK es multi-campo, el JOIN se complica y pierde performance
-- MAGIC
-- MAGIC ### Por qué el SK resuelve los tres:
-- MAGIC - **Estabilidad:** el SK no cambia aunque cambie el nombre del negocio → fact intacta
-- MAGIC - **SCD2:** cada versión histórica recibe su propio SK → sin colisión, historial limpio
-- MAGIC - **JOIN simple:** siempre un único entero como FK → queries más claras y performantes
-- MAGIC
-- MAGIC ### Regla: ambas conviven
-- MAGIC La BK se conserva en la dim para auditoría y reconciliación con fuentes.  
-- MAGIC La SK es la que viaja como FK a la fact table.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.4: Árbol de decisión SCD

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **(a) Typo en nombre de partido → SCD Tipo 1**
-- MAGIC Es una corrección de error, no un cambio de negocio. Se sobrescribe el valor incorrecto por el correcto, sin conservar historial, ya que el dato anterior nunca fue válido.
-- MAGIC
-- MAGIC **(b) Partido cambia de región administrativa → SCD Tipo 2**
-- MAGIC Es un cambio real de negocio y se necesita reconstruir a qué región pertenecía el partido en cada momento. Se agrega una nueva fila con `valid_from`/`valid_to` (o `is_current`), preservando la fila anterior intacta para mantener el historial completo.
-- MAGIC
-- MAGIC **(c) Barrio cambia de nombre → SCD Tipo 3**
-- MAGIC Solo se necesita el valor inmediatamente anterior, no el historial completo. Se agrega una columna `nombre_anterior` junto al valor actual. Limitación: si hubiera un segundo cambio de nombre, se perdería el primer valor histórico.
-- MAGIC
-- MAGIC **(d) Reclasificación de tipo de operación → SCD Tipo 1**
-- MAGIC Es una corrección de taxonomía que debe aplicarse retroactivamente: los reportes viejos deben reflejar el nombre nuevo. Se sobrescribe el valor en todos los registros, sin distinguir entre "antes" y "después".
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC **Criterio general:** la pregunta clave para elegir entre Tipo 1 y Tipo 2 es si necesito reconstruir cómo se veía el dato en un momento pasado. Si no (error o redefinición retroactiva) → Tipo 1. Si sí (evento de negocio con vigencia temporal) → Tipo 2.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.5: SCD Type 1 — Overwrite con MERGE

-- COMMAND ----------



-- ============================================
-- PASO 0: Ver el estado actual (para comparar antes/después)
-- ============================================

SELECT COUNT(*) AS total_filas_antes
FROM bootcamp.gold.dim_zona;

-- Vistazo a las filas que vamos a corregir
SELECT *
FROM bootcamp.gold.dim_zona
WHERE region = 'gba zona norte';


-- COMMAND ----------


-- ============================================
-- PASO 0: dejar una fila por BK
-- ============================================
-- dim_zona venía de la semana 4 con la carga duplicada (62 filas para 31 partido+region) y el MERGE
-- falla si una fila destino matchea con más de una fila origen. Me quedo con una fila por BK;
-- en el 2.1 la reconstruyo entera con su DDL definitivo.
CREATE OR REPLACE TABLE bootcamp.gold.dim_zona AS
SELECT * FROM bootcamp.gold.dim_zona
QUALIFY ROW_NUMBER() OVER (PARTITION BY partido, region ORDER BY zona_id) = 1;

-- COMMAND ----------

-- ============================================
-- PASO 1: Crear vista staging con datos corregidos
-- ============================================

CREATE OR REPLACE TEMP VIEW stg_dim_zona_corregida AS
SELECT 
zona_id,
partido,
region,
CASE 
        WHEN region = 'gba zona norte' AND ciudad ='GBA' THEN 'Gran Buenos Aires'
        ELSE ciudad
    END AS ciudad, 
    -- me centro en los registros de region 'GBA zona norte' y ciudad 'GBA', para esos registros cambio el valor de ciudad por 'Gran Buenos Aires'
provincia,
pais,
_created_at
FROM bootcamp.gold.dim_zona;


-- Verificación rápida de la vista staging
SELECT *
FROM stg_dim_zona_corregida WHERE region = 'gba zona norte';



-- COMMAND ----------


-- ============================================
-- PASO 2: MERGE — SCD Type 1 (solo UPDATE, nunca INSERT)
-- ============================================
MERGE INTO bootcamp.gold.dim_zona AS target
USING stg_dim_zona_corregida AS source
ON target.partido = source.partido 
   AND target.region = source.region        -- matcheo por BK completo
WHEN MATCHED AND target.ciudad <> source.ciudad THEN 
    UPDATE SET 
        target.ciudad = source.ciudad
        -- target.updated_at = current_timestamp()  -- opcional, si tenés auditoría
-- NOTA: NO hay WHEN NOT MATCHED THEN INSERT
-- Eso es justamente lo que diferencia SCD1 de SCD2 acá:
-- no queremos crear una fila nueva, solo pisar la existente.
;

-- COMMAND ----------

-- ============================================
-- PASO 3: Verificar que no se crearon filas nuevas
-- ============================================
SELECT COUNT(*) AS total_filas_despues
FROM bootcamp.gold.dim_zona;
-- Este COUNT debe ser IGUAL al de "total_filas_antes"

-- Verificar que el valor efectivamente se actualizó
SELECT *
FROM bootcamp.gold.dim_zona
WHERE region = 'gba zona norte';
-- ciudad debería decir ahora 'Gran Buenos Aires', sin filas duplicadas por partido

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.6: SCD Type 2 — Crear tabla con columnas de historización

-- COMMAND ----------

CREATE OR REPLACE TABLE bootcamp.gold.dim_zona_scd2 (
    zona_id     BIGINT GENERATED ALWAYS AS IDENTITY,
    partido     STRING,
    region      STRING,
    ciudad      STRING,
    provincia   STRING,
    pais        STRING,
    valid_from  TIMESTAMP,
    valid_to    TIMESTAMP DEFAULT '9999-12-31',
    is_current  BOOLEAN DEFAULT TRUE
)
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');

-- COMMAND ----------

INSERT INTO bootcamp.gold.dim_zona_scd2 
    (partido,region,ciudad,provincia,pais, valid_from, valid_to, is_current)
SELECT DISTINCT
    partido,
    region,
     CASE 
        WHEN region = 'capital federal' THEN 'CABA'
        ELSE 'GBA'
    END as ciudad,
    'Buenos Aires' as provincia,
    'Argentina' as pais,
    current_timestamp(),        -- ¿qué función para "ahora"?
    '9999-12-31',        -- ¿qué literal de fecha convenida?
    TRUE         -- ¿qué valor booleano?
FROM bootcamp.silver.propiedades
WHERE partido IS NOT NULL;


-- COMMAND ----------

select * 
from bootcamp.gold.dim_zona_scd2
limit 10

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.7: SCD Type 2 — Historizar un cambio (manual)

-- COMMAND ----------

UPDATE bootcamp.gold.dim_zona_scd2
SET valid_to = CURRENT_TIMESTAMP(),
is_current = FALSE
WHERE partido = 'capital federal'
AND is_current = TRUE


-- COMMAND ----------

INSERT INTO bootcamp.gold.dim_zona_scd2
(partido, region, ciudad, valid_from, valid_to, is_current)
VALUES (
'capital federal',
'capital federal',
'Buenos Aires',
CURRENT_TIMESTAMP(),
'9999-12-31', TRUE
)


-- COMMAND ----------

 SELECT * 
 FROM bootcamp.gold.dim_zona_scd2
 WHERE partido = 'capital federal'
 ORDER BY valid_from

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.8: SCD Type 2 — Historizar con MERGE (masivo)

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW stg_dim_zona_scd2_masivo AS
SELECT * FROM VALUES
    ('palermo', 'capital federal', 'CABA Sur', 'Buenos Aires', 'Argentina'),
    ('barrio nuevo', 'capital federal', 'CABA', 'Buenos Aires', 'Argentina')
AS t(partido, region, ciudad, provincia, pais);

SELECT *
FROM stg_dim_zona_scd2_masivo

-- COMMAND ----------

MERGE INTO bootcamp.gold.dim_zona_scd2 AS target
USING stg_dim_zona_scd2_masivo AS source
ON target.partido = source.partido
   AND target.region = source.region
   AND target.is_current = TRUE
WHEN MATCHED AND target.ciudad != source.ciudad THEN
    UPDATE SET 
        target.valid_to = current_timestamp(),
        target.is_current = FALSE
WHEN NOT MATCHED THEN
    INSERT (partido, region, ciudad, provincia, pais,valid_from, valid_to, is_current)
    VALUES (
        source.partido,
        source.region,
        source.ciudad,
        source.provincia,
        source.pais,
        current_timestamp(),
        '9999-12-31',
        TRUE
    );

-- COMMAND ----------

SELECT * 
FROM bootcamp.gold.dim_zona_scd2
WHERE partido IN ('palermo','barrio nuevo')

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.9: SCD Type 3 — Guardar valor anterior con MERGE

-- COMMAND ----------

CREATE OR REPLACE TABLE bootcamp.gold.dim_zona_scd3 (
    zona_id     BIGINT GENERATED ALWAYS AS IDENTITY,
    partido     STRING NOT NULL,
    region      STRING NOT NULL,
    ciudad      STRING,
    ciudad_anterior STRING,
    fecha_ultima_actualizacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');

-- COMMAND ----------

INSERT INTO  bootcamp.gold.dim_zona_scd3
(partido, region, ciudad)
SELECT DISTINCT 
partido, 
region,
CASE WHEN region = 'capital federal'
THEN 'CABA' ELSE 'GBA' END

FROM bootcamp.silver.propiedades
WHERE partido IS NOT NULL;




-- COMMAND ----------

SELECT *
FROM bootcamp.gold.dim_zona_scd3

-- COMMAND ----------

-- Paso 0 — Crear fuente de cambios simulada
CREATE OR REPLACE TEMP VIEW source_cambios AS
SELECT
  partido,
  region,
  CASE 
    -- Simulamos que 2 zonas existentes cambiaron de ciudad
    WHEN partido = 'la matanza' THEN 'GBA Oeste'
    WHEN partido = 'vicente lopez' THEN 'GBA Norte'
    ELSE ciudad
  END AS ciudad_nueva
FROM bootcamp.gold.dim_zona_scd3
WHERE partido IN ('la matanza', 'vicente lopez')

UNION ALL

-- Simulamos una zona nueva que no existe todavía (para el NOT MATCHED)
SELECT 'tigre' AS partido, 'gba' AS region, 'GBA Norte' AS ciudad_nueva;

-- COMMAND ----------

MERGE INTO bootcamp.gold.dim_zona_scd3 AS target
USING source_cambios AS source
ON target.partido = source.partido
AND target.region = source.region
WHEN MATCHED
AND target.ciudad != source.ciudad_nueva
THEN UPDATE SET
ciudad_anterior = target.ciudad,
ciudad = source.ciudad_nueva,
fecha_ultima_actualizacion = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
INSERT (partido, region, ciudad)
VALUES (source.partido,
source.region, source.ciudad_nueva);

-- COMMAND ----------

SELECT * 
FROM bootcamp.gold.dim_zona_scd3


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 1.10 — Trade-off: ¿SCD2 para todo?
-- MAGIC
-- MAGIC **Contexto:** 4 dimensiones candidatas — `dim_zona` (65 valores), `dim_tipo_operacion` (9 valores), `dim_caracteristicas`, `dim_tiempo`.
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC ### dim_zona → **SCD2**
-- MAGIC
-- MAGIC Los partidos pueden ser reasignados administrativamente a otra región. Es un cambio real
-- MAGIC de negocio, no una corrección de dato, y los reportes históricos necesitan reflejar la
-- MAGIC región vigente *al momento del hecho*, no la región actual.
-- MAGIC
-- MAGIC - **(a) ¿Cambia?**
-- MAGIC   Sí, aunque con baja frecuencia.
-- MAGIC
-- MAGIC - **(b) ¿Se necesita histórico?**
-- MAGIC   Sí. Con SCD1, una reasignación de región recalcularía retroactivamente todos los reportes
-- MAGIC   ya publicados, rompiendo comparativas interanuales e intermensuales de KPIs explicados
-- MAGIC   por zona.
-- MAGIC
-- MAGIC - **(c) ¿Vale el costo?**
-- MAGIC   Sí. Con 65 valores base y cambios poco frecuentes, el crecimiento de filas por
-- MAGIC   versionado es marginal frente al beneficio de preservar la consistencia histórica.
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC ### dim_tipo_operacion → **SCD1**
-- MAGIC
-- MAGIC Con solo 9 valores y cambios casi inexistentes, cuando ocurre un cambio suele tratarse
-- MAGIC de una corrección de nombre (dato mal cargado), no de un evento de negocio.
-- MAGIC
-- MAGIC - **(a) ¿Cambia?**
-- MAGIC   Prácticamente nunca.
-- MAGIC
-- MAGIC - **(b) ¿Se necesita histórico?**
-- MAGIC   No. Al ser una corrección, el objetivo es que se propague hacia atrás y unifique
-- MAGIC   el histórico, no que quede fragmentado en versiones.
-- MAGIC
-- MAGIC - **(c) ¿Vale el costo?**
-- MAGIC   No. El mantenimiento de SCD2 no se justifica para un atributo que no representa
-- MAGIC   cambios de negocio reales.
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC ### dim_caracteristicas → **SCD1**
-- MAGIC
-- MAGIC El catálogo de valores ('excelente', 'bueno', 'regular') es estable en sí mismo.
-- MAGIC Hay que distinguir dos problemas diferentes:
-- MAGIC
-- MAGIC   - El **catálogo** (la dimensión) no cambia → sigue SCD1.
-- MAGIC   - El **estado de una propiedad puntual** en el tiempo (ej. pasar de 'regular' a
-- MAGIC     'excelente' tras una renovación) es un problema de modelado de **hechos**
-- MAGIC     (fact table con vigencia temporal), no de la dimensión.
-- MAGIC
-- MAGIC Si el negocio considera que trackear ese cambio aporta valor (ej. medir impacto de
-- MAGIC renovaciones en el precio), se resuelve a nivel de hechos, no aplicando SCD2 sobre
-- MAGIC `dim_caracteristicas`.
-- MAGIC
-- MAGIC - **(a) ¿Cambia?**
-- MAGIC   El catálogo no. Los hechos asociados a cada propiedad, sí.
-- MAGIC
-- MAGIC - **(b) ¿Se necesita histórico?**
-- MAGIC   A validar con negocio, pero a nivel de hechos, no de dimensión.
-- MAGIC
-- MAGIC - **(c) ¿Vale el costo?**
-- MAGIC   No, para la dimensión en sí.
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC ### dim_tiempo → **Sin SCD**
-- MAGIC
-- MAGIC No aplica ningún tipo de SCD porque no existe el escenario que las SCD resuelven:
-- MAGIC un *update* sobre un atributo de una fila existente. dim_tiempo solo crece por
-- MAGIC inserts de nuevas fechas; un atributo como "día de la semana" de una fecha ya
-- MAGIC existente nunca se modifica (2024-01-15 siempre fue y será lunes). Es una
-- MAGIC dimensión estática.
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC ### Tabla resumen
-- MAGIC
-- MAGIC | Dimensión             | Tipo       | Justificación breve                                  |
-- MAGIC |------------------------|------------|--------------------------------------------------------|
-- MAGIC | dim_zona               | SCD2       | Cambios reales de región, costo bajo, valor alto       |
-- MAGIC | dim_tipo_operacion     | SCD1       | Cambios = correcciones, no eventos de negocio          |
-- MAGIC | dim_caracteristicas    | SCD1       | Catálogo estable; histórico es problema de hechos       |
-- MAGIC | dim_tiempo             | Sin SCD    | No hay updates, solo inserts                           |
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC ### Conclusión general
-- MAGIC
-- MAGIC SCD2 se justifica únicamente cuando se cumplen simultáneamente tres condiciones:
-- MAGIC (a) el atributo cambia en la práctica, (b) existe una necesidad real de negocio de
-- MAGIC preservar el histórico, y (c) el costo de mantenimiento no supera el valor obtenido.
-- MAGIC
-- MAGIC En la mayoría de las dimensiones —como demuestra este caso (3 de 4)— estas
-- MAGIC condiciones no se cumplen a la vez, por lo que SCD1 es el default razonable en la
-- MAGIC industria (~80% de los casos) y SCD2 queda reservado para excepciones puntuales
-- MAGIC y justificadas, como `dim_zona`.


-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Módulo 2 — Construcción de dimensiones y fact
-- MAGIC
-- MAGIC Las dimensiones de la semana 4 habían quedado con un problema: `dim_zona` tenía 62 filas para 31 combinaciones
-- MAGIC partido + región, porque el `INSERT INTO` se ejecutó dos veces. Es exactamente el caso de no-idempotencia de la
-- MAGIC semana 4, así que reconstruyo todo el módulo con un patrón que se puede correr N veces con el mismo resultado:
-- MAGIC
-- MAGIC - `CREATE OR REPLACE TABLE` con el esquema y las constraints.
-- MAGIC - `INSERT OVERWRITE` con la SK calculada con `ROW_NUMBER()` sobre la BK: misma BK → misma SK en cada corrida.
-- MAGIC
-- MAGIC Trade-off: si mañana aparece un partido nuevo, el `ROW_NUMBER` puede correr las SK y habría que recargar la fact.
-- MAGIC En un pipeline incremental real usaría `IDENTITY` + `MERGE ... WHEN NOT MATCHED THEN INSERT` para que la SK de
-- MAGIC una fila ya cargada no cambie nunca. Acá reconstruyo dims y fact juntas en el mismo notebook, así que no hay riesgo.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.1: dim_zona — DDL + ETL
-- MAGIC BK = `(partido, region)`. `ciudad` la derivo de la región: CABA o GBA.

-- COMMAND ----------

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

SELECT ciudad, count(*) AS zonas FROM bootcamp.gold.dim_zona GROUP BY ciudad;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.2: dim_tipo_operacion + dim_caracteristicas — DDL + ETL
-- MAGIC
-- MAGIC - En Silver `tipo_operacion` solo tiene `alquiler` y `venta`. La categoría pedida la mapeo así: alquiler →
-- MAGIC   `temporal` (ocupación por un plazo), venta → `residencial` (cambio de dueño), cualquier valor nuevo → `otro`.
-- MAGIC   Con el `ELSE` un tipo nuevo no rompe el modelo: entra como `otro` y lo veo en los conteos.
-- MAGIC - En `estado` hay mucha basura de la fuente (`-1`, `0`, `-2`, `'null'`, variantes con y sin guion bajo). Guardo el
-- MAGIC   valor original como BK (para que el JOIN con Silver sea exacto) y agrego `estado_normalizado` para analizar.

-- COMMAND ----------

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

-- COMMAND ----------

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

SELECT 'dim_tipo_operacion' AS dim, count(*) AS filas FROM bootcamp.gold.dim_tipo_operacion
UNION ALL SELECT 'dim_caracteristicas', count(*) FROM bootcamp.gold.dim_caracteristicas;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.3: dim_tiempo — DDL + ETL
-- MAGIC
-- MAGIC El enunciado propone sacar las fechas de `_processing_timestamp`, pero en mi Silver hay **una sola** fecha de
-- MAGIC procesamiento (cargué todo en una corrida), así que la dimensión tendría una fila y el análisis temporal del 3.3
-- MAGIC no diría nada. Uso `fecha_publicacion` (jul-2025 a ene-2026), que es la fecha de negocio. El `fecha_id` sigue el
-- MAGIC formato pedido: `YYYYMMDD` como BIGINT.

-- COMMAND ----------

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

SELECT count(*) AS fechas, min(fecha) AS desde, max(fecha) AS hasta, count_if(es_fin_de_semana) AS fines_de_semana
FROM bootcamp.gold.dim_tiempo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.4: Verificar todas las dimensiones
-- MAGIC `dim_orientacion` es la de la semana 4 (no cambió). Espero 0 nulls en todas las BK salvo en
-- MAGIC `dim_caracteristicas.estado`, si Silver trae estados nulos.

-- COMMAND ----------

SELECT 'dim_zona' AS dim_nombre, count(*) AS registros, count(*) - count(partido) AS nulls_bk, count(*) - count(DISTINCT partido, region) AS bk_duplicadas FROM bootcamp.gold.dim_zona
UNION ALL
SELECT 'dim_tipo_operacion', count(*), count(*) - count(tipo_operacion), count(*) - count(DISTINCT tipo_operacion) FROM bootcamp.gold.dim_tipo_operacion
UNION ALL
SELECT 'dim_caracteristicas', count(*), count(*) - count(estado), count(*) - count(DISTINCT estado, cochera) FROM bootcamp.gold.dim_caracteristicas
UNION ALL
SELECT 'dim_tiempo', count(*), count(*) - count(fecha), count(*) - count(DISTINCT fecha) FROM bootcamp.gold.dim_tiempo
UNION ALL
SELECT 'dim_orientacion', count(*), count(*) - count(orientacion), count(*) - count(DISTINCT orientacion) FROM bootcamp.gold.dim_orientacion;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.5: fact_propiedades — DDL con row_hash
-- MAGIC
-- MAGIC PK = `row_hash = MD5(url | precio)`: es determinística, así que recalcular la fact da las mismas claves.
-- MAGIC Antes de usarla como PK verifiqué que no se repite: 530.968 filas en Silver y 530.968 hashes distintos.
-- MAGIC `url` queda en la fact como **degenerate dimension**: cardinalidad altísima, no justifica tabla propia, pero
-- MAGIC permite volver a la publicación original.

-- COMMAND ----------

CREATE OR REPLACE TABLE bootcamp.gold.fact_propiedades (
  row_hash                   STRING NOT NULL COMMENT 'PK: md5(url|precio)',
  zona_id                    BIGINT COMMENT 'FK dim_zona',
  tipo_operacion_id          BIGINT COMMENT 'FK dim_tipo_operacion',
  caracteristicas_id         BIGINT COMMENT 'FK dim_caracteristicas',
  orientacion_id             BIGINT COMMENT 'FK dim_orientacion',
  fecha_id                   BIGINT COMMENT 'FK dim_tiempo (fecha de publicación)',
  url                        STRING COMMENT 'Degenerate dimension',
  moneda                     STRING,
  precio                     DECIMAL(18,2),
  precio_por_m2              DECIMAL(18,2),
  metros_cuadrados_totales   DECIMAL(18,2),
  metros_cuadrados_cubiertos DECIMAL(18,2),
  ambientes                  INT,
  expensas                   DECIMAL(18,2),
  _refresh_timestamp         TIMESTAMP,
  CONSTRAINT pk_fact_propiedades PRIMARY KEY (row_hash)
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.6: fact_propiedades — ETL con LEFT JOINs
-- MAGIC `INSERT OVERWRITE`: re-ejecutar la celda deja la fact idéntica. Los JOINs a `dim_caracteristicas` y
-- MAGIC `dim_orientacion` usan `<=>` (igualdad null-safe) porque la BK puede venir nula y `NULL = NULL` no matchea.

-- COMMAND ----------

INSERT OVERWRITE bootcamp.gold.fact_propiedades
SELECT
  md5(concat_ws('|', s.url, CAST(s.precio AS STRING))) AS row_hash,
  dz.zona_id,
  dt.tipo_operacion_id,
  dc.caracteristicas_id,
  dor.orientacion_id,
  dti.fecha_id,
  s.url,
  s.moneda,
  s.precio,
  s.precio_por_m2,
  s.metros_cuadrados_totales,
  s.metros_cuadrados_cubiertos,
  s.ambientes,
  s.expensas,
  current_timestamp()
FROM bootcamp.silver.propiedades s
LEFT JOIN bootcamp.gold.dim_zona            dz  ON dz.partido = s.partido AND dz.region = s.region
LEFT JOIN bootcamp.gold.dim_tipo_operacion  dt  ON dt.tipo_operacion = s.tipo_operacion
LEFT JOIN bootcamp.gold.dim_caracteristicas dc  ON dc.estado <=> s.estado AND dc.cochera <=> s.cochera
LEFT JOIN bootcamp.gold.dim_orientacion     dor ON dor.orientacion <=> s.orientacion
LEFT JOIN bootcamp.gold.dim_tiempo          dti ON dti.fecha = s.fecha_publicacion;

SELECT (SELECT count(*) FROM bootcamp.silver.propiedades) AS filas_silver,
       (SELECT count(*) FROM bootcamp.gold.fact_propiedades) AS filas_fact,
       (SELECT count(DISTINCT row_hash) FROM bootcamp.gold.fact_propiedades) AS pks_distintas;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.7: Verificar integridad referencial

-- COMMAND ----------

SELECT
  count(*)                          AS total,
  count(zona_id)                    AS con_zona,           count(*) - count(zona_id)            AS sin_zona,
  count(tipo_operacion_id)          AS con_tipo,           count(*) - count(tipo_operacion_id)  AS sin_tipo,
  count(caracteristicas_id)         AS con_caracteristicas, count(*) - count(caracteristicas_id) AS sin_caracteristicas,
  count(orientacion_id)             AS con_orientacion,    count(*) - count(orientacion_id)     AS sin_orientacion,
  count(fecha_id)                   AS con_fecha,          count(*) - count(fecha_id)           AS sin_fecha
FROM bootcamp.gold.fact_propiedades;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Si alguna FK queda nula, reviso cuál de las tres causas aplica: (a) la BK viene nula en Silver,
-- MAGIC (b) la dimensión no tiene esa combinación o (c) la condición del JOIN no matchea (por ejemplo, mayúsculas o
-- MAGIC `NULL = NULL`). Esta query me dice qué valores de Silver no encontraron su orientación:

-- COMMAND ----------

SELECT s.orientacion, count(*) AS filas
FROM bootcamp.silver.propiedades s
LEFT ANTI JOIN bootcamp.gold.dim_orientacion d ON d.orientacion <=> s.orientacion
GROUP BY s.orientacion
ORDER BY filas DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 2.8: Trade-off — ¿LEFT JOIN o INNER JOIN en la fact?

-- COMMAND ----------

SELECT
  (SELECT count(*) FROM bootcamp.gold.fact_propiedades) AS filas_con_left_join,
  count(*)                                              AS filas_con_inner_join,
  (SELECT count(*) FROM bootcamp.gold.fact_propiedades) - count(*) AS filas_que_perderia
FROM bootcamp.silver.propiedades s
JOIN bootcamp.gold.dim_zona            dz  ON dz.partido = s.partido AND dz.region = s.region
JOIN bootcamp.gold.dim_tipo_operacion  dt  ON dt.tipo_operacion = s.tipo_operacion
JOIN bootcamp.gold.dim_caracteristicas dc  ON dc.estado <=> s.estado AND dc.cochera <=> s.cochera
JOIN bootcamp.gold.dim_orientacion     dor ON dor.orientacion <=> s.orientacion
JOIN bootcamp.gold.dim_tiempo          dti ON dti.fecha = s.fecha_publicacion;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Mi criterio:** en la fact uso LEFT JOIN. Un hecho existe aunque todavía no tenga su dimensión, y si lo descarto
-- MAGIC con un INNER JOIN los totales del dashboard quedan mal sin que nadie se entere. Con LEFT JOIN la FK queda en NULL,
-- MAGIC la puedo contar (es una métrica de calidad, como en el 2.7) y corregirla cuando llega la dimensión.
-- MAGIC
-- MAGIC INNER JOIN lo usaría solo cuando un hecho sin dimensión no tiene sentido para el consumidor (por ejemplo, una
-- MAGIC tabla para un modelo de ML que necesita todas las features) y documentando cuántas filas se descartan.
-- MAGIC Una alternativa intermedia es un "miembro desconocido" en cada dimensión (SK = -1) para no tener FKs nulas.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Módulo 3 — Queries analíticas sobre el Star Schema

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.1: Top 5 partidos por precio promedio por m² (alquiler)
-- MAGIC Filtro moneda = ARS para no promediar pesos con dólares, y exijo al menos 30 publicaciones para que el
-- MAGIC promedio sea representativo.

-- COMMAND ----------

SELECT dz.partido, dz.region,
       count(*)                          AS propiedades,
       round(avg(fp.precio_por_m2), 2)   AS precio_promedio_m2
FROM bootcamp.gold.fact_propiedades fp
JOIN bootcamp.gold.dim_zona dz           ON dz.zona_id = fp.zona_id
JOIN bootcamp.gold.dim_tipo_operacion dt ON dt.tipo_operacion_id = fp.tipo_operacion_id
WHERE dt.tipo_operacion = 'alquiler' AND fp.moneda = 'ARS' AND fp.precio_por_m2 > 0
GROUP BY dz.partido, dz.region
HAVING count(*) >= 30
ORDER BY precio_promedio_m2 DESC
LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.2: Distribución por tipo de operación y categoría

-- COMMAND ----------

SELECT dt.tipo_operacion, dt.categoria, fp.moneda,
       count(*)                 AS propiedades,
       round(avg(fp.precio), 0) AS precio_promedio
FROM bootcamp.gold.fact_propiedades fp
JOIN bootcamp.gold.dim_tipo_operacion dt ON dt.tipo_operacion_id = fp.tipo_operacion_id
GROUP BY dt.tipo_operacion, dt.categoria, fp.moneda
ORDER BY propiedades DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.3: Evolución mensual del precio promedio
-- MAGIC Separo por tipo de operación y moneda: mezclar alquileres en pesos con ventas en dólares no da una tendencia real.

-- COMMAND ----------

SELECT ti.anio, ti.mes, dt.tipo_operacion, fp.moneda,
       count(*)                 AS publicaciones,
       round(avg(fp.precio), 0) AS precio_promedio
FROM bootcamp.gold.fact_propiedades fp
JOIN bootcamp.gold.dim_tiempo ti         ON ti.fecha_id = fp.fecha_id
JOIN bootcamp.gold.dim_tipo_operacion dt ON dt.tipo_operacion_id = fp.tipo_operacion_id
GROUP BY ti.anio, ti.mes, dt.tipo_operacion, fp.moneda
ORDER BY dt.tipo_operacion, fp.moneda, ti.anio, ti.mes;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.4: Cruce de 3 dimensiones — partido × tipo × estado (Capital Federal)

-- COMMAND ----------

SELECT dz.partido, dt.tipo_operacion, dc.estado_normalizado AS estado,
       count(*)                        AS propiedades,
       round(avg(fp.precio_por_m2), 2) AS precio_promedio_m2
FROM bootcamp.gold.fact_propiedades fp
JOIN bootcamp.gold.dim_zona dz            ON dz.zona_id = fp.zona_id
JOIN bootcamp.gold.dim_tipo_operacion dt  ON dt.tipo_operacion_id = fp.tipo_operacion_id
JOIN bootcamp.gold.dim_caracteristicas dc ON dc.caracteristicas_id = fp.caracteristicas_id
WHERE dz.region = 'capital federal'
GROUP BY dz.partido, dt.tipo_operacion, dc.estado_normalizado
ORDER BY propiedades DESC
LIMIT 15;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.5: Query sobre SCD2 — versión actual vs histórico

-- COMMAND ----------

-- Query 1: la foto actual
SELECT zona_id, partido, region, ciudad, valid_from
FROM bootcamp.gold.dim_zona_scd2
WHERE is_current = TRUE
ORDER BY partido;

-- COMMAND ----------

-- Query 2: la película completa de un partido
SELECT zona_id, partido, region, ciudad, valid_from, valid_to, is_current
FROM bootcamp.gold.dim_zona_scd2
WHERE partido = 'capital federal'
ORDER BY valid_from;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC La mayoría de las consultas (dashboards, reportes del día) quieren la foto actual, por eso casi siempre filtro
-- MAGIC `is_current = TRUE`. El histórico lo necesito para auditoría ("¿qué región tenía asignada este partido cuando se
-- MAGIC publicó la propiedad?"), para reconstruir un reporte viejo tal como se vio en su momento, o para analizar los
-- MAGIC cambios en sí. En ese caso el filtro es por rango: `fecha BETWEEN valid_from AND valid_to`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.6: Checklist Medallion

-- COMMAND ----------

SELECT table_schema AS capa, count(*) AS tablas, concat_ws(', ', sort_array(collect_list(table_name))) AS nombres
FROM bootcamp.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
GROUP BY table_schema
ORDER BY CASE table_schema WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC | Capa | Qué construí | Qué garantiza | Semana | ¿La puedo reconstruir? |
-- MAGIC |---|---|---|---|---|
-- MAGIC | Bronze | `properties_bronze` (CSV crudo) | El dato tal como llegó de la fuente, sin interpretar | S2-S3 | **No.** Si la pierdo tengo que volver a ingestar desde la fuente |
-- MAGIC | Silver | `propiedades` | Tipos correctos, sin duplicados, valores inválidos filtrados o marcados | S3-S4 | Sí, desde Bronze, porque el ETL es idempotente |
-- MAGIC | Gold | Star schema: 5 dims + `fact_propiedades` (más SCD2/SCD3, Snowflake y OBT de práctica) | Modelo listo para consultar, con claves e integridad verificada | S4-S5 | Sí, desde Silver (este notebook lo hace) |
-- MAGIC
-- MAGIC La única capa que no puedo recrear es Bronze: por eso es append-only y no se toca. Las tablas de práctica de la
-- MAGIC semana 4 (`propiedades_into`, `ventas_*`, etc.) quedaron en Silver y en un proyecto real irían a un esquema `sandbox`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.7: Pensamiento crítico — ¿qué le falta al pipeline para producción?
-- MAGIC
-- MAGIC - **(a) Saber cuándo reprocesar Gold.** Hoy reconstruyo todo a mano. Con Change Data Feed en Silver, o comparando
-- MAGIC   el `row_hash`, podría procesar solo lo que cambió.
-- MAGIC - **(b) Valores nuevos en una dimensión.** Un partido nuevo hoy entra a la dim en la próxima reconstrucción, pero
-- MAGIC   las SK por `ROW_NUMBER` se pueden correr. Para producción: `IDENTITY` + `MERGE` de solo inserción y un miembro
-- MAGIC   "desconocido" para que la fact nunca quede con FK nula.
-- MAGIC - **(c) Métricas de calidad.** Los chequeos del 2.4 y 2.7 los miro a ojo. Deberían guardarse en una tabla y frenar
-- MAGIC   el pipeline si algo grave falla.
-- MAGIC - **(d) Orquestación.** Nadie lo corre solo: falta un Workflow con dependencias Bronze → Silver → dims → fact,
-- MAGIC   reintentos y alertas.
-- MAGIC - **(e) Moneda.** Hay precios en ARS y USD en la misma columna; cualquier promedio tiene que separar por moneda o
-- MAGIC   convertir con un tipo de cambio.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ejercicio 3.8: Pregunta de entrevista — "Describí un pipeline que hayas construido"
-- MAGIC
-- MAGIC > Ingesté un dataset de unas 530 mil publicaciones de propiedades de CABA y GBA como CSV crudo en una tabla Bronze,
-- MAGIC > sin transformarlo. En Silver tipé las columnas, normalicé textos, dedupliqué y filtré precios y monedas inválidos.
-- MAGIC > En Gold armé un star schema: una fact con grano "una publicación" y dimensiones de zona, tipo de operación,
-- MAGIC > características, orientación y tiempo. Elegí star y no snowflake porque el volumen es chico y prioricé queries
-- MAGIC > simples para análisis. Para la zona usé SCD2, porque me interesa poder reconstruir cómo estaba clasificada en el
-- MAGIC > pasado; para el resto, SCD1. La idempotencia la garantizo con `INSERT OVERWRITE` y `MERGE` con una PK
-- MAGIC > determinística (hash de URL y precio): correr el pipeline dos veces da el mismo resultado. Si tuviera que
-- MAGIC > escalarlo, pasaría a cargas incrementales con `MERGE`, separaría los precios por moneda en Silver y lo orquestaría
-- MAGIC > con un Workflow con chequeos de calidad que frenen la corrida.
