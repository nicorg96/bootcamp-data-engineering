# Databricks notebook source
# MAGIC %md
# MAGIC # Semana 8 — APIs, capa semántica, optimización y gobernanza
# MAGIC
# MAGIC | Parte | Tema |
# MAGIC |---|---|
# MAGIC | 1 | Consumir APIs REST y bajar el JSON a Bronze (plano y anidado) |
# MAGIC | 2 | Capa semántica: views sobre el star schema de la semana 5 |
# MAGIC | 3 | `OPTIMIZE` + `ZORDER`, `VACUUM` y time travel, `GRANT` / `REVOKE` |
# MAGIC | 4 | Reflexión |
# MAGIC
# MAGIC Esta parte es la base de mi trabajo final ([pulso-economico-ar](https://github.com/nicorg96/pulso-economico-ar)),
# MAGIC que usa DolarAPI y ArgentinaDatos con el mismo patrón: API → Bronze → Silver → Gold → views → dashboard.

# COMMAND ----------

import requests
from pyspark.sql import functions as F

TIMEOUT = 30  # segundos: sin timeout, una API colgada deja el job esperando para siempre


def get_json(url, params=None):
    """GET con timeout y error explícito si la respuesta no es 200."""
    r = requests.get(url, params=params, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json()

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 1 — APIs
# MAGIC ## Ejercicio 1.1: DolarAPI, request básico

# COMMAND ----------

r = requests.get("https://dolarapi.com/v1/dolares", timeout=TIMEOUT)
print("Status:", r.status_code)
cotizaciones = r.json()
print("Cotizaciones:", len(cotizaciones))
print(f"\n{'Dólar':<22}{'Compra':>10}{'Venta':>10}")
for c in cotizaciones:
    print(f"{c['nombre']:<22}{(c['compra'] or 0):>10,.2f}{(c['venta'] or 0):>10,.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.2: DolarAPI → Bronze Delta
# MAGIC El JSON es plano (lista de dicts), así que `createDataFrame` lo convierte directo. Paso un schema explícito en vez
# MAGIC de dejar que Spark lo infiera: si un día `compra` viene `null` en todas las filas, la inferencia falla o cambia
# MAGIC el tipo, y con el schema fijo la carga sigue igual.
# MAGIC
# MAGIC Uso `append`: Bronze es la historia de lo que devolvió la API en cada corrida, no una foto.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema_dolar = StructType([
    StructField("moneda", StringType()),
    StructField("casa", StringType()),
    StructField("nombre", StringType()),
    StructField("compra", DoubleType()),
    StructField("venta", DoubleType()),
    StructField("fechaActualizacion", StringType()),
])

filas = [{k: (float(c[k]) if k in ("compra", "venta") and c.get(k) is not None else c.get(k))
          for k in schema_dolar.fieldNames()} for c in cotizaciones]

df_dolar = (spark.createDataFrame(filas, schema=schema_dolar)
            .withColumn("ingesta_timestamp", F.current_timestamp()))

df_dolar.write.format("delta").mode("append").saveAsTable("bootcamp.bronze.cotizacion_dolar")
spark.table("bootcamp.bronze.cotizacion_dolar").groupBy("ingesta_timestamp").count().orderBy(F.desc("ingesta_timestamp")).show(5, False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.3: OpenMeteo, JSON anidado
# MAGIC La respuesta trae listas paralelas dentro de `hourly` (`time[i]`, `temperature_2m[i]`, `wind_speed_10m[i]`).
# MAGIC En vez de recorrerlas en Python, las paso tal cual a Spark y uso `arrays_zip` + `explode`: así la lógica escala
# MAGIC igual si en vez de 48 horas fueran millones de filas.

# COMMAND ----------

clima = get_json("https://api.open-meteo.com/v1/forecast", params={
    "latitude": -34.6037, "longitude": -58.3816,
    "hourly": "temperature_2m,wind_speed_10m",
    "forecast_days": 2, "timezone": "America/Argentina/Buenos_Aires",
})
print("Claves:", list(clima.keys()))
print("Unidades:", clima["hourly_units"])

h = clima["hourly"]
df_raw = spark.createDataFrame([(h["time"], h["temperature_2m"], h["wind_speed_10m"])],
                               "time array<string>, temp array<double>, viento array<double>")

df_clima = (df_raw
    .select(F.explode(F.arrays_zip("time", "temp", "viento")).alias("x"))
    .select(F.to_timestamp("x.time").alias("timestamp"),
            F.col("x.temp").alias("temperatura_c"),
            F.col("x.viento").alias("viento_kmh"))
    .withColumn("latitud", F.lit(clima["latitude"]))
    .withColumn("longitud", F.lit(clima["longitude"]))
    .withColumn("ingesta_timestamp", F.current_timestamp()))

df_clima.write.format("delta").mode("overwrite").saveAsTable("bootcamp.bronze.clima_api")
print("Filas:", spark.table("bootcamp.bronze.clima_api").count())   # 2 días x 24 horas = 48
spark.table("bootcamp.bronze.clima_api").orderBy("timestamp").show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.4: una API para el proyecto final
# MAGIC
# MAGIC Revisé el hub de RapidAPI, pero para el proyecto final (indicadores económicos de Argentina) las mejores fuentes
# MAGIC son públicas y no pasan por RapidAPI: **ArgentinaDatos** (dólar histórico, inflación, plazo fijo) y la API de
# MAGIC series de tiempo de **datos.gob.ar**. Pruebo ArgentinaDatos con el mismo flujo: request, estructura, DataFrame.
# MAGIC
# MAGIC Si usara RapidAPI, la key iría en un secret scope y nunca en el notebook:
# MAGIC `headers = {"X-RapidAPI-Key": dbutils.secrets.get("apis", "rapidapi_key"), "X-RapidAPI-Host": "..."}`.

# COMMAND ----------

inflacion = get_json("https://api.argentinadatos.com/v1/finanzas/indices/inflacion")
print("Registros:", len(inflacion), "| ejemplo:", inflacion[-1])

df_inflacion = (spark.createDataFrame(inflacion, "fecha string, valor double")
                .withColumn("fecha", F.to_date("fecha")))
df_inflacion.orderBy(F.desc("fecha")).show(6)
df_inflacion.agg(F.min("fecha"), F.max("fecha")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Desafíos que encontré con estas APIs (y cómo los resolví en el trabajo final):
# MAGIC
# MAGIC - **Schema:** campos que a veces vienen `null` o como string. Schema explícito en Bronze; el tipado real se hace
# MAGIC   en Silver.
# MAGIC - **JSON anidado:** OpenMeteo y datos.gob.ar devuelven arrays paralelos. `arrays_zip` + `explode`.
# MAGIC - **Paginación y límites:** datos.gob.ar corta en una cantidad máxima de filas por request; hay que pedir por
# MAGIC   rangos de fechas.
# MAGIC - **Fallas transitorias:** 429 y 5xx. Reintentos con espera creciente solo para esos códigos; un 404 no se
# MAGIC   reintenta.
# MAGIC - **"200 OK" que no es OK:** respuestas vacías o con HTML. Valido el contenido, no solo el status.
# MAGIC - **Auth:** las que piden key (RapidAPI) van con secret scope.

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 2 — Capa semántica
# MAGIC ## Ejercicio 2.1: view con los JOINs resueltos

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS bootcamp.semantica COMMENT 'Views de consumo para analistas y dashboards';
# MAGIC
# MAGIC CREATE OR REPLACE VIEW bootcamp.semantica.v_propiedades_venta_usd
# MAGIC COMMENT 'Publicaciones de venta en USD con zona legible. Grano: una publicación.'
# MAGIC AS
# MAGIC SELECT dz.partido, dz.region, f.precio, f.precio_por_m2, f.metros_cuadrados_totales, f.ambientes
# MAGIC FROM bootcamp.gold.fact_propiedades f
# MAGIC JOIN bootcamp.gold.dim_zona dz           ON f.zona_id = dz.zona_id
# MAGIC JOIN bootcamp.gold.dim_tipo_operacion dt ON f.tipo_operacion_id = dt.tipo_operacion_id
# MAGIC WHERE dt.tipo_operacion = 'venta' AND f.moneda = 'USD';
# MAGIC
# MAGIC SELECT * FROM bootcamp.semantica.v_propiedades_venta_usd LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC **¿Por qué la view y no el JOIN en cada consulta?** Porque la regla de negocio queda escrita una sola vez. Si
# MAGIC cada analista arma su JOIN, uno se olvida el filtro de moneda y mezcla pesos con dólares, otro usa `LEFT` y otro
# MAGIC `INNER`, y el mismo KPI da tres números distintos. Además, si mañana cambio el modelo (agrego una dimensión,
# MAGIC renombro una columna), ajusto la view y los consumidores no se enteran.
# MAGIC
# MAGIC ## Ejercicio 2.2: view de métricas por zona

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW bootcamp.semantica.v_comparativa_zonas
# MAGIC COMMENT 'Métricas de venta en USD por partido. Una fila por partido.'
# MAGIC AS
# MAGIC SELECT dz.partido,
# MAGIC        dz.region,
# MAGIC        count(*)                         AS total_propiedades,
# MAGIC        round(avg(f.precio), 2)          AS precio_promedio,
# MAGIC        min(f.precio)                    AS precio_minimo,
# MAGIC        max(f.precio)                    AS precio_maximo,
# MAGIC        round(avg(f.precio_por_m2), 2)   AS precio_m2_promedio,
# MAGIC        round(avg(f.ambientes), 2)       AS ambientes_promedio
# MAGIC FROM bootcamp.gold.fact_propiedades f
# MAGIC JOIN bootcamp.gold.dim_zona dz           ON f.zona_id = dz.zona_id
# MAGIC JOIN bootcamp.gold.dim_tipo_operacion dt ON f.tipo_operacion_id = dt.tipo_operacion_id
# MAGIC WHERE dt.tipo_operacion = 'venta' AND f.moneda = 'USD'
# MAGIC GROUP BY dz.partido, dz.region;
# MAGIC
# MAGIC -- Lo que haría un analista: sin saber nada de JOINs ni de monedas
# MAGIC SELECT * FROM bootcamp.semantica.v_comparativa_zonas WHERE partido = 'tigre';

# COMMAND ----------

# MAGIC %md
# MAGIC Para el benchmark del 3.1 hace falta una view "ancha" con todas las dimensiones (el enunciado la llama
# MAGIC `v_propiedades_completa`). La armo con `LEFT JOIN` para no perder filas, por el mismo criterio de la semana 5.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW bootcamp.semantica.v_propiedades_completa
# MAGIC COMMENT 'Fact de propiedades con todas sus dimensiones desnormalizadas.'
# MAGIC AS
# MAGIC SELECT f.row_hash, f.url, f.moneda, f.precio, f.precio_por_m2, f.metros_cuadrados_totales,
# MAGIC        f.metros_cuadrados_cubiertos, f.ambientes, f.expensas,
# MAGIC        dz.partido, dz.region, dz.ciudad,
# MAGIC        dt.tipo_operacion, dt.categoria,
# MAGIC        dc.estado_normalizado AS estado, dc.cochera,
# MAGIC        dor.orientacion,
# MAGIC        ti.fecha, ti.anio, ti.mes
# MAGIC FROM bootcamp.gold.fact_propiedades f
# MAGIC LEFT JOIN bootcamp.gold.dim_zona dz            ON f.zona_id = dz.zona_id
# MAGIC LEFT JOIN bootcamp.gold.dim_tipo_operacion dt  ON f.tipo_operacion_id = dt.tipo_operacion_id
# MAGIC LEFT JOIN bootcamp.gold.dim_caracteristicas dc ON f.caracteristicas_id = dc.caracteristicas_id
# MAGIC LEFT JOIN bootcamp.gold.dim_orientacion dor    ON f.orientacion_id = dor.orientacion_id
# MAGIC LEFT JOIN bootcamp.gold.dim_tiempo ti          ON f.fecha_id = ti.fecha_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 2.3: explorar las views en el catálogo

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG bootcamp;  -- SHOW VIEWS no acepta catalogo.esquema si el catálogo no es el actual
# MAGIC SHOW VIEWS IN semantica;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTENDED bootcamp.semantica.v_comparativa_zonas;

# COMMAND ----------

# MAGIC %md
# MAGIC `DESCRIBE` muestra solo columnas y tipos. `DESCRIBE EXTENDED` agrega el bloque de metadata de Unity Catalog:
# MAGIC catálogo, dueño, fecha de creación, el comentario y, en una view, el texto SQL completo (`View Text`). Es lo
# MAGIC que miro cuando alguien me pregunta "¿de dónde sale este número?".

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 3 — Optimización y gobernanza
# MAGIC ## Ejercicio 3.1: benchmark de `OPTIMIZE` + `ZORDER`
# MAGIC
# MAGIC Para que la comparación sea justa desactivo el cache de resultados de la sesión (si no, la segunda corrida
# MAGIC "mejora" porque devuelve el resultado guardado y no lee nada) y corro cada query 3 veces, quedándome con la mediana.

# COMMAND ----------

import statistics
import time

try:
    spark.conf.set("spark.databricks.io.cache.enabled", "false")
except Exception:
    pass  # en serverless esta configuración no se puede cambiar; por eso tomo la mediana de 3 corridas

QUERY = """
    SELECT partido, count(*) AS n, avg(precio) AS precio_promedio
    FROM bootcamp.semantica.v_propiedades_completa
    WHERE moneda = 'USD'
    GROUP BY partido
    ORDER BY n DESC
"""

def medir(query, veces=3):
    tiempos = []
    for _ in range(veces):
        t0 = time.time()
        spark.sql(query).collect()
        tiempos.append(time.time() - t0)
    return round(statistics.median(tiempos), 2)

def archivos(tabla):
    d = spark.sql(f"DESCRIBE DETAIL {tabla}").collect()[0]
    return d["numFiles"], round(d["sizeInBytes"] / 1024 / 1024, 1)

antes = medir(QUERY)
print("Antes: archivos, MB =", archivos("bootcamp.gold.fact_propiedades"), "| mediana:", antes, "s")

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE bootcamp.gold.fact_propiedades ZORDER BY (zona_id);

# COMMAND ----------

despues = medir(QUERY)
print("Después: archivos, MB =", archivos("bootcamp.gold.fact_propiedades"), "| mediana:", despues, "s")
# Donde ZORDER sí ayuda: un filtro por la columna ordenada, que permite saltear archivos
print("Filtro por zona_id:", medir("SELECT count(*) FROM bootcamp.gold.fact_propiedades WHERE zona_id = 5"), "s")

# COMMAND ----------

# MAGIC %md
# MAGIC **¿Mejoró? No, y en este caso no podía mejorar.** La fact tiene ~530 mil filas y ocupa un solo archivo de unos
# MAGIC 18 MB (lo dejó así el `INSERT OVERWRITE` de la semana 5). Con un archivo no hay nada que compactar ni archivos
# MAGIC que saltear, así que el `OPTIMIZE` no hizo nada: ni siquiera generó una versión nueva en `DESCRIBE HISTORY`.
# MAGIC Las diferencias de tiempo entre una medición y otra son ruido del cómputo serverless. Además la query del
# MAGIC enunciado filtra por `moneda`, no por `zona_id`, así que aunque hubiera muchos archivos el ZORDER no le serviría
# MAGIC para data skipping.
# MAGIC
# MAGIC ZORDER rinde cuando la tabla tiene cientos o miles de archivos y las queries filtran por la columna ordenada:
# MAGIC Delta guarda el mínimo y el máximo de cada columna por archivo y, si los valores de `zona_id` quedaron agrupados,
# MAGIC puede descartar archivos enteros sin abrirlos. La lección es medir antes de optimizar y elegir la columna del
# MAGIC ZORDER según los filtros reales de los consumidores. En una tabla nueva hoy usaría liquid clustering
# MAGIC (`CLUSTER BY`), que hace lo mismo de forma incremental.
# MAGIC
# MAGIC ## Ejercicio 3.2: `VACUUM` y time travel

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY bootcamp.gold.fact_propiedades;

# COMMAND ----------

versiones_antes = spark.sql("DESCRIBE HISTORY bootcamp.gold.fact_propiedades").count()
spark.sql("VACUUM bootcamp.gold.fact_propiedades RETAIN 168 HOURS")
versiones_despues = spark.sql("DESCRIBE HISTORY bootcamp.gold.fact_propiedades").count()
print(f"Versiones en el historial: antes {versiones_antes}, después {versiones_despues}")

# Time travel a la versión anterior al OPTIMIZE: sigue funcionando porque VACUUM respetó los 7 días
ultima = spark.sql("DESCRIBE HISTORY bootcamp.gold.fact_propiedades").agg(F.max("version")).collect()[0][0]
print("Filas en la versión", ultima - 1, ":", spark.read.option("versionAsOf", ultima - 1).table("bootcamp.gold.fact_propiedades").count())

# COMMAND ----------

# MAGIC %md
# MAGIC 1. **Versiones antes y después:** antes del `VACUUM` la tabla tenía su historial de cargas; después tiene dos
# MAGIC    entradas más (`VACUUM START` y `VACUUM END`), porque en Unity Catalog el `VACUUM` también queda registrado.
# MAGIC    No borra versiones del historial: borra los *archivos de datos* que ya no usa la versión actual y que son
# MAGIC    más viejos que el umbral.
# MAGIC 2. **Con `RETAIN 0 HOURS`** borraría todos los archivos que no son de la versión actual. Delta no lo deja hacer
# MAGIC    salvo que se desactive `spark.databricks.delta.retentionDurationCheck.enabled`, justamente porque también puede
# MAGIC    romper lecturas o escrituras que estén corriendo en ese momento.
# MAGIC 3. **Time travel después:** el historial seguiría listando las versiones, pero leer una vieja fallaría con
# MAGIC    *file not found*, porque sus archivos ya no existen. Es irreversible. Con 168 horas (7 días, el default) puedo
# MAGIC    volver hasta una semana atrás.
# MAGIC
# MAGIC ## Ejercicio 3.3: `GRANT` / `REVOKE`

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON TABLE bootcamp.gold.fact_propiedades;

# COMMAND ----------

# MAGIC %md
# MAGIC En Free Edition no tengo un grupo `analistas` para probarlo de verdad, así que dejo los comandos escritos:
# MAGIC
# MAGIC ```sql
# MAGIC -- (1) Lectura de la view semántica para analistas. Para leer cualquier objeto también necesitan
# MAGIC --     USE CATALOG y USE SCHEMA sobre sus contenedores.
# MAGIC GRANT USE CATALOG ON CATALOG bootcamp TO `analistas`;
# MAGIC GRANT USE SCHEMA  ON SCHEMA  bootcamp.semantica TO `analistas`;
# MAGIC GRANT SELECT ON VIEW bootcamp.semantica.v_propiedades_venta_usd TO `analistas`;
# MAGIC
# MAGIC -- (2) Nadie fuera del pipeline escribe en la fact
# MAGIC REVOKE MODIFY ON TABLE bootcamp.gold.fact_propiedades FROM `analistas`;
# MAGIC
# MAGIC -- (3) Lectura de todo el esquema semántico, incluidas las views que se creen después
# MAGIC GRANT SELECT ON SCHEMA bootcamp.semantica TO `analistas`;
# MAGIC ```
# MAGIC
# MAGIC **¿Por qué la view y no la tabla base?** La view es el contrato: expone las columnas y las reglas que acordé
# MAGIC (venta, USD, nombres legibles) y me deja cambiar lo de abajo sin romper a nadie. Si doy acceso a la tabla, cada
# MAGIC uno consulta a su manera, y si además tiene `MODIFY` puede hacer un `INSERT` que duplique filas o rompa el orden
# MAGIC que dejó el `OPTIMIZE`. En Unity Catalog el analista no necesita `SELECT` sobre la tabla base para leer la view.

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 4 — Reflexión
# MAGIC
# MAGIC **1. ¿Por qué un Data Engineer tiene que saber APIs?** Porque gran parte de los datos que importan no están en una
# MAGIC base propia: cotizaciones, clima, CRMs, plataformas de pago y de marketing, datos públicos. Casos reales: bajar
# MAGIC todos los días el dólar y la inflación (lo que hace mi trabajo final), traer ventas de un e-commerce, sincronizar
# MAGIC leads de un CRM. Lo difícil no es el `GET`: son reintentos, paginación, límites de uso, credenciales y que la
# MAGIC carga sea idempotente.
# MAGIC
# MAGIC **2. View vs. materialized view.** Una view es una query guardada: se ejecuta cada vez que alguien la lee, así que
# MAGIC siempre está al día pero cuesta cómputo en cada lectura. Una materialized view guarda el resultado y se refresca
# MAGIC (programada o incremental): lectura rápida, dato con algo de retraso. Elijo view cuando la query es liviana o
# MAGIC necesito el dato al instante, y materialized view cuando la agregación es cara y la consultan muchas veces, por
# MAGIC ejemplo un dashboard con muchos usuarios.
# MAGIC
# MAGIC **3. Gobernanza y optimizaciones.** Un `OPTIMIZE`/`ZORDER` deja los archivos compactados y ordenados. Si cualquiera
# MAGIC puede hacer `INSERT INTO` sin criterio, vuelven los archivos chicos, se pierde el orden y, peor, puede duplicar
# MAGIC filas y romper la idempotencia del pipeline. Restringir la escritura al pipeline es lo que hace que la
# MAGIC optimización y la calidad duren.
# MAGIC
# MAGIC **4. La capa semántica en 2 oraciones.** Son tablas virtuales con los datos ya cruzados, filtrados y con nombres
# MAGIC de negocio, para que consultes "precio promedio por partido" sin saber cómo está armado el modelo. Si dos
# MAGIC personas usan la misma view, obtienen el mismo número.
