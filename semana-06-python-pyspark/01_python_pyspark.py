# Databricks notebook source
# MAGIC %md
# MAGIC # Semana 6 — Python y PySpark
# MAGIC
# MAGIC Paso a PySpark las consultas que venía haciendo en SQL sobre el dataset de propiedades
# MAGIC (`bootcamp.silver.propiedades` y el star schema de la semana 5).
# MAGIC
# MAGIC | Parte | Tema |
# MAGIC |---|---|
# MAGIC | 1 | Python esencial y `spark.sql()` parametrizado |
# MAGIC | 2 | Narrow transformations, lazy evaluation y Catalyst |
# MAGIC | 3 | Wide transformations: groupBy, JOINs, window functions y escritura a Delta |
# MAGIC | 4 | Reflexión |
# MAGIC
# MAGIC Dato que condiciona todo el notebook: en Silver conviven precios en **ARS y USD** (las ventas van casi todas en
# MAGIC dólares, los alquileres en pesos y en dólares). Cada vez que promedio precios filtro o agrupo por moneda.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER = "bootcamp.silver.propiedades"
GOLD = "bootcamp.gold"

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 1 — Python esencial
# MAGIC ## Ejercicio 1.1: Variables, tipos y operaciones

# COMMAND ----------

zona = "Palermo"
precio = 185000          # int
moneda = "USD"
metros = 72.5            # float
ambientes = 3
tiene_cochera = False    # bool
direccion = "Av. Santa Fe 3200"

for nombre, valor in [("zona", zona), ("precio", precio), ("metros", metros), ("tiene_cochera", tiene_cochera)]:
    print(f"{nombre:<14} {str(valor):<20} {type(valor).__name__}")

precio_m2 = round(precio / metros, 2)
print("\nPrecio por m2:", precio_m2)

# Strings
print(zona.upper(), zona.lower(), direccion.replace("Av.", "Avenida"), direccion[:2], direccion[-4:])

# Booleanos
es_grande = metros > 60
es_cara = precio > 200000
print("grande y barata:", es_grande and not es_cara, "| grande o con cochera:", es_grande or tiene_cochera)

# Conversiones de tipo
print(int(metros), float(precio), str(ambientes) + " ambientes", int("1500") + 1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.2: f-strings para reportes

# COMMAND ----------

prop = {"zona": "Belgrano", "moneda": "USD", "precio": 240000, "metros": 95}
print(f"Zona:   {prop['zona']}\nPrecio: {prop['moneda']} {prop['precio']:,}\nMetros: {prop['metros']} m2\n")

propiedades = [
    {"zona": "Belgrano",  "precio": 240000, "metros": 95},
    {"zona": "Caballito", "precio": 128000, "metros": 58},
    {"zona": "Tigre",     "precio": 310000, "metros": 160},
    {"zona": "Lanús",     "precio": 89000,  "metros": 47},
]
print(f"{'Zona':<12}{'Precio':>12}{'m2':>6}{'USD/m2':>11}")
print("-" * 41)
for p in propiedades:
    print(f"{p['zona']:<12}{p['precio']:>12,}{p['metros']:>6}{p['precio'] / p['metros']:>11.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.3: list, set y dict

# COMMAND ----------

# Lista
precios = [120000, 95000, 180000, 95000, 240000, 150000]
precios.append(99000)
print(len(precios), sum(precios), min(precios), max(precios), sorted(precios), precios[0], precios[-1])

# Set: set(lista) es mi SELECT DISTINCT
zonas_venta = set(["palermo", "belgrano", "palermo", "tigre", "lanus"])
zonas_alquiler = {"palermo", "caballito", "lanus"}
print("únicas venta:", zonas_venta)
print("unión:", zonas_venta | zonas_alquiler)
print("intersección:", zonas_venta & zonas_alquiler)
print("solo venta:", zonas_venta - zonas_alquiler)

# Dict: una fila de la tabla
fila = {"partido": "palermo", "tipo_operacion": "venta", "moneda": "USD", "precio": 185000, "metros": 72.5}
print(fila["partido"], list(fila.keys()), list(fila.values()))
fila["precio_por_m2"] = round(fila["precio"] / fila["metros"], 2)
for k, v in fila.items():
    print(f"  {k}: {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.4: for + función
# MAGIC Si los metros son 0 devuelvo `None` en vez de romper con `ZeroDivisionError`: es el mismo criterio que un
# MAGIC `NULL` en SQL, el valor no se puede calcular.

# COMMAND ----------

def calcular_precio_m2(precio, metros):
    """Precio por m2 redondeado a 2 decimales; None si no hay metros."""
    if not metros:
        return None
    return round(precio / metros, 2)


lote = [
    {"zona": "Palermo",  "precio": 185000, "metros": 72.5},
    {"zona": "Quilmes",  "precio": 98000,  "metros": 64},
    {"zona": "Nordelta", "precio": 420000, "metros": 0},     # dato roto a propósito
    {"zona": "Morón",    "precio": 110000, "metros": 80},
]
for i, p in enumerate(lote, start=1):
    m2 = calcular_precio_m2(p["precio"], p["metros"])
    print(f"{i}. {p['zona']:<10}{p['precio']:>10,}  {('sin dato' if m2 is None else f'{m2:,.2f}'):>10}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.5: Python → `spark.sql()` con f-strings
# MAGIC Esto es lo que `%sql` no puede hacer: iterar una lista y armar una consulta por elemento.
# MAGIC Los valores salen de una lista mía, no de un input de usuario; si vinieran de afuera usaría parámetros
# MAGIC (`spark.sql(query, args={...})`) para no quedar expuesto a SQL injection.

# COMMAND ----------

zonas = ["capital federal", "tigre", "pilar", "la plata"]
print(f"{'Partido':<18}{'Propiedades':>12}")
for z in zonas:
    n = spark.sql(f"SELECT count(*) AS n FROM {SILVER} WHERE partido = '{z}'").collect()[0]["n"]
    print(f"{z:<18}{n:>12,}")

tabla = "dim_zona"
display(spark.sql(f"DESCRIBE {GOLD}.{tabla}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.6: SparkSession y lazy evaluation

# COMMAND ----------

print("Spark", spark.version)
try:
    print("defaultParallelism:", spark.sparkContext.defaultParallelism)
except Exception as e:
    # En serverless no hay acceso al SparkContext: el cómputo lo administra Databricks y no expongo cores.
    print("Serverless: sparkContext no disponible ->", type(e).__name__)

df_ventas_usd = (
    spark.table(SILVER)
    .filter(F.col("tipo_operacion") == "venta")
    .filter(F.col("moneda") == "USD")
    .select("partido", "precio", "metros_cuadrados_totales", "ambientes")
)
# Hasta acá no se ejecutó nada: solo hay un plan.
df_ventas_usd.explain(True)

# COMMAND ----------

# MAGIC %md
# MAGIC En el plan optimizado los dos `filter` aparecen fusionados en un solo `Filter (... AND ...)` y el scan lee
# MAGIC solo las columnas que uso (column pruning), aunque la tabla tiene 19. Recién con la acción se ejecuta:

# COMMAND ----------

df_ventas_usd.show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 1.7: la misma query de 3 formas

# COMMAND ----------

df_api = (
    spark.table(SILVER).filter("tipo_operacion = 'venta' AND moneda = 'USD'")
    .groupBy("partido")
    .agg(F.count("*").alias("propiedades"), F.round(F.avg("precio"), 2).alias("precio_promedio"))
)
df_sql = spark.sql(f"""
    SELECT partido, count(*) AS propiedades, round(avg(precio), 2) AS precio_promedio
    FROM {SILVER}
    WHERE tipo_operacion = 'venta' AND moneda = 'USD'
    GROUP BY partido
""")
# Si dan lo mismo, la diferencia simétrica es vacía
print("Filas distintas entre API y SQL:", df_api.exceptAll(df_sql).count() + df_sql.exceptAll(df_api).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Forma 3: SQL puro
# MAGIC SELECT partido, count(*) AS propiedades, round(avg(precio), 2) AS precio_promedio
# MAGIC FROM bootcamp.silver.propiedades
# MAGIC WHERE tipo_operacion = 'venta' AND moneda = 'USD'
# MAGIC GROUP BY partido
# MAGIC ORDER BY propiedades DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC Las tres dan el mismo resultado porque Catalyst las compila al mismo plan físico. Mi criterio para elegir:
# MAGIC SQL para explorar y para lo que va a leer un analista; DataFrame API cuando la lógica es dinámica
# MAGIC (columnas o filtros que dependen de una lista o configuración) o la quiero testear con funciones de Python.

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 2 — Narrow transformations
# MAGIC ## Ejercicio 2.1: select, drop, rename

# COMMAND ----------

df = spark.table(SILVER)
df.printSchema()
print(f"Registros: {df.count():,}")

df.select("partido", "tipo_operacion", "precio").show(3)
df.select("partido", (F.col("precio") / 1000).alias("precio_miles")).show(3)
df.drop("_source_table", "_processing_timestamp").printSchema()
df.withColumnRenamed("metros_cuadrados_totales", "m2_totales").select("partido", "m2_totales").show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 2.2: filtros

# COMMAND ----------

f_igualdad = df.filter(F.col("tipo_operacion") == "venta")
f_rango    = df.filter(F.col("ambientes").between(2, 3))
f_texto    = df.filter(F.col("url").contains("palermo"))
f_lista    = df.filter(F.col("partido").isin("tigre", "pilar", "escobar"))
f_negacion = df.filter(~(F.col("moneda") == "USD"))

for nombre, d in [("igualdad", f_igualdad), ("rango", f_rango), ("contains", f_texto), ("isin", f_lista), ("negación", f_negacion)]:
    print(f"{nombre:<10}{d.count():>10,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 2.3: pipeline + `explain()`

# COMMAND ----------

df_grandes = (
    spark.table(SILVER)
    .filter(F.col("tipo_operacion") == "venta")
    .filter(F.col("moneda") == "USD")
    .filter(F.col("metros_cuadrados_totales") > 100)
    .select("partido", "precio", "metros_cuadrados_totales", "precio_por_m2", "ambientes")
)
df_grandes.explain(True)

# COMMAND ----------

# MAGIC %md
# MAGIC Escribí 3 `filter` y en el *Optimized Logical Plan* hay uno solo con las tres condiciones unidas por `AND`
# MAGIC (más los `isnotnull` que agrega Catalyst). El scan baja los predicados a Delta (`PushedFilters` / data skipping)
# MAGIC y lee solo las 5 columnas del `select`.

# COMMAND ----------

df_grandes.show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 2.4: una acción vs. acciones intermedias

# COMMAND ----------

import time

t0 = time.time()
# (A) Eficiente: transformaciones encadenadas y una sola acción
n_a = (spark.table(SILVER)
       .filter("tipo_operacion = 'venta'")
       .filter("moneda = 'USD'")
       .filter("ambientes >= 3")
       .count())
t_a = time.time() - t0

t0 = time.time()
# (B) Anti-patrón: un count() "para ver cómo va" después de cada paso
d1 = spark.table(SILVER).filter("tipo_operacion = 'venta'"); print("paso 1:", d1.count())
d2 = d1.filter("moneda = 'USD'");                           print("paso 2:", d2.count())
d3 = d2.filter("ambientes >= 3");                           n_b = d3.count()
t_b = time.time() - t0

print(f"A: {n_a:,} filas, 1 ejecución del DAG, {t_a:.1f}s")
print(f"B: {n_b:,} filas, 3 ejecuciones del DAG, {t_b:.1f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC Mismo resultado, pero B ejecuta el DAG 3 veces: cada `count()` vuelve a leer la tabla desde el principio,
# MAGIC porque Spark no guarda los resultados intermedios salvo que yo haga `cache()`. Con 500 mil filas la diferencia
# MAGIC es chica; con datos grandes es lo que separa un job de minutos de uno de horas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 2.5: `withColumn` + `when` (el CASE WHEN de PySpark)

# COMMAND ----------

df_categorias = df_grandes.withColumn(
    "categoria_precio",
    F.when(F.col("precio") < 80_000, "Económica")
     .when(F.col("precio") < 200_000, "Media")
     .when(F.col("precio") <= 500_000, "Premium")
     .otherwise("Lujo"),
)
df_categorias.groupBy("categoria_precio").count().orderBy("count", ascending=False).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 2.6: pipeline completo con una sola acción

# COMMAND ----------

df_por_ambiente = (
    spark.table(SILVER)
    .filter((F.col("tipo_operacion") == "alquiler") & (F.col("moneda") == "ARS"))
    .select("partido", "precio", "ambientes", "metros_cuadrados_totales")
    .filter(F.col("ambientes") > 0)
    .withColumn("precio_por_ambiente", F.round(F.col("precio") / F.col("ambientes"), 2))
    .orderBy(F.desc("precio_por_ambiente"))
)
df_por_ambiente.show(20)   # única acción

# COMMAND ----------

# MAGIC %md
# MAGIC Dispara **una** acción (`show`). El `orderBy` es wide (necesita un shuffle para ordenar globalmente), pero como
# MAGIC después viene `show(20)`, Spark lo resuelve con un `TakeOrderedAndProject` y no ordena las 200 mil filas.
# MAGIC
# MAGIC ## Ejercicio 2.7: `spark.sql()` vs DataFrame API

# COMMAND ----------

df_por_ambiente_sql = spark.sql(f"""
    SELECT partido, precio, ambientes, metros_cuadrados_totales,
           round(precio / ambientes, 2) AS precio_por_ambiente
    FROM {SILVER}
    WHERE tipo_operacion = 'alquiler' AND moneda = 'ARS' AND ambientes > 0
    ORDER BY precio_por_ambiente DESC
""")
df_por_ambiente.explain()
df_por_ambiente_sql.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC Los dos planes físicos son iguales (scan con los mismos filtros empujados, mismo `Project` y mismo `Sort`).
# MAGIC SQL y DataFrame API son dos formas de escribir; las dos terminan en el mismo plan lógico que optimiza Catalyst.
# MAGIC
# MAGIC ## Ejercicio 2.8: `spark.sql()` + f-strings para recorrer el catálogo

# COMMAND ----------

# (1) Venta en USD por partido
for z in ["capital federal", "tigre", "pilar", "la plata"]:
    r = spark.sql(f"""
        SELECT count(*) AS n, round(avg(precio)) AS promedio
        FROM {SILVER}
        WHERE partido = '{z}' AND tipo_operacion = 'venta' AND moneda = 'USD'
    """).collect()[0]
    print(f"{z:<18}{r['n']:>8,}  USD {r['promedio']:>12,.0f}")

# COMMAND ----------

# (2) Inventario del catálogo: registros y columnas de cada tabla
tablas = spark.sql("""
    SELECT table_schema, table_name FROM bootcamp.information_schema.tables
    WHERE table_schema IN ('bronze', 'silver', 'gold') AND table_type <> 'VIEW'
    ORDER BY 1, 2
""").collect()

print(f"{'Tabla':<45}{'Filas':>12}{'Cols':>6}")
for t in tablas:
    nombre = f"bootcamp.{t.table_schema}.{t.table_name}"
    d = spark.table(nombre)
    print(f"{nombre:<45}{d.count():>12,}{len(d.columns):>6}")

# COMMAND ----------

# (3) DESCRIBE dinámico de cada tabla Gold del star schema
for t in ["dim_zona", "dim_tipo_operacion", "dim_caracteristicas", "dim_tiempo", "fact_propiedades"]:
    cols = spark.sql(f"DESCRIBE {GOLD}.{t}").filter("col_name NOT LIKE '#%' AND col_name <> ''").collect()
    print(f"{t}: " + ", ".join(f"{c.col_name} {c.data_type}" for c in cols))

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 3 — Wide transformations
# MAGIC ## Ejercicio 3.1: groupBy + agg

# COMMAND ----------

fact = spark.table(f"{GOLD}.fact_propiedades")
dim_zona = spark.table(f"{GOLD}.dim_zona")
dim_tipo = spark.table(f"{GOLD}.dim_tipo_operacion")
dim_caract = spark.table(f"{GOLD}.dim_caracteristicas")

por_zona = (
    fact.groupBy("zona_id", "moneda")
    .agg(F.count("*").alias("cantidad"),
         F.round(F.avg("precio"), 2).alias("precio_promedio"),
         F.min("precio").alias("precio_min"),
         F.max("precio").alias("precio_max"))
    .orderBy(F.desc("cantidad"))
)
por_zona.explain()
por_zona.show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC Agrupo también por moneda: promediar pesos con dólares no tiene sentido. En el plan aparece
# MAGIC `Exchange hashpartitioning(zona_id, moneda)`: es el shuffle que junta todas las filas de una misma zona en la
# MAGIC misma partición. Antes hay un `HashAggregate` parcial (cada partición pre-agrega) y después el final, así viajan
# MAGIC por la red agregados y no filas.
# MAGIC
# MAGIC ## Ejercicio 3.2: JOIN simple

# COMMAND ----------

(fact.join(dim_zona, fact.zona_id == dim_zona.zona_id, "inner")
     .select("partido", "region", "precio", "precio_por_m2", "moneda")
     .show(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 3.3: JOIN del star schema completo
# MAGIC El enunciado nombra `dim_estado`; en mi modelo el estado vive en `dim_caracteristicas` (semana 5), así que uso
# MAGIC esa y su `estado_normalizado`. Separo por moneda por lo mismo de siempre.

# COMMAND ----------

resumen = (
    fact.join(dim_zona, "zona_id")
        .join(dim_tipo, "tipo_operacion_id")
        .join(dim_caract, "caracteristicas_id")
        .groupBy("partido", "tipo_operacion", "moneda")
        .agg(F.count("*").alias("cantidad"),
             F.round(F.avg("precio"), 2).alias("precio_promedio"),
             F.round(F.avg("precio_por_m2"), 2).alias("precio_m2_promedio"))
        .filter(F.col("cantidad") > 50)
        .orderBy(F.desc("precio_promedio"))
)
resumen.show(15)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 3.4: window functions — ranking por partido

# COMMAND ----------

ventas_usd = (
    fact.join(dim_zona, "zona_id").join(dim_tipo, "tipo_operacion_id")
        .filter((F.col("tipo_operacion") == "venta") & (F.col("moneda") == "USD"))
        .select("partido", "url", "precio", "metros_cuadrados_totales")
)
w = Window.partitionBy("partido").orderBy(F.desc("precio"))
ranking = (ventas_usd
           .withColumn("row_number", F.row_number().over(w))
           .withColumn("rank", F.rank().over(w))
           .filter(F.col("row_number") <= 3))
ranking.orderBy("partido", "row_number").show(30, truncate=60)

# COMMAND ----------

# MAGIC %md
# MAGIC `row_number()` numera 1, 2, 3 aunque haya empates; `rank()` les da el mismo puesto y saltea (1, 1, 3).
# MAGIC Para "top 3 de cada partido" uso `row_number` porque garantiza exactamente 3 filas. `rank` sirve cuando un
# MAGIC empate tiene que aparecer como empate (por ejemplo, un podio).

# COMMAND ----------

empates = ranking.filter(F.col("row_number") != F.col("rank")).count()
print("Filas del top 3 donde row_number y rank difieren (empates):", empates)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 3.5: `lag()` — salto de precio contra la anterior más barata

# COMMAND ----------

w_asc = Window.partitionBy("partido").orderBy("precio")
saltos = (ventas_usd
          .withColumn("precio_anterior", F.lag("precio", 1).over(w_asc))
          .withColumn("diferencia", F.col("precio") - F.col("precio_anterior")))

(saltos.groupBy("partido")
       .agg(F.max("diferencia").alias("mayor_salto"), F.count("*").alias("propiedades"))
       .orderBy(F.desc("mayor_salto"))
       .show(5))

# COMMAND ----------

# MAGIC %md
# MAGIC El mayor salto (USD 900.000 en Florencio Varela) es justo la propiedad más cara del partido: USD 1.500.000 contra
# MAGIC USD 600.000 de la anterior, en un partido del conurbano sur. Los saltos grandes aparecen en la cola alta, donde hay pocas publicaciones y
# MAGIC mucha distancia entre una y la siguiente. También es donde suelen estar los outliers (precios cargados con
# MAGIC ceros de más), así que antes de usar este número en un análisis miraría esas filas una por una.
# MAGIC
# MAGIC ## Ejercicio 3.6: persistir a Delta
# MAGIC `mode("overwrite")` hace la escritura idempotente: correr la celda de nuevo reemplaza la tabla, no duplica.

# COMMAND ----------

(resumen.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD}.resumen_zona_tipo_s6"))

leida = spark.table(f"{GOLD}.resumen_zona_tipo_s6")
print(f"Filas escritas: {resumen.count():,} | filas leídas: {leida.count():,}")
leida.orderBy(F.desc("cantidad")).show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejercicio 3.7: tres versiones de una query compleja — ¿cuántos shuffles?

# COMMAND ----------

resumen_sql = spark.sql(f"""
    SELECT z.partido, t.tipo_operacion, f.moneda,
           count(*) AS cantidad,
           round(avg(f.precio), 2) AS precio_promedio,
           round(avg(f.precio_por_m2), 2) AS precio_m2_promedio
    FROM {GOLD}.fact_propiedades f
    JOIN {GOLD}.dim_zona z            ON f.zona_id = z.zona_id
    JOIN {GOLD}.dim_tipo_operacion t  ON f.tipo_operacion_id = t.tipo_operacion_id
    JOIN {GOLD}.dim_caracteristicas c ON f.caracteristicas_id = c.caracteristicas_id
    GROUP BY z.partido, t.tipo_operacion, f.moneda
    HAVING count(*) > 50
    ORDER BY precio_promedio DESC
""")

for nombre, d in [("DataFrame API", resumen), ("spark.sql()", resumen_sql)]:
    print(f"===== {nombre} =====")
    d.explain()

# COMMAND ----------

# MAGIC %sql
# MAGIC EXPLAIN
# MAGIC SELECT z.partido, t.tipo_operacion, f.moneda, count(*) AS cantidad, round(avg(f.precio), 2) AS precio_promedio
# MAGIC FROM bootcamp.gold.fact_propiedades f
# MAGIC JOIN bootcamp.gold.dim_zona z            ON f.zona_id = z.zona_id
# MAGIC JOIN bootcamp.gold.dim_tipo_operacion t  ON f.tipo_operacion_id = t.tipo_operacion_id
# MAGIC JOIN bootcamp.gold.dim_caracteristicas c ON f.caracteristicas_id = c.caracteristicas_id
# MAGIC GROUP BY z.partido, t.tipo_operacion, f.moneda
# MAGIC HAVING count(*) > 50

# COMMAND ----------

# MAGIC %md
# MAGIC Las tres versiones tienen el mismo plan. Y hay **menos** shuffles de los que dice la teoría ("cada JOIN es un
# MAGIC shuffle"): las dimensiones son chicas (31, 2 y 27 filas), así que Spark las manda enteras a cada executor
# MAGIC (`BroadcastHashJoin`) y la fact no se mueve. En el plan hay tres `Exchange SinglePartition` minúsculos (juntar
# MAGIC cada dimensión para broadcastearla) y dos shuffles de verdad: `hashpartitioning` para el `GROUP BY` y
# MAGIC `rangepartitioning` para el `ORDER BY`. Es la razón práctica por la que en un star schema conviene tener
# MAGIC dimensiones chicas.

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte 4 — Reflexión
# MAGIC
# MAGIC **1. Narrow vs. wide.** En una narrow cada partición de salida depende de una sola partición de entrada
# MAGIC (`filter`, `select`, `withColumn`): se resuelve en el lugar, sin mover datos. En una wide (`groupBy`, `join`,
# MAGIC `orderBy`, `distinct`) una partición de salida necesita filas de muchas particiones, así que hay un shuffle:
# MAGIC escribir a disco, mandar por red y volver a leer. Es la operación más cara de Spark y en el plan aparece como
# MAGIC `Exchange`.
# MAGIC
# MAGIC **2. `.count()` en el medio.** Cada acción ejecuta el DAG completo desde la fuente. Tres `count()` intermedios
# MAGIC más la acción final son cuatro lecturas de la tabla y cuatro ejecuciones, para un solo resultado útil. Si
# MAGIC necesito el número para validar, lo calculo una vez al final, o hago `cache()` del intermedio sabiendo lo que
# MAGIC cuesta en memoria.
# MAGIC
# MAGIC **3. De SQL a PySpark.** No arranco de cero. Primero corro la query en `spark.sql()` tal cual (ya es PySpark y
# MAGIC ya me da un DataFrame), guardo el resultado como referencia y después traduzco por partes, CTE por CTE, a
# MAGIC DataFrame API, comparando cada paso con `exceptAll` contra la versión SQL. Solo traduzco si gano algo: lógica
# MAGIC parametrizable, funciones reutilizables o tests. Si no, la dejo en SQL.
