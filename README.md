# Bootcamp Data Engineering — ejercicios resueltos

Mis ejercicios del bootcamp **Fundamentos de Ingeniería de Datos** de [Luciano Argolo](https://lucianoargolo.com),
resueltos en Databricks (Free Edition, serverless, Unity Catalog), semana por semana.

Desde la semana 2 todo gira alrededor del mismo dataset, ~1,2 millones de publicaciones de propiedades de CABA y GBA,
que va pasando por las capas: CSV crudo → Bronze → Silver → star schema en Gold → views semánticas → Workflow con
data quality → dashboard. El trabajo final aplica todo eso a otro dominio:
**[pulso-economico-ar](https://github.com/nicorg96/pulso-economico-ar)**.

| Semana | Tema | Qué hay |
|---|---|---|
| [01](semana-01-sql-base) | SQL base y JOINs | consultas sobre `samples.nyctaxi` y práctica de JOINs con tablas propias |
| [02](semana-02-ctes-window-eda) | Catálogo, Bronze, CTEs, window functions, EDA | carga del CSV de propiedades y exploración |
| [03](semana-03-medallion-delta) | Arquitectura Medallion y Delta | Silver tipado y deduplicado (530.968 filas) y primeras tablas Gold |
| [04](semana-04-modelado-carga-idempotencia) | Modelado dimensional, carga e idempotencia | star schema y comparación de `INSERT INTO` / `OVERWRITE` / `MERGE` / `REPLACE WHERE` |
| [05](semana-05-facts-dims-scd) | Facts, dimensiones y SCDs | SCD 1/2/3 con `MERGE`, reconstrucción idempotente del star schema y queries analíticas |
| [06](semana-06-python-pyspark) | Python y PySpark | lazy evaluation, Catalyst, narrow vs. wide, JOINs, window functions, escritura a Delta |
| [07](semana-07-marca-personal) | Marca personal | (sin código) |
| [08](semana-08-apis-semantica-optimizacion) | APIs, capa semántica, optimización y gobernanza | DolarAPI y OpenMeteo a Bronze, views, `OPTIMIZE`/`ZORDER`, `VACUUM`, `GRANT` |
| [09](semana-09-workflows-dq-dashboards) | Workflows, data quality y dashboards | Asset Bundle con job (dims en paralelo, modo full/incremental), checks de calidad y dashboard |
| [10](semana-10-ai-engineering) | AI engineering | specs por capa y reglas para trabajar con un agente de código |
| [11](semana-11-trabajo-final) | Trabajo final | → [pulso-economico-ar](https://github.com/nicorg96/pulso-economico-ar) |

## Decisiones que se repiten en todo el repo

- **Idempotencia.** Desde la semana 5, cualquier notebook o task se puede correr dos veces con el mismo resultado:
  `CREATE OR REPLACE` + `INSERT OVERWRITE`, o `MERGE` con una clave determinística (`md5(url | precio)`). En la
  semana 4 un `INSERT INTO` corrido dos veces duplicó `dim_zona`, y la semana 5 lo corrige.
- **Nunca mezclar monedas.** En el dataset conviven precios en ARS y USD; todo promedio de precio se calcula por moneda.
- **LEFT JOIN en la fact.** Una publicación no se pierde porque le falte una dimensión: la FK queda nula y se mide como
  check de calidad. En la carga actual hay 0 FKs nulas.
- **Medir antes de afirmar.** Cada conclusión de los notebooks sale de una query que está en el mismo notebook.

## Cómo correrlo

Los notebooks están en formato Jupyter (`.ipynb`), así que GitHub los muestra con las notas y el código de cada
celda. Se importan a Databricks con **Workspace → Import** o con el CLI:

```powershell
databricks workspace import-dir . /Workspace/Users/<tu_usuario>/bootcamp-data-engineering
```

Orden: semana 2 (catálogo `bootcamp` y Bronze), 3 (Silver), 4 y 5 (Gold); el resto lee de ahí. La semana 9 se
despliega como bundle (ver su README). El dataset es el `properties_raw` que provee el bootcamp; no está en el repo.
