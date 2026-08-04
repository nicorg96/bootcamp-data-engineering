# Semana 11 — Trabajo práctico final

El trabajo final está en su propio repositorio: **[pulso-economico-ar](https://github.com/nicorg96/pulso-economico-ar)**.

Es un lakehouse en Databricks que baja todos los días datos públicos de la economía argentina (dólar, inflación, IPC
por rubro, salarios y tasas de plazo fijo) y responde cuatro preguntas en un dashboard: cuánta brecha hay entre los
dólares, si el dólar le ganó a la inflación, si los salarios le ganan a los precios y dónde conviene hacer un plazo
fijo.

Integra lo de todas las semanas:

| Semana | Dónde se aplica en el trabajo final |
|---|---|
| 1-2 · SQL, CTEs, window functions, EDA | exploración de las series y deduplicación con `ROW_NUMBER` en Silver |
| 3 · Medallion y Delta | landing → bronze → silver → gold en Unity Catalog |
| 4 · Idempotencia | `MERGE` con hash de fila y `REPLACE WHERE`; re-correr un día no duplica nada |
| 5 · Facts, dims y SCDs | galaxy schema con 3 facts; SCD1 en dimensiones de catálogo y SCD2 para las tasas de cada banco |
| 6 · PySpark | ingesta de JSON a Bronze |
| 8 · APIs, capa semántica, optimización y gobernanza | 3 APIs con reintentos, 6 views semánticas, Z-ORDER / liquid clustering, `VACUUM`, `GRANT` |
| 9 · Workflows, data quality y dashboards | job de 14 tareas con schedule diario, 19 checks de calidad y dashboard AI/BI, todo como código |
| 10 · AI engineering | `CLAUDE.md` con las reglas del proyecto y una spec con criterios de aceptación |
