# Semana 9 — Workflows, data quality y dashboards

Llevé el pipeline de propiedades de las semanas 3 a 5 a un **Workflow de Databricks**, con chequeos de calidad como
task y un **dashboard AI/BI** sobre la capa semántica. En vez de armar el job y el dashboard a mano en la UI, los
definí como código en un Databricks Asset Bundle, así se pueden versionar, revisar y volver a desplegar.

```
semana-09-workflows-dq-dashboards/
├── databricks.yml                         # bundle: targets dev / prod, schedule y alertas en prod
├── resources/
│   ├── propiedades_pipeline.job.yml       # el Workflow (ejercicios 1.1 a 1.3)
│   └── propiedades.dashboard.yml
├── src/                                   # una task = un archivo SQL
│   ├── 00_validar_capas.sql               # 2.1: Bronze y Silver con datos y Silver <= Bronze
│   ├── 10..14_dim_*.sql                   # 5 dimensiones (misma lógica que la semana 5)
│   ├── 20_fact_full.sql                   # modo=full: INSERT OVERWRITE
│   ├── 21_fact_incremental.sql            # modo=incremental: MERGE por row_hash
│   ├── 30_semantica.sql                   # views que consume el dashboard
│   └── 40_data_quality.sql                # 2.2 y 2.3: PK, FKs, rangos → ops.dq_resultados
└── dashboards/propiedades.lvdash.json     # ejercicios 3.1 a 3.3
```

## Parte 1 — Workflow

```
                 ┌─ dim_zona ───────────┐
                 ├─ dim_tipo_operacion ─┤                ┌─ true ── fact_full ─────────┐
validar_capas ───┼─ dim_caracteristicas ┼── es_carga_full┤                             ├─ semantica ── data_quality
                 ├─ dim_orientacion ────┤   (¿modo=full?) └─ false ─ fact_incremental ──┘
                 └─ dim_tiempo ─────────┘
```

- **1.1 DAG.** Las cinco dimensiones no dependen entre sí, así que corren en paralelo. La fact espera a que
  terminen todas y data quality corre al final. Bronze y Silver se cargaron en las semanas 2 y 3 desde un CSV
  estático, que no tiene nada nuevo para traer, así que el job arranca validándolas en lugar de recargarlas. La cadena completa
  API → Bronze → Silver → Gold, orquestada todos los días, está en mi trabajo final,
  [pulso-economico-ar](https://github.com/nicorg96/pulso-economico-ar).
- **1.2 Schedule, reintentos y alertas.** En el target `prod` el job corre todos los días a las 6:00
  (`0 0 6 * * ?`, hora de Argentina) y manda un mail si falla. La primera task tiene 1 reintento a los 5 minutos. En
  `dev` el schedule queda en pausa.
- **1.3 Parámetros.** `fecha_carga` (vacío = hoy) se pasa a la task de la fact y queda en `_refresh_timestamp`. `modo`
  decide la rama con una *condition task*. `full` reconstruye la fact con `INSERT OVERWRITE` e `incremental` hace un
  `MERGE` por `row_hash` (inserta lo nuevo, actualiza las FKs que cambiaron y borra lo que ya no está en Silver).
  Apliqué el modo a la fact porque es la tabla que en producción crecería todos los días.

**¿Por qué a las 6 y no a las 14?** A las 6 nadie está mirando los datos: el pipeline termina antes de que arranque la
jornada, el warehouse no compite con las consultas de los analistas y, si algo falla, hay margen para arreglarlo antes
de que alguien abra el dashboard. A las 14 los datos se actualizarían a mitad del día, con gente consultando.

**¿Y si una corrida tarda más y se pisa con la siguiente?** El job tiene `max_concurrent_runs: 1` con cola: la nueva
corrida espera a que termine la anterior en vez de correr en paralelo. Además todas las escrituras son idempotentes,
así que aunque se pisaran el resultado final sería el mismo.

### Cómo correrlo

```powershell
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev
databricks bundle run propiedades_pipeline -t dev --params modo=full
databricks bundle run propiedades_pipeline -t dev --params modo=incremental,fecha_carga=2026-12-07
```

Lo corrí en los dos modos y terminó en verde. La segunda corrida, incremental y sobre los mismos datos, hizo un
`MERGE` con 0 filas insertadas, 0 actualizadas y 0 borradas: es la prueba de que el pipeline es idempotente.

## Parte 2 — Data quality

Los checks son una task del workflow, no queries que corro a mano. Cada resultado queda en `bootcamp.ops.dq_resultados`
con el `run_id`, así tengo la historia de la calidad del dato. Si falla un check con severidad `ERROR`, la task falla
con `raise_error`, el workflow queda en rojo y llega la alerta.

| Check | Severidad | Resultado |
|---|---|---|
| `fact_igual_silver`: la fact tiene las mismas filas que Silver (530.968) | ERROR | 0 |
| `pk_unica`: `row_hash` sin repetidos | ERROR | 0 |
| `fk_*`: FKs huérfanas o nulas contra las 5 dimensiones | ERROR | 0 |
| `rango_precio`: precio < 0 o > 50 millones | WARN | 0 |
| `rango_m2`: m² totales ≤ 0 o > 10.000 | WARN | 207 |
| `rango_ambientes`: ambientes < 0 o > 20 | WARN | 52 |

**2.1 ¿Por qué Bronze tiene más filas que Gold?** Bronze tiene 1.246.131 filas y Silver 530.968. El ETL de Silver
(semana 3) descarta las filas con precio o m² totales ≤ 0, sin tipo de operación o con una zona que no es de CABA o GBA (o
que vino mal parseada), y deduplica por URL + precio
(el mismo aviso relevado varias veces). Gold tiene exactamente las filas de Silver, porque la fact es una publicación por fila y los JOINs son
LEFT. Bronze ≥ Silver ≥ Gold es lo esperable. Lo raro sería lo contrario, y por eso es la primera validación del job.

Los rangos de m² y ambientes quedan como `WARN` porque son errores de carga de la fuente (superficies de más de 10.000 m²
o más de 20 ambientes en un departamento, valores que no son creíbles para una publicación residencial). No tengo con qué corregirlos y frenar todo el pipeline por 200 filas de 530 mil
sería peor. Quedan medidos y visibles.

## Parte 3 — Dashboard

El dashboard *Propiedades CABA y GBA* lee solo de `bootcamp.semantica`, nunca de las tablas Gold:

- **KPIs (3.1):** publicaciones en venta, precio promedio en USD y partido con más publicaciones.
- **Gráficos (3.2):** top 10 partidos por USD/m² (solo los que tienen 30 publicaciones o más, para que un promedio de 3
  propiedades no encabece el ranking) y la distribución por ambientes (1, 2, 3, 4, 5+), en cantidad y precio promedio.
- **Filtros (3.3):** selección múltiple de partidos (que sirve también para comparar 3 a 5 zonas lado a lado) y rango
  de precio en USD.

En los dashboards AI/BI los filtros son widgets que se aplican a los datasets que tienen ese campo; no hace falta
escribir `WHERE partido = {{zona}}` en cada query.

El refresh diario se programa desde la UI del dashboard (*Schedule*) a las 7:00. **¿Por qué una hora después del
pipeline?** Porque si refresca al mismo tiempo que corre el job, puede leer la fact a mitad de la carga o, más
probable, la del día anterior, y mostrar datos viejos durante todo el día. La hora de margen cubre una corrida lenta o
un reintento.

## Parte 4 — Reflexión

**1. ¿Por qué data quality tiene que ser una task del workflow?** Porque una query manual depende de que alguien se
acuerde de correrla y de mirar el resultado. Como task, corre siempre, en el momento justo (después de cargar y antes
de que alguien consuma), deja registro y puede frenar el pipeline. Así me entero yo de que algo falló, y no el
analista al ver un número raro.

**2. ¿Views semánticas o tablas Gold para el dashboard?** Con las views, la lógica (JOINs, filtros de moneda, nombres de
negocio) está en un solo lugar, y si cambio el modelo de Gold ajusto la view y el dashboard no se rompe. Además
puedo dar permisos sobre las views sin exponer las tablas.

**3. ¿Cómo decido la frecuencia de refresh?** Primero, cada cuánto cambia el dato en la fuente: refrescar cada hora un
dato que llega una vez por día solo gasta cómputo. Después, cada cuánto se toman decisiones con ese dashboard, cuánto
cuesta cada refresh y a qué hora termina el pipeline del que depende.

**4. Preguntas al analista antes de armar un dashboard:** ¿qué decisión va a tomar con esto y quién lo va a usar?
¿Cuáles son las 3 a 5 métricas que importan y cómo se define cada una (por ejemplo, ¿"precio promedio" en qué
moneda?, ¿con o sin outliers?)? ¿Qué nivel de detalle y qué filtros necesita? ¿Cada cuánto lo mira y con qué
frescura? ¿Contra qué lo compara hoy, para validar que los números coinciden?
