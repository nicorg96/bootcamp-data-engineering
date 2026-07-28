# Gold — star schema

## Dimensiones
| Tabla | BK | SCD | Notas |
|---|---|---|---|
| `dim_zona` | `partido` + `region` | 1 (variante SCD2 en `dim_zona_scd2`) | `ciudad` = CABA / GBA |
| `dim_tipo_operacion` | `tipo_operacion` | 1 | `categoria`: venta → residencial, alquiler → temporal, otro |
| `dim_caracteristicas` | `estado` + `cochera` | 1 | `estado_normalizado` agrupa los valores sucios |
| `dim_orientacion` | `orientacion` | 1 | `tipo_orientacion`: cardinal, frente/contrafrente o sin especificar |
| `dim_tiempo` | `fecha` | — | `fecha_id` = `yyyyMMdd` (BIGINT), desde `fecha_publicacion` |

SK: `ROW_NUMBER()` sobre la BK, determinística mientras se reconstruyan dims y fact juntas. En carga incremental
real: `IDENTITY` + `MERGE` de solo inserción.

## Fact — `fact_propiedades`
- Grano: una publicación. PK `row_hash = md5(url | precio)`.
- `url` queda como degenerate dimension.
- JOINs a las dimensiones con `LEFT JOIN` (un hecho no se pierde por una dimensión incompleta); null-safe (`<=>`)
  donde la BK puede ser nula.
- Carga `full`: `INSERT OVERWRITE`. Carga `incremental`: `MERGE` por `row_hash`.

## Criterios de aceptación
- Filas de la fact = filas de Silver; `row_hash` único.
- 0 FKs nulas u huérfanas.
- Cada dimensión: 0 BKs duplicadas.
