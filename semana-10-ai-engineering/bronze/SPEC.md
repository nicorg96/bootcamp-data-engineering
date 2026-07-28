# Bronze — `bootcamp.bronze.properties_bronze`

| Aspecto | Valor |
|---|---|
| Input | CSV de landing |
| Tipos | todas las columnas STRING (salvo `id`); sin casteos |
| Metadata | `_rescued_data` (lo que no encaja en el schema) |
| Idempotencia | recarga completa del archivo; Bronze es la foto del CSV |

- Bronze no interpreta: no limpia, no filtra, no deduplica. Si un valor viene roto, llega roto.
- `_rescued_data` no se descarta: es la evidencia de filas mal formadas.

## Criterios de aceptación
- Filas en Bronze = filas del CSV (1.246.131).
- Columnas en Bronze = columnas del CSV + metadata.
