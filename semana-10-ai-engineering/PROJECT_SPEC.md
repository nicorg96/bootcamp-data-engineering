# Pipeline de propiedades — spec del proyecto

## Objetivo
Responder preguntas sobre el mercado inmobiliario de CABA y GBA (precio por m², oferta por zona, evolución mensual)
a partir de un dump de publicaciones de un portal, con un modelo confiable y reproducible.

## Flujo
`landing` (CSV tal cual) → `bronze` (todo STRING + auditoría) → `silver` (tipado, limpio, sin duplicados) →
`gold` (star schema) → `semantica` (views para consumo).

## Reglas transversales
1. Cada capa lee solo de la anterior.
2. Idempotencia: correr cualquier paso dos veces deja el mismo resultado.
3. Los precios conviven en ARS y USD: toda métrica de precio se calcula por moneda.
4. Lo que se descarta en una capa se cuenta y se documenta.

## Criterios de aceptación del pipeline completo
| Criterio | Valor esperado |
|---|---|
| Filas en Silver | 530.968 |
| Filas en la fact | = filas en Silver |
| `row_hash` repetidos en la fact | 0 |
| FKs nulas u huérfanas en la fact | 0 en las 5 dimensiones |
| Segunda corrida incremental | `MERGE` con 0 filas insertadas, actualizadas y borradas |
