# Semántica — esquema `bootcamp.semantica`

| View | Grano | Uso |
|---|---|---|
| `v_propiedades_completa` | una publicación con todas sus dimensiones | base de exploración y del dashboard |
| `v_propiedades_venta_usd` | una publicación de venta en USD | análisis de precios de venta |
| `v_comparativa_zonas` | un partido (venta, USD) | comparar zonas sin escribir JOINs |
| `v_metricas_zona` | partido × tipo de operación × moneda | KPIs del dashboard |

- El dashboard y los analistas leen solo de acá, nunca de Gold.
- Ninguna view promedia precios de monedas distintas.
- Cada view lleva `COMMENT` con su grano.
