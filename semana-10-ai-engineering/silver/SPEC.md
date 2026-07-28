# Silver — `bootcamp.silver.propiedades`

| Aspecto | Valor |
|---|---|
| Input | `bronze.properties_bronze` |
| Grano | una publicación (URL + precio) |
| Idempotencia | `DROP`/`CREATE` + carga completa desde Bronze |

## Transformaciones
1. Tipos reales: `precio`, `expensas`, superficies en DECIMAL; `ambientes` INT; `fecha_publicacion` DATE.
2. `moneda` normalizada a `ARS` / `USD` (la fuente trae "dolares", "US$", "pesos", etc.).
3. Textos en minúscula y sin espacios sobrantes (`partido`, `region`, `tipo_operacion`, `orientacion`, `estado`).
4. `zona` se separa en `partido` y `region`.
5. `antiguedad` solo si es un número entre 0 y 200; si no, NULL.
6. Derivado: `precio_por_m2 = precio / metros_cuadrados_totales`.

## Filtros (se descartan y se cuentan)
- `precio <= 0`, `metros_cuadrados_totales <= 0` o `tipo_operacion` nulo.
- `zona` que no es de CABA ni GBA, o que vino mal parseada (sin guion o de más de 50 caracteres).
- Duplicados por `(url, precio)`: queda una fila (`ROW_NUMBER`).

## Criterios de aceptación
- 530.968 filas; 0 duplicados por `(url, precio)`.
- 0 nulos en `partido`, `region`, `tipo_operacion` y `fecha_publicacion`.
- `tipo_operacion` ∈ {`alquiler`, `venta`}; `moneda` ∈ {`ARS`, `USD`}.
