# Landing

| Aspecto | Valor |
|---|---|
| Input | `properties_raw.csv` en un Volume de Unity Catalog |
| Output | archivo sin modificar en el Volume |
| Transformación | ninguna |

- El archivo no se edita ni se renombra: es la única copia del dato original.
- Si llega un archivo nuevo, se guarda con la fecha en el nombre; nunca se pisa el anterior.
