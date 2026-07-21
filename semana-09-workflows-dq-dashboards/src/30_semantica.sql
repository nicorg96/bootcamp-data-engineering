-- Capa semántica que consume el dashboard (semana 8 + v_metricas_zona).
CREATE SCHEMA IF NOT EXISTS bootcamp.semantica;

CREATE OR REPLACE VIEW bootcamp.semantica.v_propiedades_completa
COMMENT 'Fact de propiedades con todas sus dimensiones desnormalizadas. Grano: una publicación.'
AS
SELECT f.row_hash, f.url, f.moneda, f.precio, f.precio_por_m2, f.metros_cuadrados_totales,
       f.metros_cuadrados_cubiertos, f.ambientes, f.expensas,
       dz.partido, dz.region, dz.ciudad,
       dt.tipo_operacion, dt.categoria,
       dc.estado_normalizado AS estado, dc.cochera,
       dor.orientacion, dor.tipo_orientacion,
       ti.fecha, ti.anio, ti.mes
FROM bootcamp.gold.fact_propiedades f
LEFT JOIN bootcamp.gold.dim_zona dz            ON f.zona_id = dz.zona_id
LEFT JOIN bootcamp.gold.dim_tipo_operacion dt  ON f.tipo_operacion_id = dt.tipo_operacion_id
LEFT JOIN bootcamp.gold.dim_caracteristicas dc ON f.caracteristicas_id = dc.caracteristicas_id
LEFT JOIN bootcamp.gold.dim_orientacion dor    ON f.orientacion_id = dor.orientacion_id
LEFT JOIN bootcamp.gold.dim_tiempo ti          ON f.fecha_id = ti.fecha_id;

CREATE OR REPLACE VIEW bootcamp.semantica.v_metricas_zona
COMMENT 'Métricas por partido, tipo de operación y moneda. Nunca promediar entre monedas.'
AS
SELECT partido, region, tipo_operacion, moneda,
       count(*)                     AS total_propiedades,
       round(avg(precio), 2)        AS precio_promedio,
       round(avg(precio_por_m2), 2) AS precio_m2_promedio,
       round(avg(ambientes), 2)     AS ambientes_promedio
FROM bootcamp.semantica.v_propiedades_completa
GROUP BY partido, region, tipo_operacion, moneda;
