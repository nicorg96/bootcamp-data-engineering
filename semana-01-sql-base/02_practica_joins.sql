-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 🚀 Bootcamp de Data Engineering - Joins en SQL
-- MAGIC
-- MAGIC 🧠 Comencé este *code chunk* definiendo el lenguaje que utilizaré. En este caso se trata de Markdown (%md).  
-- MAGIC 💻 Luego ejecutaré las consultas que crean las tablas de **clientes, productos, órdenes, empleados**.  
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC -- =========================================
-- MAGIC -- ⚙️ Setup: Tablas de Práctica
-- MAGIC -- =========================================
-- MAGIC
-- MAGIC -- Este entorno contiene 4 tablas diseñadas para practicar
-- MAGIC -- distintos tipos de JOINs (INNER, LEFT, RIGHT, FULL y SELF).
-- MAGIC
-- MAGIC -- -----------------------------------------
-- MAGIC -- Tabla: clientes
-- MAGIC -- -----------------------------------------
-- MAGIC -- • 6 registros
-- MAGIC -- • Ciudades de Argentina
-- MAGIC -- • Incluye un cliente sin órdenes (Pedro)
-- MAGIC
-- MAGIC -- Columnas:
-- MAGIC -- cliente_id  : identificador único del cliente
-- MAGIC -- nombre      : nombre del cliente
-- MAGIC -- ciudad      : ciudad de residencia
-- MAGIC
-- MAGIC
-- MAGIC -- -----------------------------------------
-- MAGIC -- Tabla: productos
-- MAGIC -- -----------------------------------------
-- MAGIC -- • 8 productos
-- MAGIC -- • Categorías: Electrónica, Audio, Accesorios, Muebles
-- MAGIC -- • Incluye un producto nunca vendido (Silla Gamer)
-- MAGIC
-- MAGIC -- Columnas:
-- MAGIC -- producto_id : identificador único del producto
-- MAGIC -- nombre      : nombre del producto
-- MAGIC -- categoria   : categoría del producto
-- MAGIC -- precio      : precio unitario
-- MAGIC
-- MAGIC
-- MAGIC -- -----------------------------------------
-- MAGIC -- Tabla: ordenes
-- MAGIC -- -----------------------------------------
-- MAGIC -- • 11 órdenes
-- MAGIC -- • Rango de fechas: enero a mayo 2024
-- MAGIC -- • Incluye referencias inexistentes:
-- MAGIC --     - cliente_id = 99
-- MAGIC --     - producto_id = 999
-- MAGIC
-- MAGIC -- Columnas:
-- MAGIC -- orden_id    : identificador de la orden
-- MAGIC -- cliente_id  : referencia al cliente
-- MAGIC -- producto_id : referencia al producto
-- MAGIC -- fecha       : fecha de la orden
-- MAGIC -- cantidad    : cantidad comprada
-- MAGIC
-- MAGIC
-- MAGIC -- -----------------------------------------
-- MAGIC -- Tabla: empleados
-- MAGIC -- -----------------------------------------
-- MAGIC -- • 8 personas
-- MAGIC -- • Estructura jerárquica de 3 niveles
-- MAGIC -- • Incluye CEO sin jefe (para practicar SELF JOIN)
-- MAGIC
-- MAGIC -- Columnas:
-- MAGIC -- empleado_id : identificador del empleado
-- MAGIC -- nombre      : nombre del empleado
-- MAGIC -- puesto      : cargo
-- MAGIC -- jefe_id     : referencia al jefe (puede ser NULL)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #💻Bloque de Códigos

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Catalog

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS bootcamp;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bloque 1 - Schema

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS bootcamp.practice;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bloque 2 - Tabla de Clientes

-- COMMAND ----------

CREATE OR REPLACE TABLE bootcamp.practice.clientes (
cliente_id INT,
nombre STRING,
email STRING,
ciudad STRING
);
INSERT INTO bootcamp.practice.clientes VALUES
(1, 'Ana', 'ana@email.com', 'Buenos Aires'),
(2, 'Carlos', 'carlos@email.com', 'Córdoba'),
(3, 'María', 'maria@email.com', 'Buenos Aires'),
(4, 'Diego', 'diego@email.com', 'Rosario'),
(5, 'Laura', 'laura@email.com', 'Mendoza'),
(6, 'Pedro', 'pedro@email.com', 'Buenos Aires'); -- Sin órdenes

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bloque 3 - Tabla de Productos

-- COMMAND ----------

CREATE OR REPLACE TABLE bootcamp.practice.productos (
producto_id INT,
nombre STRING,
categoria STRING,
precio DOUBLE
);
INSERT INTO bootcamp.practice.productos VALUES
(101, 'Laptop Pro', 'Electrónica', 1200.00),
(102, 'Mouse Inalámbrico', 'Electrónica', 35.00),
(103, 'Teclado Mecánico', 'Electrónica', 89.00),
(104, 'Monitor 27"', 'Electrónica', 450.00),
(105, 'Auriculares BT', 'Audio', 75.00),
(106, 'Webcam HD', 'Accesorios', 55.00),
(107, 'Hub USB-C', 'Accesorios', 42.00),
(108, 'Silla Gamer', 'Muebles', 380.00); -- Nunca vendida

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bloque 4 - Tabla de Órdenes

-- COMMAND ----------

CREATE OR REPLACE TABLE bootcamp.practice.ordenes (
orden_id INT,
cliente_id INT,
producto_id INT,
cantidad INT,
fecha DATE
);
INSERT INTO bootcamp.practice.ordenes VALUES
(1001, 1, 101, 1, '2024-01-15'),
(1002, 1, 102, 2, '2024-01-15'),
(1003, 2, 103, 1, '2024-02-01'),
(1004, 3, 101, 1, '2024-02-10'),
(1005, 3, 105, 3, '2024-02-10'),
(1006, 4, 104, 1, '2024-03-05'),
(1007, 5, 106, 2, '2024-03-12'),
(1008, 5, 107, 1, '2024-03-12'),
(1009, 2, 102, 1, '2024-04-01'),
(1010, 99, 101, 1, '2024-04-15'), -- cliente_id=99 NO existe
(1011, 1, 999, 2, '2024-05-01'); -- producto_id=999 NO existe

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bloque 5 - Tabla de Empleados
-- MAGIC

-- COMMAND ----------

CREATE OR REPLACE TABLE bootcamp.practice.empleados (
empleado_id INT,
nombre STRING,
cargo STRING,
jefe_id INT
);
INSERT INTO bootcamp.practice.empleados VALUES
(1, 'Roberto', 'CEO', NULL),
(2, 'Silvia', 'Directora de Datos', 1),
(3, 'Martín', 'Director Comercial', 1),
(4, 'Lucía', 'Data Engineer Sr', 2),
(5, 'Pablo', 'Data Engineer Jr', 4),
(6, 'Camila', 'Data Analyst', 2),
(7, 'Tomás', 'Vendedor Sr', 3),
(8, 'Valentina', 'Vendedora Jr', 3);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Ejercicios de _Inner Joins_

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 - Pregunta: Muestra todos los clientes que tienen órdenes, junto con los detalles. Incluye: cliente_id, nombre del cliente, ciudad, orden_id, producto_id, cantidad, fecha.
-- MAGIC

-- COMMAND ----------

SELECT
c.cliente_id,
c.nombre,
c.email,
c.ciudad
FROM  bootcamp.practice.clientes c
INNER JOIN  bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 🔍 Reflexión: ¿Por qué Pedro (cliente_id=6) no aparece en los resultados?
-- MAGIC Pedro no aparece en los resultados de la consulta anterior porque no ha tenido órdenes registradas en la tabla de ordenes. 
-- MAGIC Al realizarse un inner join se cruzan ambas tablas y nos quedamos con lo que figure en ambas. 

-- COMMAND ----------

--SELECT
--*
--FROM  bootcamp.practice.clientes
--WHERE nombre = 'Pedro'

SELECT 
*
FROM bootcamp.practice.ordenes
WHERE cliente_id = 6

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 - Pregunta: Muestra todas las órdenes con el nombre del producto y calcula el total (cantidad × precio). Incluye: orden_id, fecha, nombre del producto categoría, cantidad, precio unitario, _total_

-- COMMAND ----------

SELECT
p.nombre,
p.categoria,
o.cantidad,
p.precio,
o.cantidad * p.precio AS total
FROM  bootcamp.practice.ordenes o
INNER JOIN  bootcamp.practice.productos p ON o.producto_id = p.producto_id
ORDER BY total DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 🔍 Reflexión: ¿Por qué la orden 1011 no aparece?
-- MAGIC La razón por la que no aparece la orden mencionada es porque el producto asociado a esa orden no está mappeado en la tabla de productos. 
-- MAGIC Al realizarse un inner join tomando como clave el producto_id, solo nos quedamos con aquellas órdenes que contengan productos que estén en la tabla de productos y órdenes. 

-- COMMAND ----------

--SELECT * 
--FROM bootcamp.practice.ordenes
--WHERE orden_id = 1011;

SELECT *
FROM bootcamp.practice.productos
WHERE producto_id = 999;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 - Pregunta: Crea un reporte completo que muestre: nombre del cliente, ciudad, orden_id, fecha, nombre del producto, categoría, cantidad, precio unitario, total.

-- COMMAND ----------

SELECT 
c.nombre,
c.ciudad,
o.orden_id,
o.fecha,
p.nombre,
p.categoria,
o.cantidad,
p.precio,
o.cantidad*p.precio AS total
FROM bootcamp.practice.clientes c  
INNER JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id
INNER JOIN bootcamp.practice.productos p ON o.producto_id = p.producto_id
ORDER BY total DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Ejercicios de _Left Joins_

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 - Pregunta: Muestra TODOS los clientes, hayan comprado o no. Si tienen órdenes, muestra los detalles. Si no tienen órdenes, muestra NULL.
-- MAGIC

-- COMMAND ----------

SELECT
c.nombre,
o.orden_id,
o.fecha
FROM bootcamp.practice.clientes c
LEFT JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 - Pregunta: Encuentra los clientes que NUNCA hicieron una compra.
-- MAGIC

-- COMMAND ----------

SELECT 
c.nombre,
o.cantidad
FROM bootcamp.practice.clientes c
LEFT JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id
WHERE o.cantidad IS NULL

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 - Pregunta: Muestra TODOS los productos, hayan sido vendidos o no
-- MAGIC

-- COMMAND ----------

SELECT
p.nombre,
p.categoria,
sum(o.cantidad) as total
FROM bootcamp.practice.productos p
LEFT JOIN bootcamp.practice.ordenes o ON p.producto_id = o.producto_id
GROUP BY p.nombre, p.categoria
ORDER BY total DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 - Pregunta: ¿Qué productos nunca se vendieron?
-- MAGIC

-- COMMAND ----------

SELECT
*
FROM bootcamp.practice.productos p
LEFT JOIN bootcamp.practice.ordenes o ON p.producto_id = o.producto_id
WHERE o.producto_id IS NULL
    

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Ejercicios de _Right Joins_

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 - Pregunta: Muestra TODAS las órdenes, tengan cliente válido o no. Si el cliente existe, muestra sus datos. Si no, muestra NULL.
-- MAGIC

-- COMMAND ----------

SELECT
c.cliente_id,
c.nombre,
c.email,
c.ciudad,
o.orden_id,
o.cliente_id,
o.producto_id,
o.cantidad,
o.fecha,
IF(c.cliente_id IS NULL, 'No Válido', 'Válido') AS valido
FROM bootcamp.practice.clientes c
RIGHT JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id
    

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 - Pregunta: Encuentra las órdenes que tienen un cliente_id que no existe en la tabla de clientes.
-- MAGIC

-- COMMAND ----------

SELECT 
    c.cliente_id,
    o.orden_id,
    o.cliente_id as cliente_id_inexistente,
    o.producto_id,
    o.cantidad,
    o.fecha
FROM bootcamp.practice.clientes c
RIGHT JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id
WHERE c.cliente_id IS NULL;  

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 - Pregunta: Reescribe el ejercicio 4.1 usando LEFT JOIN en vez de RIGHT JOIN (invirtiendo el orden de las tablas).
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT 
    o.orden_id,
    o.cliente_id as cliente_id_inexistente,
    o.producto_id,
    o.cantidad,
    o.fecha
FROM bootcamp.practice.clientes c
RIGHT JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id
WHERE c.cliente_id IS NULL;  -- El cliente NO existe

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Ejercicios de _Full Outer Joins_

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 - Pregunta: Muestra TODOS los clientes Y TODAS las órdenes, haya coincidencia o no.
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT 
c.cliente_id, 
c.nombre,
o.orden_id,
o.producto_id,
o.cantidad,
o.fecha
FROM bootcamp.practice.clientes c
FULL OUTER JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 - Pregunta: Encuentra: (1) Clientes sin órdenes y (2) Órdenes sin cliente válido.
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT 
    COALESCE(c.cliente_id, o.cliente_id) as cliente_id,
    c.nombre as cliente,
    o.orden_id,
    CASE 
        WHEN c.cliente_id IS NOT NULL AND o.orden_id IS NOT NULL THEN '✅ Match correcto'
        WHEN c.cliente_id IS NOT NULL AND o.orden_id IS NULL THEN '⚠️ Cliente sin órdenes'
        WHEN c.cliente_id IS NULL AND o.orden_id IS NOT NULL THEN '❌ Orden huérfana'
    END as estado
FROM bootcamp.practice.clientes c
FULL OUTER JOIN bootcamp.practice.ordenes o ON c.cliente_id = o.cliente_id
ORDER BY 
    CASE 
        WHEN c.cliente_id IS NULL THEN 3  -- Huérfanas al final
        WHEN o.orden_id IS NULL THEN 2    -- Sin órdenes después
        ELSE 1                             -- Matches primero
    END,
    c.cliente_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Ejercicios de _Self Join_

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 - Pregunta: Muestra cada empleado con el nombre de su jefe. Incluye: empleado_id, nombre del empleado, cargo, jefe_id, nombre del jefe.
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT
e1.empleado_id as empleado,
e1.nombre as nombre_empleado,
e1.cargo as cargo_empleado,
e2.empleado_id as jefe,
e2.nombre as nombre_jefe,
e2.cargo as cargo_jefe
FROM bootcamp.practice.empleados e1
LEFT JOIN bootcamp.practice.empleados e2 ON e1.jefe_id = e2.empleado_id
ORDER BY e1.empleado_id

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 -  Pregunta: ¿Qué empleado no tiene jefe? (el CEO)
-- MAGIC

-- COMMAND ----------

SELECT
e1.empleado_id as empleado,
e1.nombre as nombre_empleado,
e1.cargo as cargo_empleado,
e2.empleado_id as jefe,
e2.nombre as nombre_jefe,
e2.cargo as cargo_jefe
FROM bootcamp.practice.empleados e1
LEFT JOIN bootcamp.practice.empleados e2 ON e1.jefe_id = e2.empleado_id
WHERE e1.jefe_id IS NULL
ORDER BY e1.empleado_id

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 -  Muestra quién reporta directamente a cada jefe.
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT
e1.empleado_id as jefe_id,
e1.nombre as nombre_jefe,
e1.cargo as cargo_jefe,
e2.empleado_id as empleado_id,
e2.nombre as nombre_empleado,
e2.cargo as cargo_empleado
FROM bootcamp.practice.empleados e1
LEFT JOIN bootcamp.practice.empleados e2 ON e1.empleado_id = e2.jefe_id
WHERE e2.empleado_id IS NOT NULL
ORDER BY e1.empleado_id

-- COMMAND ----------

-- ============================================================
-- Extra - SELF JOIN: Contar cuántos reportes directos tiene cada jefe
-- ============================================================

SELECT 
    j.empleado_id,
    j.nombre as jefe,
    j.cargo,
    COUNT(e.empleado_id) as cantidad_reportes
FROM bootcamp.practice.empleados j
LEFT JOIN bootcamp.practice.empleados e ON j.empleado_id = e.jefe_id  -- e reporta a j
GROUP BY j.empleado_id, j.nombre, j.cargo
ORDER BY cantidad_reportes DESC;

-- COMMAND ----------

-- ============================================================
-- Extra - SELF JOIN: Encontrar compañeros de equipo (mismo jefe)
-- ============================================================

SELECT 
    e1.nombre as empleado,
    e2.nombre as companero,
    j.nombre as jefe_en_comun
FROM bootcamp.practice.empleados e1
INNER JOIN bootcamp.practice.empleados e2 ON e1.jefe_id = e2.jefe_id   -- Mismo jefe
    AND e1.empleado_id < e2.empleado_id              -- Evitar duplicados y auto-match
LEFT JOIN bootcamp.practice.empleados j ON e1.jefe_id = j.empleado_id
ORDER BY jefe_en_comun, empleado;

-- COMMAND ----------

-- ============================================================
-- Extra - SELF JOIN: Organigrama completo (path jerárquico)
-- ============================================================
-- Mostrar la cadena completa de mando para cada empleado

SELECT 
    e.nombre as empleado,
    e.cargo,
    CONCAT_WS(' → ', 
        j3.nombre,  -- Nivel 3 arriba
        j2.nombre,  -- Nivel 2 arriba
        j1.nombre,  -- Jefe directo
        e.nombre    -- El empleado
    ) as cadena_de_mando
FROM bootcamp.practice.empleados e
LEFT JOIN bootcamp.practice.empleados j1 ON e.jefe_id = j1.empleado_id
LEFT JOIN bootcamp.practice.empleados j2 ON j1.jefe_id = j2.empleado_id
LEFT JOIN bootcamp.practice.empleados j3 ON j2.jefe_id = j3.empleado_id
ORDER BY e.empleado_id;
