-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 🚀 Bootcamp de Data Engineering - Fundamentos de Ingeniería de Datos
-- MAGIC
-- MAGIC 🧠 Comencé este *code chunk* definiendo el lenguaje que utilizaré. En este caso se trata de Markdown (%md).  
-- MAGIC 💻 Luego ejecutaré mi primera consulta de SQL en Databricks, utilizando el dataset `samples.nyctaxi.trips`, un clásico para el análisis de viajes en Nueva York.  
-- MAGIC
-- MAGIC ✨ El layout de los *code chunks* me resulta muy similar a Jupyter Notebooks de Python.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC # Parte 1 - Consultas Básicas de exploración

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 - Mi primera `Query`
-- MAGIC Pregunta: ¿Cuántos viajes hay en total en el dataset de NYC Taxi Trips?
-- MAGIC

-- COMMAND ----------

SELECT COUNT(*) as total_viajes
FROM samples.nyctaxi.trips;
    

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 - Explorar estructura de NYC Taxi Trips
-- MAGIC Pregunta: ¿Qué columnas tiene la tabla samples.nyctaxi.trips? ¿Qué tipos de datos tienen?

-- COMMAND ----------

DESCRIBE samples.nyctaxi.trips;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Aplico comando para describir los campos que conforman la tabla. 
-- MAGIC DESCRIBE me muestra data types de cada campo de la tabla consultada, al igual que en Python. 

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ##3 - Viajes más largos
-- MAGIC Pregunta: ¿Cuál es el viaje más largo (mayor distancia) en el dataset? ¿Y el más corto (excluyendo
-- MAGIC ceros)?

-- COMMAND ----------

SELECT
min(trip_distance) as min_distance,
max(trip_distance) as max_distance
FROM samples.nyctaxi.trips
WHERE trip_distance> 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 - Estadísticas Básicas
-- MAGIC Pregunta: ¿Cuál es el promedio de tarifa (fare_amount) y distancia (trip_distance) de los viajes?

-- COMMAND ----------

SELECT 
ROUND(AVG(fare_amount),2) AS avg_fare_amount,  
ROUND(AVG(trip_distance),2) as avg_trip_distance
FROM samples.nyctaxi.trips

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC ## 5 - Viajes recientes
-- MAGIC Pregunta: Muestra los 20 viajes más recientes con su fecha, distancia y tarifa.

-- COMMAND ----------

SELECT 
tpep_dropoff_datetime,
trip_distance,
fare_amount
FROM samples.nyctaxi.trips
ORDER BY tpep_dropoff_datetime DESC
LIMIT 20

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC # Parte 2 - Filtros y Condiciones

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ****
-- MAGIC ## 1 - Viajes largos
-- MAGIC Pregunta: Muestra todos los viajes que tienen una distancia mayor a 10 millas.

-- COMMAND ----------

SELECT * 
FROM samples.nyctaxi.trips
WHERE trip_distance > 10

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 2 - Múltiples condiciones
-- MAGIC Pregunta: Encuentra viajes que tengan distancia mayor a 5 millas y tarifa mayor a $10.
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT
  tpep_pickup_datetime,
  trip_distance,
  fare_amount
FROM samples.nyctaxi.trips
WHERE trip_distance > 5
  AND fare_amount > 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 3 - Condiciones con OR
-- MAGIC Pregunta: Muestra viajes que tengan distancia mayor a 20 millas O tarifa mayor a $100.

-- COMMAND ----------

SELECT *
FROM samples.nyctaxi.trips
WHERE trip_distance > 20
OR fare_amount > 100
    

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 4 - Rango de valores
-- MAGIC Pregunta: Encuentra viajes con tarifa entre $10 y $20.

-- COMMAND ----------

SELECT *
FROM samples.nyctaxi.trips
WHERE fare_amount BETWEEN 10 and 20

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 5 - Lista de valores
-- MAGIC Pregunta: Muestra viajes que comenzaron en los códigos postales 10009, 10013 o 10014.
-- MAGIC

-- COMMAND ----------

SELECT * 
FROM samples.nyctaxi.trips
WHERE pickup_zip IN (10009, 10013, 10014)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC # Parte 3: Agregaciones
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 1 - Conteo básico
-- MAGIC Pregunta: ¿Cuántos viajes hay en total?

-- COMMAND ----------

SELECT COUNT(*)
FROM samples.nyctaxi.trips;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 2 - Promedios
-- MAGIC Pregunta: ¿Cuál es la distancia promedio y la tarifa promedio de los viajes? (excluye valores cero)

-- COMMAND ----------

SELECT 
avg(trip_distance) AS avg_trip_distance,
avg(fare_amount) AS avg_fare_amount
FROM samples.nyctaxi.trips
WHERE trip_distance > 0
    

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 3 - Sumas
-- MAGIC Pregunta: ¿Cuál es el total de tarifas y la distancia total recorrida por todos los viajes?

-- COMMAND ----------

SELECT 
ROUND(sum(trip_distance),0) as total_distance,
ROUND(sum(fare_amount),0) as total_fare
FROM samples.nyctaxi.trips;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 4 - Mínimos y máximos
-- MAGIC Pregunta: ¿Cuál es la tarifa mínima, máxima, distancia mínima y máxima? (excluye valores cero)

-- COMMAND ----------

SELECT 
min(trip_distance) as min_trip_distance,
max(trip_distance) as max_trip_distance,
min(fare_amount) as min_fare_amount,
max(fare_amount) as max_fare_amount
FROM samples.nyctaxi.trips
WHERE fare_amount>0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC # Parte 4 y 5 - GROUP BY y HAVING

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 1 - Agrupar por zona (_pickup_zip_)
-- MAGIC Pregunta:  
-- MAGIC ¿Cuántos viajes hay por zona de inicio (pickup_zip)?  
-- MAGIC ¿Cuál es el ingreso total y promedio por zona?  
-- MAGIC Ordena por ingreso total descendente.  

-- COMMAND ----------

SELECT
pickup_zip,
count(*) as total_trips,
ROUND(sum(fare_amount),0) as total_fare, 
ROUND(avg(fare_amount),0) as avg_fare
FROM samples.nyctaxi.trips
GROUP BY pickup_zip
ORDER BY total_fare DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 2 - Viajes por día de la semana
-- MAGIC Pregunta:  
-- MAGIC ¿Cuántos viajes hay por día de la semana?   
-- MAGIC ¿Cuál es la distancia promedio por día?

-- COMMAND ----------

SELECT 
  dayofweek(tpep_dropoff_datetime) AS day_of_week,
  CASE dayofweek(tpep_dropoff_datetime)
    WHEN 1 THEN 'Sunday'
    WHEN 2 THEN 'Monday'
    WHEN 3 THEN 'Tuesday'
    WHEN 4 THEN 'Wednesday'
    WHEN 5 THEN 'Thursday'
    WHEN 6 THEN 'Friday'
    WHEN 7 THEN 'Saturday'
  END AS day_name,
  COUNT(*) AS total_trips,
  AVG(trip_distance) AS avg_trip_distance
FROM samples.nyctaxi.trips
GROUP BY day_of_week, day_name
ORDER BY day_of_week;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 3 - Viajes por hora
-- MAGIC Pregunta:  
-- MAGIC ¿Cuántos viajes hay por hora del día?   
-- MAGIC ¿Cuál es la tarifa promedio por hora?  
-- MAGIC Ordena por hora.

-- COMMAND ----------

SELECT 
hour(tpep_dropoff_datetime) AS hour_of_day,
COUNT(*) as total_trips,
ROUND(AVG(fare_amount),0) as avg_fare_amount 
FROM samples.nyctaxi.trips
GROUP BY hour(tpep_dropoff_datetime)
ORDER BY hour(tpep_dropoff_datetime) ASC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 4 - Filtrar grupos grandes
-- MAGIC Pregunta: Muestra solo las zonas que tienen más de 1,000 viajes.
-- MAGIC

-- COMMAND ----------

SELECT 
pickup_zip,
COUNT(*) as total_trips
FROM samples.nyctaxi.trips
GROUP BY pickup_zip
HAVING total_trips > 1000
ORDER BY total_trips DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 5 - Días con muchos viajes
-- MAGIC Pregunta:  
-- MAGIC ¿Qué días tuvieron más de 200 viajes?  
-- MAGIC Muestra la fecha, cantidad de viajes y tarifa promedio.

-- COMMAND ----------

SELECT 
  date (tpep_dropoff_datetime) AS date,
  COUNT(*) AS total_trips,
  round(avg(fare_amount),0) as avg_fare_amount
FROM samples.nyctaxi.trips
GROUP BY date
HAVING total_trips > 200
ORDER BY total_trips DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 6 - Horas pico
-- MAGIC Pregunta:  
-- MAGIC ¿Qué horas tienen más de 1,000 viajes?  
-- MAGIC Ordena por cantidad de viajes descendente.
-- MAGIC

-- COMMAND ----------

SELECT 
hour(tpep_dropoff_datetime) as hour_of_day,
COUNT(*) as total_trips
FROM samples.nyctaxi.trips
GROUP BY hour(tpep_dropoff_datetime) 
HAVING COUNT(*) > 1000
ORDER BY COUNT(*) DESC
LIMIT 5

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC # Parte 6 - Análisis Combinado

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 1 - Análisis completo por zona
-- MAGIC Pregunta:   
-- MAGIC Para zonas con más de 1,000 viajes, muestra: zona, cantidad de viajes, tarifa máxima promedio y mínima.  
-- MAGIC Solo incluye viajes con tarifa mayora $5 y distancia mayor a 0.

-- COMMAND ----------

SELECT
pickup_zip,
count(*) as total_trips,
max(fare_amount) as max_fare_amount,
min(fare_amount) as min_fare_amount,
ROUND(AVG(fare_amount),0) AS avg_fare_amount
FROM samples.nyctaxi.trips
WHERE fare_amount>5
AND trip_distance>0
GROUP BY pickup_zip
HAVING count(*)>1000
ORDER BY pickup_zip asc

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 - Categorizar viajes por distancia
-- MAGIC
-- MAGIC **Pregunta:**  
-- MAGIC Categoriza los viajes por distancia:
-- MAGIC
-- MAGIC - Corto: < 2 millas  
-- MAGIC - Medio: 2 - 5 millas  
-- MAGIC - Largo: 5 - 10 millas  
-- MAGIC - Muy largo: > 10 millas  
-- MAGIC
-- MAGIC Luego, agrupa por categoría y muestra:
-- MAGIC - Categoría  
-- MAGIC - Cantidad de viajes  
-- MAGIC - Tarifa promedio  
-- MAGIC - Distancia promedio  
-- MAGIC
-- MAGIC Considera únicamente categorías con más de 100 viajes.
-- MAGIC

-- COMMAND ----------

SELECT 
CASE
WHEN trip_distance < 2 THEN 'Corto'
WHEN trip_distance < 5 THEN 'Medio'
WHEN trip_distance < 10 THEN 'Largo'
ELSE 'Muy largo'
END AS trip_distance_tier,
COUNT(*) as total_trips,
ROUND(avg(fare_amount),0) as avg_fare_amount,
ROUND(avg(trip_distance)) as avg_trip_distance
FROM samples.nyctaxi.trips
GROUP BY trip_distance_tier
HAVING total_trips > 100
ORDER BY total_trips DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## 3 - Top viajes
-- MAGIC Pregunta: Muestra los 10 viajes más largos (mayor distancia) con su fecha, distancia y tarifa

-- COMMAND ----------

SELECT * 
FROM samples.nyctaxi.trips
ORDER BY trip_distance DESC
LIMIT 10
