# Evaluacion Kafka - Forma B

Estudiante: Joseph Renzo Valer Tapara

Usuario GitHub: JosephValer

Sistema: Bicing, Barcelona.

API: https://api.citybik.es/gbfs/2/bicing/station_status.json

Topico: bicing_abastecimiento_JosephValer

Particiones: 3. Replicacion: 1.

## Implementacion

- Python consulta Citybikes tres veces, cada 60 segundos.
- Cada estacion se publica como JSON con station_id como clave.
- Spark Structured Streaming consume y persiste los eventos
  con esquema explicito y checkpoint independiente.
- Spark Batch selecciona la ultima observacion por estacion
  segun last_reported descendente.
- En caso de empate, conserva el ciclo mas reciente y utiliza
  particion y offset como desempate determinista.
- El porcentaje se calcula mediante Spark.
- Si el total es cero, el porcentaje es null.

## Entorno comprobado

Spark 2.4.0, Scala 2.11 y cliente Java Kafka 2.8.2.
Python con requests y kafka-python.
Conector spark-sql-kafka-0-10_2.11 version 2.4.0.

## Ejecucion

Crear primero el topico indicado con tres particiones y
replicacion 1 mediante kafka-topics.

Ejecutar procesamiento_spark.py mediante spark-submit con
el conector Kafka y sus dependencias. Utilizar los argumentos
--broker, --topic, --run-id y --ruta.

Cuando Spark cree el archivo READY, ejecutar
productor_citybikes.py con el mismo topic y run-id,
--broker, --cycles 3, --interval 60 y --summary DONE.json.
En Docker, --docker-kafka kafka permite resolver los nombres
internos anunciados por el broker cuando sea necesario.

Copiar DONE.json a la ruta de trabajo del contenedor Spark
para indicar que termino la publicacion. Spark procesa los
mensajes pendientes y calcula el corte analitico.

El archivo resultados/indicadores.json corresponde al JSON
original producido mediante Spark.

## Dashboard

URL publica del dashboard: https://datastudio.google.com/reporting/e2795516-4940-43ea-8dc9-eb7cf9079588
