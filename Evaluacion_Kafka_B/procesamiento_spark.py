# -*- coding: utf-8 -*-
"""Evaluacion Kafka Forma B - Streaming y analisis Bicing."""

import argparse
import json
import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType
)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--broker", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--ruta", required=True)

    args = parser.parse_args()

    ruta = args.ruta
    eventos = ruta + "/eventos"
    checkpoint = ruta + "/checkpoint"
    salida = ruta + "/indicadores"

    esquema = StructType([
        StructField("station_id", StringType()),
        StructField("num_bikes_available", LongType()),
        StructField("num_docks_available", LongType()),
        StructField("last_reported", LongType()),
        StructField("run_id", StringType()),
        StructField("ciclo", LongType())
    ])

    esquema_persistido = StructType(
        esquema.fields + [
            StructField("kafka_partition", LongType()),
            StructField("kafka_offset", LongType())
        ]
    )

    spark = (
        SparkSession.builder
        .appName("Evaluacion_B_Bicing")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    consulta = None

    try:
        version = (
            spark.sparkContext._jvm
            .org.apache.kafka.common.utils
            .AppInfoParser.getVersion()
        )

        print("Spark:", spark.version)
        print("Cliente Java Kafka:", version)

        if version != "2.8.2":
            raise RuntimeError("Cliente Java Kafka inesperado")

        print("STREAM INICIO | " + args.topic)
        print("Checkpoint:", checkpoint)

        origen = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic)
            .option("startingOffsets", "latest")
            .load()
        )

        datos = origen.select(
            F.from_json(
                F.col("value").cast("string"),
                esquema
            ).alias("registro"),
            F.col("key").cast("string").alias("clave"),
            F.col("partition").cast("long")
            .alias("kafka_partition"),
            F.col("offset").alias("kafka_offset")
        ).select(
            "registro.*",
            "clave",
            "kafka_partition",
            "kafka_offset"
        )

        validos = datos.filter(
            F.col("station_id").isNotNull()
            & (F.col("clave") == F.col("station_id"))
            & (F.col("run_id") == args.run_id)
            & (F.col("num_bikes_available") >= 0)
            & (F.col("num_docks_available") >= 0)
            & (F.col("last_reported") >= 0)
        ).drop("clave")

        consulta = (
            validos.writeStream
            .format("json")
            .outputMode("append")
            .option("path", "file://" + eventos)
            .option(
                "checkpointLocation",
                "file://" + checkpoint
            )
            .trigger(processingTime="5 seconds")
            .start()
        )

        print("Query ID:", consulta.id)
        print("Run ID:", consulta.runId)

        consulta.processAllAvailable()

        with open(ruta + "/READY", "w") as f:
            f.write("Streaming listo")

        print("STREAM LISTO PARA RECIBIR EVENTOS")

        limite = time.time() + 900
        vistos = set()

        while not os.path.isfile(ruta + "/DONE.json"):
            if os.path.isfile(ruta + "/PRODUCTOR_FALLIDO"):
                raise RuntimeError("El productor fallo")

            if time.time() > limite:
                raise RuntimeError("Tiempo de captura agotado")

            consulta.awaitTermination(2)

            if not consulta.isActive:
                raise RuntimeError("Streaming detenido")

            for p in consulta.recentProgress:
                identificador = (
                    p.get("batchId"),
                    p.get("timestamp")
                )

                if identificador in vistos:
                    continue

                vistos.add(identificador)

                if p.get("numInputRows", 0) > 0:
                    print(
                        "STREAM batch=%s filas=%s fecha=%s"
                        % (
                            p["batchId"],
                            p["numInputRows"],
                            p["timestamp"]
                        )
                    )

        consulta.processAllAvailable()

        progreso = consulta.recentProgress

        with open(ruta + "/progreso.json", "w") as f:
            json.dump(progreso, f, indent=2)

        print("STREAM MICROBATCHES CONFIRMADOS")

        for p in progreso:
            if p.get("numInputRows", 0) > 0:
                print(
                    "STREAM batch=%s filas=%s fecha=%s"
                    % (
                        p["batchId"],
                        p["numInputRows"],
                        p["timestamp"]
                    )
                )

        consulta.stop()
        consulta = None

        print("STREAM FINALIZADO. Checkpoint conservado.")

        # Actividad 4: analisis del corte persistido.
        print("BATCH INICIO | Indicadores Forma B")

        with open(ruta + "/DONE.json") as f:
            resumen = json.load(f)

        if resumen["run_id"] != args.run_id:
            raise RuntimeError("Resumen de otro intento")

        esperados = resumen["publicados"]

        if esperados > 0:
            registros = (
                spark.read
                .schema(esquema_persistido)
                .json("file://" + eventos)
            ).cache()
        else:
            registros = spark.createDataFrame(
                [], esquema_persistido
            ).cache()

        cantidad_registros = registros.count()

        print("BATCH mensajes publicados:", esperados)
        print("BATCH registros persistidos:", cantidad_registros)

        if cantidad_registros != esperados:
            raise RuntimeError(
                "La cantidad persistida no coincide con Kafka"
            )

        # Primero se ordena por last_reported.
        # Si empatan, gana el ciclo mas reciente.
        # Particion y offset hacen el desempate reproducible.
        ventana = Window.partitionBy("station_id").orderBy(
            F.col("last_reported").desc(),
            F.col("ciclo").desc(),
            F.col("kafka_partition").desc(),
            F.col("kafka_offset").desc()
        )

        ultimas = (
            registros.withColumn(
                "orden",
                F.row_number().over(ventana)
            )
            .filter(F.col("orden") == 1)
            .drop("orden")
            .cache()
        )

        cantidad_unicas = ultimas.count()

        print("BATCH estaciones unicas:", cantidad_unicas)
        print(
            "BATCH observaciones repetidas descartadas:",
            cantidad_registros - cantidad_unicas
        )

        agregados = ultimas.agg(
            F.count("station_id").alias("total_estaciones"),
            F.coalesce(
                F.sum(F.when(
                    F.col("num_bikes_available") == 0, 1
                ).otherwise(0)),
                F.lit(0)
            ).alias("estaciones_sin_bicicletas"),
            F.coalesce(
                F.sum(F.when(
                    F.col("num_bikes_available") > 0, 1
                ).otherwise(0)),
                F.lit(0)
            ).alias("estaciones_con_bicicletas")
        )

        fecha = spark.sql(
            "SELECT date_format(current_timestamp(), "
            "'yyyy-MM-dd HH:mm:ss') AS fecha"
        ).first()["fecha"] + " UTC"

        indicadores = agregados.withColumn(
            "porcentaje_estaciones_sin_bicicletas",
            F.when(
                F.col("total_estaciones") > 0,
                F.col("estaciones_sin_bicicletas")
                * F.lit(100.0)
                / F.col("total_estaciones")
            ).otherwise(F.lit(None).cast("double"))
        ).withColumn(
            "fecha_calculo", F.lit(fecha)
        ).select(
            "fecha_calculo",
            "total_estaciones",
            "estaciones_sin_bicicletas",
            "estaciones_con_bicicletas",
            "porcentaje_estaciones_sin_bicicletas"
        ).cache()

        resultado = indicadores.first().asDict()

        assert resultado["total_estaciones"] == (
            resultado["estaciones_sin_bicicletas"]
            + resultado["estaciones_con_bicicletas"]
        )

        assert resultado["total_estaciones"] == cantidad_unicas

        # Actividad 5: JSON generado por Spark.
        if cantidad_unicas > 0:
            indicadores.coalesce(1).write.mode(
                "overwrite"
            ).json("file://" + salida)
        else:
            # Mantener el campo de porcentaje como null
            # cuando no hay denominador valido.
            indicadores.coalesce(1).rdd.map(
                lambda r: json.dumps(r.asDict())
            ).saveAsTextFile("file://" + salida)

        print("INDICADORES CALCULADOS POR SPARK")

        for campo, valor in resultado.items():
            print("INDICADOR", campo, "=", valor)

        print("BATCH FINALIZADO | JSON generado:", salida)

    finally:
        if consulta is not None and consulta.isActive:
            consulta.stop()

        spark.stop()


if __name__ == "__main__":
    main()
