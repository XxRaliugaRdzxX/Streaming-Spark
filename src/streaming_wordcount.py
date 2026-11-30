"""WordCount en Spark Structured Streaming leyendo de un socket (Caso 1 y ejercicios).

Es la versión para ejecutar en vivo con netcat. En una terminal se abre el socket:

    nc -lk 9999            # netcat-openbsd (Ubuntu); con netcat-traditional: nc -lk -p 9999

y en otra se lanza la aplicación:

    python src/streaming_wordcount.py                          # Caso 1: modo complete
    python src/streaming_wordcount.py --modo update            # Ejercicio: modos de salida
    python src/streaming_wordcount.py --modo append            # falla: AnalysisException
    python src/streaming_wordcount.py --trigger "1 minute"     # Ejercicio: triggers

Lo que se escribe en la terminal de nc se cuenta y se imprime en la consola de Spark.
Se detiene con Ctrl+C.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split


def main():
    parser = argparse.ArgumentParser(description="WordCount en streaming sobre un socket")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument("--modo", choices=["complete", "update", "append"], default="complete")
    parser.add_argument("--trigger", default=None, help='intervalo, por ejemplo "1 minute"')
    args = parser.parse_args()

    # local[2]: un hilo recibe del socket y el otro procesa
    spark = (
        SparkSession.builder.appName("Streaming IABD WordCount")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Fuente: readStream devuelve un DataStreamReader
    lineasDF = (
        spark.readStream.format("socket")
        .option("host", args.host)
        .option("port", args.port)
        .load()
    )

    # Lógica: líneas -> palabras -> conteo (transformación con estado)
    palabrasDF = lineasDF.select(explode(split(lineasDF.value, " ")).alias("palabra"))
    cantidadDF = palabrasDF.groupBy("palabra").count()

    # Sink: writeStream devuelve un DataStreamWriter; start() devuelve un StreamingQuery
    writer = cantidadDF.writeStream.format("console").outputMode(args.modo)
    if args.trigger:
        writer = writer.trigger(processingTime=args.trigger)

    wordCountQuery = writer.start()
    print(f"Escuchando {args.host}:{args.port} | modo={args.modo} | trigger={args.trigger or 'por defecto'}")

    # Cierre: la aplicación queda a la escucha hasta Ctrl+C
    try:
        wordCountQuery.awaitTermination()
    except KeyboardInterrupt:
        wordCountQuery.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
