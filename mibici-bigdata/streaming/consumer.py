"""
consumer.py — Parte II: PySpark Structured Streaming  Kafka → Neo4j.

Corre dentro del contenedor "consumer" (ver docker-compose.yml).

Pipeline
--------
  Kafka topic "viajes" (JSON)
    → parseo con esquema explícito (from_json)
    → limpieza (mismas reglas que la Parte I)
    → watermark + eliminación de duplicados (dropDuplicatesWithinWatermark)
    → columnas derivadas (duración, franja horaria, ...)
    → join stream-static con estaciones y usuarios
    → distancia y velocidad
  Dos consultas de streaming, ambas escriben a Neo4j con foreachBatch:
    1. "viajes":  cada viaje como grafo  (Usuario)-[:REALIZO]->(Viaje)-[:INICIA_EN|TERMINA_EN]->(Estacion)
    2. "flujos":  agregación por ventanas de 1 minuto  (Estacion)-[:FLUJO {ventana...}]->(Estacion)

Credenciales: se leen de variables de entorno (archivo .env), nunca van en el código.
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType, TimestampType)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC = os.environ.get("KAFKA_TOPIC", "viajes")
NEO4J_URL = os.environ.get("NEO4J_URL", "bolt://localhost:7687")
NEO4J_USER = os.environ.get("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.environ["NEO4J_PASSWORD"]          # obligatoria
DATOS = os.environ.get("DATOS", "/datos")              # catálogos (estaciones, usuarios)
CHECKPOINTS = os.environ.get("CHECKPOINTS", "/checkpoints")

# Mismo esquema que la Parte I
ESQUEMA_VIAJE = StructType([
    StructField("viaje_id", StringType()),
    StructField("usuario_id", LongType()),
    StructField("estacion_origen_id", IntegerType()),
    StructField("estacion_destino_id", IntegerType()),
    StructField("inicio_viaje", TimestampType()),
    StructField("fin_viaje", TimestampType()),
    StructField("tipo_bici", StringType()),
    StructField("costo", DoubleType()),
])

ESQUEMA_ESTACIONES = StructType([
    StructField("estacion_id", IntegerType()),
    StructField("nombre", StringType()),
    StructField("colonia", StringType()),
    StructField("municipio", StringType()),
    StructField("latitud", DoubleType()),
    StructField("longitud", DoubleType()),
    StructField("capacidad", IntegerType()),
])

ESQUEMA_USUARIOS = StructType([
    StructField("usuario_id", LongType()),
    StructField("genero", StringType()),
    StructField("anio_nacimiento", IntegerType()),
    StructField("tipo_membresia", StringType()),
    StructField("fecha_registro", StringType()),
])

# Cypher que se ejecuta por cada renglón del micro-batch ("event" = renglón)
CYPHER_VIAJE = """
MERGE (u:Usuario {usuario_id: event.usuario_id})
  ON CREATE SET u.genero = event.genero,
                u.anio_nacimiento = event.anio_nacimiento,
                u.tipo_membresia = event.tipo_membresia
MERGE (o:Estacion {estacion_id: event.estacion_origen_id})
  ON CREATE SET o.nombre = event.nombre_origen, 
                o.municipio = event.municipio_origen,
                o.colonia = event.colonia_origen,
                o.latitud = event.lat_origen, o.longitud = event.lon_origen
MERGE (d:Estacion {estacion_id: event.estacion_destino_id})
  ON CREATE SET d.nombre = event.nombre_destino, 
                d.municipio = event.municipio_destino,
                d.colonia = event.colonia_destino,
                d.latitud = event.lat_destino, d.longitud = event.lon_destino
MERGE (v:Viaje {viaje_id: event.viaje_id})
  SET v.inicio = event.inicio_viaje, 
      v.fin = event.fin_viaje,
      v.duracion_min = event.duracion_min, v.distancia_km = event.distancia_km,
      v.velocidad_kmh = event.velocidad_kmh, v.costo = event.costo,
      v.tipo_bici = event.tipo_bici, v.franja_horaria = event.franja_horaria,
      v.procesado_en = datetime()
MERGE (u)-[:REALIZO]->(v)
MERGE (v)-[:INICIA_EN]->(o)
MERGE (v)-[:TERMINA_EN]->(d)
"""

CYPHER_FLUJO = """
MERGE (o:Estacion {estacion_id: event.estacion_origen_id})
MERGE (d:Estacion {estacion_id: event.estacion_destino_id})
MERGE (o)-[f:FLUJO {ventana_inicio: event.ventana_inicio}]->(d)
  SET f.ventana_fin = event.ventana_fin,
      f.viajes = event.viajes,
      f.duracion_promedio_min = event.duracion_promedio_min,
      f.ingresos_mxn = event.ingresos_mxn,
      f.actualizado_en = datetime()
"""


def escribir_neo4j(df: DataFrame, cypher: str):
    """Escribe un DataFrame en Neo4j con el conector oficial."""
    (df.coalesce(1)                       # 1 escritor → sin bloqueos entre MERGE
       .write
       .format("org.neo4j.spark.DataSource")
       .mode("Append")
       .option("url", NEO4J_URL)
       .option("authentication.type", "basic")
       .option("authentication.basic.username", NEO4J_USER)
       .option("authentication.basic.password", NEO4J_PASSWORD)
       .option("query", cypher)
       .save())


def distancia_km(lat1, lon1, lat2, lon2):
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return F.round(6371.0 * 2 * F.asin(F.sqrt(a)), 3)


def main():
    spark = (SparkSession.builder
             .appName("mibici-streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")   # micro-batches chicos
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # --- Catálogos estáticos (para el join stream-static) -------------------
    estaciones = spark.read.schema(ESQUEMA_ESTACIONES).json(f"{DATOS}/estaciones/")
    usuarios = (spark.read.schema(ESQUEMA_USUARIOS).json(f"{DATOS}/usuarios/")
                .select("usuario_id", "genero", "anio_nacimiento", "tipo_membresia")
                .cache())

    def estacion_como(prefijo):
        return estaciones.select(
            F.col("estacion_id").alias(f"estacion_{prefijo}_id"),
            F.col("nombre").alias(f"nombre_{prefijo}"),
            F.col("municipio").alias(f"municipio_{prefijo}"),
            F.col("colonia").alias(f"colonia_{prefijo}"),
            F.col("latitud").alias(f"lat_{prefijo}"),
            F.col("longitud").alias(f"lon_{prefijo}"),
        )

    # --- 1. Fuente: Kafka ---------------------------------------------------
    crudo = (spark.readStream
             .format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("subscribe", TOPIC)
             .option("startingOffsets", "earliest")
             .option("maxOffsetsPerTrigger", 5000)
             .option("failOnDataLoss", "false")
             .load())

    # --- 2. Parseo: bytes → texto → columnas ---------------------------------
    parseado = (crudo
                .select(F.col("value").cast("string").alias("json"),
                        F.col("timestamp").alias("kafka_ts"))
                .withColumn("v", F.from_json("json", ESQUEMA_VIAJE,
                                             {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss"}))
                .select("v.*", "kafka_ts"))

    # --- 3. Limpieza (mismas reglas que la Parte I) --------------------------
    limpio = (parseado
              # JSON roto → from_json deja todo en null
              .dropna(subset=["viaje_id", "usuario_id", "estacion_origen_id",
                              "estacion_destino_id", "inicio_viaje", "fin_viaje"])
              .fillna({"costo": 0.0})
              .withColumn("tipo_bici", F.lower(F.trim("tipo_bici")))
              .filter(F.col("tipo_bici").isin("mecanica", "electrica"))
              .filter(F.col("fin_viaje") > F.col("inicio_viaje"))
              # tiempo del evento = cuando se devolvió la bici; se aceptan
              # datos que lleguen hasta 2 minutos tarde
              .withWatermark("fin_viaje", "2 minutes"))

    # --- 4. Derivación, filtrado y joins (consulta 1) -----------------------
    hora = F.hour("inicio_viaje")
    viajes = (limpio
              .dropDuplicatesWithinWatermark(["viaje_id"])
              .withColumn("duracion_min", F.round(
                  (F.unix_timestamp("fin_viaje") - F.unix_timestamp("inicio_viaje")) / 60, 2))
              .filter(F.col("duracion_min").between(1, 180))
              .withColumn("franja_horaria",
                          F.when(hora < 6, "madrugada").when(hora < 12, "manana")
                           .when(hora < 18, "tarde").otherwise("noche"))
              .join(F.broadcast(estacion_como("origen")), "estacion_origen_id")
              .join(F.broadcast(estacion_como("destino")), "estacion_destino_id")
              .join(F.broadcast(usuarios), "usuario_id", "left")
              .withColumn("distancia_km", distancia_km(F.col("lat_origen"), F.col("lon_origen"),
                                                       F.col("lat_destino"), F.col("lon_destino")))
              .withColumn("velocidad_kmh",
                          F.round(F.col("distancia_km") / (F.col("duracion_min") / 60), 2)))

    def procesar_viajes(lote: DataFrame, lote_id: int):
        lote = lote.persist()
        n = lote.count()
        if n > 0:
            print(f"\n[viajes] lote {lote_id}: {n} viajes → Neo4j")
            lote.select("viaje_id", "fin_viaje", "municipio_origen", "municipio_destino",
                        "duracion_min", "distancia_km", "tipo_membresia").show(5, truncate=False)
            escribir_neo4j(lote.drop("kafka_ts"), CYPHER_VIAJE)
        lote.unpersist()

    consulta_viajes = (viajes.writeStream
                       .queryName("viajes")
                       .foreachBatch(procesar_viajes)
                       .option("checkpointLocation", f"{CHECKPOINTS}/viajes")
                       .trigger(processingTime="10 seconds")
                       .start())

    # --- 5. Agregación por ventanas (consulta 2) ----------------------------
    # approx_count_distinct(viaje_id) cuenta viajes únicos dentro de la
    # ventana, así los duplicados no inflan el conteo.
    flujos = (limpio
              .withColumn("duracion_min",
                          (F.unix_timestamp("fin_viaje") - F.unix_timestamp("inicio_viaje")) / 60)
              .groupBy(F.window("fin_viaje", "1 minute"),
                       "estacion_origen_id", "estacion_destino_id")
              .agg(F.approx_count_distinct("viaje_id").alias("viajes"),
                   F.round(F.avg("duracion_min"), 2).alias("duracion_promedio_min"),
                   F.round(F.sum("costo"), 2).alias("ingresos_mxn"))
              .select(F.col("window.start").alias("ventana_inicio"),
                      F.col("window.end").alias("ventana_fin"),
                      "estacion_origen_id", "estacion_destino_id",
                      "viajes", "duracion_promedio_min", "ingresos_mxn"))

    def procesar_flujos(lote: DataFrame, lote_id: int):
        lote = lote.persist()
        n = lote.count()
        if n > 0:
            print(f"\n[flujos] lote {lote_id}: {n} pares origen-destino actualizados → Neo4j")
            lote.orderBy(F.desc("viajes")).show(5, truncate=False)
            escribir_neo4j(lote, CYPHER_FLUJO)
        lote.unpersist()

    consulta_flujos = (flujos.writeStream
                       .queryName("flujos")
                       .outputMode("update")
                       .foreachBatch(procesar_flujos)
                       .option("checkpointLocation", f"{CHECKPOINTS}/flujos")
                       .trigger(processingTime="10 seconds")
                       .start())

    print("Streaming iniciado. Spark UI en http://localhost:4040")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
