"""
pipeline_batch.py — Parte I: pipeline batch de viajes MiBici con PySpark.

Modos
-----
  transformar : construye todas las transformaciones (lazy), imprime el plan
                y muestra resultados en pantalla. NO escribe nada.
                → evidencia para la sección 2 (Transformations & Actions).
  persistir   : ejecuta todo y escribe Parquet particionado en S3.
                → sección 3 (Data Persistence).
  validar     : lee de vuelta el Parquet y muestra una muestra.
                → sección 4 (Results, opcional).

Ejemplos (en EMR, ver README):
  spark-submit pipeline_batch.py --modo persistir \
      --entrada s3://BUCKET/raw --salida s3://BUCKET/processed

  # prueba rápida con un solo archivo de viajes:
  spark-submit pipeline_batch.py --modo transformar \
      --entrada s3://BUCKET/raw --viajes viajes/viajes_0001.json

  # en tu compu, con los datos de --muestra:
  spark-submit pipeline_batch.py --modo transformar --entrada ../generador/datos --salida resultados
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType, TimestampType)

# =============================================================================
# Esquemas explícitos (más rápido y seguro que dejar que Spark los adivine)
# =============================================================================
ESQUEMA_VIAJES = StructType([
    StructField("viaje_id", StringType()),
    StructField("usuario_id", LongType()),
    StructField("estacion_origen_id", IntegerType()),
    StructField("estacion_destino_id", IntegerType()),
    StructField("inicio_viaje", TimestampType()),
    StructField("fin_viaje", TimestampType()),
    StructField("tipo_bici", StringType()),
    StructField("costo", DoubleType()),
    # Aquí Spark guarda el texto de los renglones con JSON roto
    StructField("_corrupt_record", StringType()),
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


# =============================================================================
# Lectura
# =============================================================================
def leer_json(spark, ruta, esquema):
    return (spark.read
            .schema(esquema)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
            .json(ruta))


# =============================================================================
# TRANSFORMACIONES (todas lazy: no se ejecuta nada hasta una acción)
# =============================================================================
def limpiar_viajes(viajes: DataFrame) -> DataFrame:
    """1) LIMPIEZA: JSON roto, nulos, texto mal escrito, fechas invertidas,
    duplicados."""
    return (viajes
            # JSON malformado → se descarta
            .filter(F.col("_corrupt_record").isNull())
            .drop("_corrupt_record")
            # nulos en campos obligatorios → se descartan
            .dropna(subset=["viaje_id", "usuario_id", "estacion_origen_id",
                            "estacion_destino_id", "inicio_viaje", "fin_viaje"])
            # costo nulo → 0 (se documenta como decisión de imputación)
            .fillna({"costo": 0.0})
            # " Electrica", "MECANICA " → "electrica", "mecanica"
            .withColumn("tipo_bici", F.lower(F.trim(F.col("tipo_bici"))))
            .filter(F.col("tipo_bici").isin("mecanica", "electrica"))
            # fin antes que inicio → registro inválido
            .filter(F.col("fin_viaje") > F.col("inicio_viaje"))
            # duplicados exactos del mismo viaje
            .dropDuplicates(["viaje_id"]))


def distancia_km(lat1, lon1, lat2, lon2):
    """Fórmula de Haversine con funciones nativas de Spark (sin UDF)."""
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return F.round(6371.0 * 2 * F.asin(F.sqrt(a)), 3)


def derivar_columnas(viajes: DataFrame) -> DataFrame:
    """2) DERIVACIÓN DE COLUMNAS a partir de las fechas."""
    hora = F.hour("inicio_viaje")
    return (viajes
            .withColumn("duracion_min", F.round(
                (F.unix_timestamp("fin_viaje") - F.unix_timestamp("inicio_viaje")) / 60, 2))
            .withColumn("fecha", F.to_date("inicio_viaje"))
            .withColumn("anio", F.year("inicio_viaje"))
            .withColumn("mes", F.month("inicio_viaje"))
            .withColumn("hora", hora)
            .withColumn("dia_semana", F.date_format("inicio_viaje", "E"))
            .withColumn("es_fin_de_semana", F.dayofweek("inicio_viaje").isin(1, 7))
            .withColumn("franja_horaria",
                        F.when(hora < 6, "madrugada")
                         .when(hora < 12, "manana")
                         .when(hora < 18, "tarde")
                         .otherwise("noche"))
            .withColumn("viaje_circular",
                        F.col("estacion_origen_id") == F.col("estacion_destino_id")))


def filtrar_viajes(viajes: DataFrame) -> DataFrame:
    """3) FILTRADO: se quitan viajes de menos de 1 minuto (bici que se sacó y
    se regresó) y de más de 3 horas (probablemente bici no devuelta)."""
    return viajes.filter(F.col("duracion_min").between(1, 180))


def unir_catalogos(viajes: DataFrame, estaciones: DataFrame, usuarios: DataFrame) -> DataFrame:
    """4) JOINS: viajes + estación de origen + estación de destino + usuario.
    Los catálogos son chicos, así que se usa broadcast (no hay shuffle)."""
    def estacion_como(prefijo):
        return estaciones.select(
            F.col("estacion_id").alias(f"estacion_{prefijo}_id"),
            F.col("municipio").alias(f"municipio_{prefijo}"),
            F.col("colonia").alias(f"colonia_{prefijo}"),
            F.col("latitud").alias(f"lat_{prefijo}"),
            F.col("longitud").alias(f"lon_{prefijo}"),
        )

    usuarios_sel = usuarios.select("usuario_id", "genero", "anio_nacimiento", "tipo_membresia")

    unidos = (viajes
              .join(F.broadcast(estacion_como("origen")), "estacion_origen_id", "inner")
              .join(F.broadcast(estacion_como("destino")), "estacion_destino_id", "inner")
              .join(F.broadcast(usuarios_sel), "usuario_id", "left"))

    # Columnas derivadas que necesitan datos de los catálogos
    return (unidos
            .withColumn("distancia_km", distancia_km(F.col("lat_origen"), F.col("lon_origen"),
                                                     F.col("lat_destino"), F.col("lon_destino")))
            .withColumn("velocidad_kmh",
                        F.round(F.col("distancia_km") / (F.col("duracion_min") / 60), 2))
            .withColumn("edad_usuario", F.col("anio") - F.col("anio_nacimiento"))
            .withColumn("cruza_municipio",
                        F.col("municipio_origen") != F.col("municipio_destino")))


def construir_viajes_enriquecidos(spark, entrada, ruta_viajes):
    viajes = leer_json(spark, f"{entrada}/{ruta_viajes}", ESQUEMA_VIAJES)
    estaciones = leer_json(spark, f"{entrada}/estaciones/", ESQUEMA_ESTACIONES)
    usuarios = leer_json(spark, f"{entrada}/usuarios/", ESQUEMA_USUARIOS)

    viajes = limpiar_viajes(viajes)
    viajes = derivar_columnas(viajes)
    viajes = filtrar_viajes(viajes)
    return unir_catalogos(viajes, estaciones, usuarios)


# --- 5) AGREGACIONES Y ORDENAMIENTO ------------------------------------------
def agregaciones(enriquecidos: DataFrame) -> dict:
    """Tablas resumen. Todas siguen siendo lazy."""
    resumen_estacion_mensual = (
        enriquecidos
        .groupBy("anio", "mes", "estacion_origen_id", "municipio_origen", "colonia_origen")
        .agg(F.count("*").alias("viajes"),
             F.round(F.avg("duracion_min"), 2).alias("duracion_promedio_min"),
             F.round(F.avg("distancia_km"), 3).alias("distancia_promedio_km"),
             F.round(F.sum("costo"), 2).alias("ingresos_mxn")))

    demanda_municipio_franja = (
        enriquecidos
        .groupBy("municipio_origen", "franja_horaria", "es_fin_de_semana")
        .agg(F.count("*").alias("viajes"),
             F.round(F.avg("duracion_min"), 2).alias("duracion_promedio_min"),
             F.round(F.avg((F.col("tipo_bici") == "electrica").cast("double")) * 100, 2)
              .alias("pct_electricas"))
        .orderBy("municipio_origen", "franja_horaria"))

    top_rutas = (
        enriquecidos
        .filter(~F.col("viaje_circular"))
        .groupBy("estacion_origen_id", "estacion_destino_id",
                 "municipio_origen", "municipio_destino")
        .agg(F.count("*").alias("viajes"),
             F.round(F.avg("duracion_min"), 2).alias("duracion_promedio_min"),
             F.round(F.avg("distancia_km"), 3).alias("distancia_km"))
        .orderBy(F.desc("viajes"))
        .limit(50))

    perfil_membresia = (
        enriquecidos
        .groupBy("tipo_membresia", "tipo_bici")
        .agg(F.count("*").alias("viajes"),
             F.round(F.avg("duracion_min"), 2).alias("duracion_promedio_min"),
             F.round(F.avg("edad_usuario"), 1).alias("edad_promedio"),
             F.round(F.sum("costo"), 2).alias("ingresos_mxn"),
             F.round(F.avg((F.col("costo") > 0).cast("double")) * 100, 2)
              .alias("pct_viajes_con_cargo"))
        .orderBy(F.desc("viajes")))

    return {
        "resumen_estacion_mensual": resumen_estacion_mensual,
        "demanda_municipio_franja": demanda_municipio_franja,
        "top_rutas": top_rutas,
        "perfil_membresia": perfil_membresia,
    }


# =============================================================================
# Modos
# =============================================================================
def modo_transformar(spark, args):
    enriquecidos = construir_viajes_enriquecidos(spark, args.entrada, args.viajes)
    print("\n===== Esquema de viajes_enriquecidos =====")
    enriquecidos.printSchema()
    print("\n===== Plan físico (explain) =====")
    enriquecidos.explain(mode="formatted")

    # Acciones de solo lectura (no escriben nada) para ver resultados
    enriquecidos.select("viaje_id", "inicio_viaje", "duracion_min", "municipio_origen",
                        "municipio_destino", "distancia_km", "tipo_membresia",
                        "franja_horaria").show(10, truncate=False)
    for nombre, df in agregaciones(enriquecidos).items():
        print(f"\n===== {nombre} =====")
        df.show(20, truncate=False)


def modo_persistir(spark, args):
    salida = args.salida
    enriquecidos = construir_viajes_enriquecidos(spark, args.entrada, args.viajes)

    # Tabla principal particionada por año y mes. repartition() junta cada
    # (anio, mes) en una sola tarea → pocos archivos grandes, no miles chicos.
    ruta_viajes = f"{salida}/viajes_enriquecidos"
    (enriquecidos
     .repartition("anio", "mes")
     .write.mode("overwrite")
     .partitionBy("anio", "mes")
     .parquet(ruta_viajes))
    print(f"[ok] {ruta_viajes}")

    # Las agregaciones se calculan leyendo el Parquet recién escrito: es
    # mucho más rápido que volver a leer y limpiar 30 GB de JSON.
    enriquecidos_pq = spark.read.parquet(ruta_viajes)
    tablas = agregaciones(enriquecidos_pq)
    particiones = {
        "resumen_estacion_mensual": ["anio"],
        "demanda_municipio_franja": ["municipio_origen"],
        "top_rutas": [],
        "perfil_membresia": ["tipo_membresia"],
    }
    for nombre, df in tablas.items():
        escritor = df.coalesce(4).write.mode("overwrite")
        if particiones[nombre]:
            escritor = escritor.partitionBy(*particiones[nombre])
        escritor.parquet(f"{salida}/agregados/{nombre}")
        print(f"[ok] {salida}/agregados/{nombre}")


def modo_validar(spark, args):
    salida = args.salida
    viajes = spark.read.parquet(f"{salida}/viajes_enriquecidos")
    print("\n===== Viajes por partición (anio, mes) =====")
    viajes.groupBy("anio", "mes").count().orderBy("anio", "mes").show(30)
    print("\n===== Muestra de viajes_enriquecidos =====")
    viajes.show(10, truncate=False)
    for nombre in ["resumen_estacion_mensual", "demanda_municipio_franja",
                   "top_rutas", "perfil_membresia"]:
        print(f"\n===== agregados/{nombre} =====")
        spark.read.parquet(f"{salida}/agregados/{nombre}").show(10, truncate=False)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--modo", choices=["transformar", "persistir", "validar"], required=True)
    p.add_argument("--entrada", help="base de datos crudos, ej. s3://BUCKET/raw")
    p.add_argument("--salida", help="base de resultados, ej. s3://BUCKET/processed")
    p.add_argument("--viajes", default="viajes/",
                   help="ruta de viajes relativa a --entrada (ej. viajes/viajes_0001.json)")
    args = p.parse_args()

    spark = (SparkSession.builder
             .appName(f"mibici-batch-{args.modo}")
             # Las fechas no traen zona horaria: se leen tal cual vienen
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())

    {"transformar": modo_transformar,
     "persistir": modo_persistir,
     "validar": modo_validar}[args.modo](spark, args)

    spark.stop()


if __name__ == "__main__":
    main()
