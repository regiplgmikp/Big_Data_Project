"""
generar_datos.py — Genera el dataset sintético de MiBici (Parte I).

Ejemplos
--------
Prueba chiquita en tu compu (~25 MB, tarda segundos):
    python generar_datos.py --muestra

Dataset completo directo a S3 (en la EC2 del Learner Lab):
    python3 generar_datos.py --bucket mibici-bigdata-123456789012

Qué produce
-----------
  <salida>/estaciones/estaciones.json      (~300 renglones)
  <salida>/usuarios/usuarios.json          (500,000 renglones)
  <salida>/viajes/viajes_0001.json ...     (36 archivos x 4 millones ≈ 33 GB)

Todos en formato JSON Lines (un objeto JSON por renglón).

Con --bucket, cada archivo se sube a s3://<bucket>/raw/<tabla>/ y se borra
del disco. Si el script se interrumpe (por ejemplo, porque se acabó la
sesión del lab), al volver a correrlo se salta los archivos que ya están en
S3: nunca pierdes más de un archivo de avance.
"""

import argparse
import os
import sys
import time
from multiprocessing import Pool

import mibici

# Variables globales de cada proceso trabajador (se llenan en _iniciar_trabajador)
_estaciones = None
_membresias = None
_args = None


def subir_a_s3(ruta_local, bucket, llave, borrar=True):
    import boto3
    s3 = boto3.client("s3")
    s3.upload_file(ruta_local, bucket, llave)
    if borrar:
        os.remove(ruta_local)


def existe_en_s3(bucket, llave):
    import boto3
    from botocore.exceptions import ClientError
    try:
        boto3.client("s3").head_object(Bucket=bucket, Key=llave)
        return True
    except ClientError:
        return False


def escribir_catalogos(args):
    """Escribe estaciones y usuarios (y los sube a S3 si hay bucket)."""
    tablas = {
        "estaciones": mibici.generar_estaciones(),
        "usuarios": mibici.generar_usuarios(),
    }
    import json
    for nombre, filas in tablas.items():
        carpeta = os.path.join(args.salida, nombre)
        os.makedirs(carpeta, exist_ok=True)
        ruta = os.path.join(carpeta, f"{nombre}.json")
        llave = f"raw/{nombre}/{nombre}.json"

        if args.bucket and existe_en_s3(args.bucket, llave):
            print(f"[saltado] {llave} ya existe en S3")
            continue

        with open(ruta, "w", encoding="utf-8") as f:
            for fila in filas:
                f.write(json.dumps(fila, ensure_ascii=False, separators=(",", ":")) + "\n")
        print(f"[ok] {ruta} ({os.path.getsize(ruta) / 1e6:.1f} MB)")

        if args.bucket:
            # Los catálogos se conservan en disco: el streaming (Parte II) los usa.
            subir_a_s3(ruta, args.bucket, llave, borrar=False)
            print(f"[s3] s3://{args.bucket}/{llave}")


def _iniciar_trabajador(estaciones, membresias, args):
    global _estaciones, _membresias, _args
    _estaciones, _membresias, _args = estaciones, membresias, args


def generar_archivo_viajes(numero):
    """Genera UN archivo de viajes. Se ejecuta en paralelo en varios procesos."""
    nombre = f"viajes_{numero:04d}.json"
    ruta = os.path.join(_args.salida, "viajes", nombre)
    llave = f"raw/viajes/{nombre}"

    if _args.bucket and existe_en_s3(_args.bucket, llave):
        return nombre, 0, "saltado"

    # Semilla distinta por archivo → archivos distintos, pero reproducibles.
    gen = mibici.GeneradorViajes(_estaciones, _membresias,
                                 semilla=mibici.SEMILLA * 1000 + numero)
    inicio = time.time()
    with open(ruta, "w", encoding="utf-8", buffering=8 * 1024 * 1024) as f:
        for linea in gen.lineas(_args.registros_por_archivo):
            f.write(linea)
            f.write("\n")
    tam = os.path.getsize(ruta)

    if _args.bucket:
        subir_a_s3(ruta, _args.bucket, llave, borrar=True)
    return nombre, tam, f"{time.time() - inicio:.0f}s"


def main():
    p = argparse.ArgumentParser(description="Generador de datos sintéticos MiBici")
    p.add_argument("--salida", default="datos", help="carpeta local de salida")
    p.add_argument("--archivos", type=int, default=36, help="número de archivos de viajes")
    p.add_argument("--registros-por-archivo", type=int, default=4_000_000)
    p.add_argument("--procesos", type=int, default=os.cpu_count() or 1)
    p.add_argument("--bucket", help="si se indica, sube todo a s3://<bucket>/raw/")
    p.add_argument("--muestra", action="store_true",
                   help="prueba chica: 2 archivos de 50,000 viajes")
    args = p.parse_args()

    if args.muestra:
        args.archivos, args.registros_por_archivo = 2, 50_000

    os.makedirs(os.path.join(args.salida, "viajes"), exist_ok=True)
    total_viajes = args.archivos * args.registros_por_archivo
    print(f"Generando {args.archivos} archivos x {args.registros_por_archivo:,} "
          f"viajes = {total_viajes:,} viajes, con {args.procesos} procesos")

    t0 = time.time()
    escribir_catalogos(args)

    estaciones = mibici.generar_estaciones()
    membresias = mibici.membresias_usuarios()

    total_bytes = 0
    with Pool(args.procesos, initializer=_iniciar_trabajador,
              initargs=(estaciones, membresias, args)) as pool:
        for nombre, tam, info in pool.imap_unordered(
                generar_archivo_viajes, range(1, args.archivos + 1)):
            total_bytes += tam
            print(f"[ok] {nombre}  {tam / 1e9:.2f} GB  ({info})", flush=True)

    print(f"\nListo en {(time.time() - t0) / 60:.1f} min. "
          f"\nGenerado en esta corrida: {total_bytes / 1e9:.2f} GB")


if __name__ == "__main__":
    sys.exit(main())
