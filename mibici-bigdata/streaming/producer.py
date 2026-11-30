"""
producer.py — Parte II: manda viajes de MiBici a Kafka en tiempo real.

Usa EXACTAMENTE el mismo generador que la Parte I (generador/mibici.py), así
que cada mensaje tiene el mismo esquema que los renglones del dataset de
30 GB, incluida la misma proporción de datos "sucios". La única diferencia es
que aquí cada viaje termina "ahora" (un viaje se reporta cuando se devuelve
la bici) en lugar de tener una fecha de 2024-2025.

Uso:
    pip install -r requirements.txt
    python producer.py                    # 20 viajes por segundo, sin fin
    python producer.py --tasa 50 --total 5000
"""

import argparse
import os
import sys
import time
from datetime import datetime

from confluent_kafka import Producer

# Importa el generador de la Parte I
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data_generador"))
import mibici


def main():
    p = argparse.ArgumentParser(description="Producer de viajes MiBici → Kafka")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--topic", default="viajes")
    p.add_argument("--tasa", type=float, default=20, help="viajes por segundo")
    p.add_argument("--total", type=int, default=0, help="0 = sin fin (Ctrl+C para parar)")
    args = p.parse_args()

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "client.id": "mibici-producer",
        "acks": "all",              # Kafka confirma cada mensaje
        "linger.ms": 50,            # junta mensajes en lotes pequeños
    })

    errores = {"n": 0}

    def al_entregar(err, msg):
        if err is not None:
            errores["n"] += 1
            print(f"[error] {err}", file=sys.stderr)

    print("Cargando catálogos...")
    generador = mibici.GeneradorViajes(
        mibici.generar_estaciones(),
        mibici.membresias_usuarios(),
        semilla=int(time.time()),      # semilla nueva en cada corrida
    )
    print(f"Enviando a {args.bootstrap} / topic '{args.topic}' a {args.tasa} viajes/s "
          f"(Ctrl+C para parar)\n")

    enviados, t0 = 0, time.time()
    pausa = 1.0 / args.tasa
    try:
        while args.total == 0 or enviados < args.total:
            # lineas() puede regresar 2 renglones (duplicado intencional)
            for linea in generador.lineas(1, fin=datetime.now()):
                producer.produce(args.topic, value=linea.encode("utf-8"),
                                 on_delivery=al_entregar)
                enviados += 1
            producer.poll(0)

            if enviados % 100 == 0:
                print(f"[{datetime.now():%H:%M:%S}] enviados: {enviados:,}  "
                      f"({enviados / (time.time() - t0):.1f}/s)  último: {linea[:90]}...")
            time.sleep(pausa)
    except KeyboardInterrupt:
        print("\nDeteniendo...")
    finally:
        producer.flush(10)
        print(f"Total enviados: {enviados:,}  errores: {errores['n']}")


if __name__ == "__main__":
    main()