"""
mibici.py — Lógica para generar datos sintéticos de viajes en bici compartida
(inspirados en MiBici, Guadalajara).

Este módulo se usa para dos programas:
  * generar_datos.py  (Parte I)  → genera los ~30 GB en archivos JSON Lines.
  * streaming/producer.py (Parte II) → genera los mismos viajes, uno por uno,
    y los manda a Kafka.

Así ambos producen EXACTAMENTE el mismo esquema.

Tablas:
  estaciones  (~300 filas)      → catálogo de estaciones
  usuarios    (500,000 filas)   → catálogo de usuarios
  viajes      (~144 millones)   → la tabla grande
"""

import json
import math
import random
import uuid
from datetime import date, datetime, timedelta

from faker import Faker

# ---------------------------------------------------------------------------
# Parámetros generales
# ---------------------------------------------------------------------------
SEMILLA = 2026                      # misma semilla = mismos datos siempre
N_USUARIOS = 500_000
FECHA_INICIO = datetime(2024, 1, 1)  # viajes de 2024 y 2025
FECHA_FIN = datetime(2026, 1, 1)
DIAS_RANGO = (FECHA_FIN - FECHA_INICIO).days

# Municipios con su "caja" aproximada de coordenadas, colonias y cuántas
# estaciones tiene cada uno.
MUNICIPIOS = {
    "Guadalajara": {
        "estaciones": 150,
        "lat": (20.655, 20.700),
        "lon": (-103.375, -103.320),
        "colonias": [
            "Centro", "Americana", "Lafayette", "Moderna", "Arcos Vallarta",
            "Ladrón de Guevara", "Jardines del Bosque", "Chapultepec",
            "Mezquitán Country", "Santa Tere", "Artesanos", "Barranquitas",
        ],
    },
    "Zapopan": {
        "estaciones": 100,
        "lat": (20.665, 20.720),
        "lon": (-103.420, -103.375),
        "colonias": [
            "Providencia", "Chapalita", "Ciudad del Sol", "Jardines Universidad",
            "Zapopan Centro", "Puerta de Hierro", "Seattle", "Ciudad Granja",
        ],
    },
    "Tlaquepaque": {
        "estaciones": 50,
        "lat": (20.625, 20.655),
        "lon": (-103.335, -103.295),
        "colonias": [
            "Tlaquepaque Centro", "Las Juntas", "Revolución", "El Álamo",
            "Fraccionamiento Revolución",
        ],
    },
}

TIPOS_MEMBRESIA = ["anual", "semanal", "dia"]
PESOS_MEMBRESIA = [0.60, 0.15, 0.25]

# Probabilidad de viaje por hora del día (0-23). Entre semana hay picos a las
# 8 am y 6 pm (gente que va al trabajo); el fin de semana es más parejo.
PESOS_HORA_SEMANA = [1, 1, 1, 1, 2, 6, 14, 22, 26, 16, 10, 10,
                     12, 13, 12, 12, 15, 20, 25, 20, 13, 8, 5, 2]
PESOS_HORA_FINDE = [2, 1, 1, 1, 1, 2, 4, 7, 10, 14, 16, 17,
                    17, 16, 15, 15, 15, 14, 13, 11, 8, 6, 4, 3]


# ---------------------------------------------------------------------------
# Catálogos pequeños: estaciones y usuarios
# ---------------------------------------------------------------------------
def generar_estaciones(semilla=SEMILLA):
    """Regresa una lista de diccionarios, uno por estación."""
    fake = Faker("es_MX")
    fake.seed_instance(semilla)
    rng = random.Random(semilla)

    estaciones = []
    estacion_id = 1
    for municipio, info in MUNICIPIOS.items():
        for _ in range(info["estaciones"]):
            estaciones.append({
                "estacion_id": estacion_id,
                # Faker inventa nombres de calles: "Av. X y Calle Y"
                "nombre": f"{fake.street_name()} y {fake.street_name()}",
                "colonia": rng.choice(info["colonias"]),
                "municipio": municipio,
                "latitud": round(rng.uniform(*info["lat"]), 6),
                "longitud": round(rng.uniform(*info["lon"]), 6),
                "capacidad": rng.choice([12, 15, 18, 20, 24, 30]),
            })
            estacion_id += 1
    return estaciones


def membresias_usuarios(semilla=SEMILLA, n_usuarios=N_USUARIOS):
    """Tipo de membresía de cada usuario (índice = usuario_id - 1).

    Va en una función aparte porque el generador de viajes también la
    necesita (para calcular el costo) y así no tiene que generar a todos
    los usuarios con Faker.
    """
    rng = random.Random(semilla + 1)
    return rng.choices(TIPOS_MEMBRESIA, weights=PESOS_MEMBRESIA, k=n_usuarios)


def generar_usuarios(semilla=SEMILLA, n_usuarios=N_USUARIOS):
    """Generador (yield) de usuarios, uno por uno, para no llenar la memoria."""
    fake = Faker("es_MX")
    fake.seed_instance(semilla)
    rng = random.Random(semilla + 2)
    membresias = membresias_usuarios(semilla, n_usuarios)

    for i in range(n_usuarios):
        yield {
            "usuario_id": i + 1,
            "genero": rng.choices(["M", "F", "O"], weights=[55, 42, 3])[0],
            "anio_nacimiento": int(rng.triangular(1955, 2007, 1996)),
            "tipo_membresia": membresias[i],
            # Faker genera una fecha de registro realista
            "fecha_registro": fake.date_between(
                start_date=date(2019, 1, 1), end_date=date(2025, 12, 31)
            ).isoformat(),
        }


# ---------------------------------------------------------------------------
# Viajes (la tabla grande)
# ---------------------------------------------------------------------------
class GeneradorViajes:
    """Genera viajes realistas a partir de los catálogos.

    tasa_suciedad: fracción aproximada de registros "sucios" (nulos,
    duplicados, fin antes del inicio, texto mal escrito, JSON roto) para que
    la etapa de limpieza en Spark tenga algo real que limpiar.
    """

    def __init__(self, estaciones, membresias, semilla=SEMILLA, tasa_suciedad=0.015):
        self.rng = random.Random(semilla)
        self.estaciones = estaciones
        self.membresias = membresias
        self.n_usuarios = len(membresias)
        self.tasa_suciedad = tasa_suciedad
        self._ultima_linea = None

        # Popularidad de estaciones: unas pocas son muy usadas (ley de Zipf).
        ids = [e["estacion_id"] for e in estaciones]
        orden = ids[:]
        random.Random(semilla + 3).shuffle(orden)
        peso = {eid: 1 / (rango + 1) ** 0.8 for rango, eid in enumerate(orden)}

        self.ids = ids
        self.cum_todas = self._acumulado([peso[i] for i in ids])

        # Estaciones agrupadas por municipio (la mayoría de los viajes se
        # quedan dentro del mismo municipio).
        self.municipio_de = {e["estacion_id"]: e["municipio"] for e in estaciones}
        self.por_municipio = {}
        for m in MUNICIPIOS:
            ids_m = [e["estacion_id"] for e in estaciones if e["municipio"] == m]
            self.por_municipio[m] = (ids_m, self._acumulado([peso[i] for i in ids_m]))

    @staticmethod
    def _acumulado(pesos):
        total, acum = 0.0, []
        for p in pesos:
            total += p
            acum.append(total)
        return acum

    # -- piezas del viaje -----------------------------------------------------
    def _inicio_aleatorio(self):
        """Fecha y hora de inicio dentro de 2024-2025."""
        rng = self.rng
        dia = FECHA_INICIO + timedelta(days=rng.randrange(DIAS_RANGO))
        pesos = PESOS_HORA_FINDE if dia.weekday() >= 5 else PESOS_HORA_SEMANA
        hora = rng.choices(range(24), weights=pesos)[0]
        return dia + timedelta(hours=hora, minutes=rng.randrange(60),
                               seconds=rng.randrange(60))

    def _estaciones(self):
        rng = self.rng
        origen = rng.choices(self.ids, cum_weights=self.cum_todas)[0]
        r = rng.random()
        if r < 0.08:                      # viaje circular (sale y regresa)
            destino = origen
        elif r < 0.70:                    # mismo municipio
            ids_m, cum_m = self.por_municipio[self.municipio_de[origen]]
            destino = rng.choices(ids_m, cum_weights=cum_m)[0]
        else:                             # cualquier estación
            destino = rng.choices(self.ids, cum_weights=self.cum_todas)[0]
        return origen, destino

    def _duracion_min(self):
        # Distribución log-normal: la mayoría de 8 a 25 min, pocos muy largos.
        d = self.rng.lognormvariate(math.log(14), 0.55)
        return min(max(d, 1.0), 240.0)

    @staticmethod
    def _costo(duracion_min, tipo_bici, membresia):
        """Tarifa inventada: 30 min incluidos (45 para anual) y luego
        $25 MXN por cada 15 min extra; la eléctrica cobra $10 adicionales."""
        incluidos = 45 if membresia == "anual" else 30
        extra = max(0.0, duracion_min - incluidos)
        costo = math.ceil(extra / 15) * 25.0
        if tipo_bici == "electrica":
            costo += 10.0
        return round(costo, 2)

    # -- viaje completo -------------------------------------------------------
    def nuevo_viaje(self, inicio=None, fin=None):
        """Regresa un viaje limpio como diccionario.

        - Sin argumentos: fecha aleatoria en 2024-2025 (modo batch).
        - Con fin=<datetime>: el viaje TERMINA en ese momento (modo streaming,
          porque un viaje se reporta cuando la bici se devuelve).
        """
        rng = self.rng
        duracion = self._duracion_min()
        if fin is not None:
            inicio = fin - timedelta(minutes=duracion)
        elif inicio is None:
            inicio = self._inicio_aleatorio()
        fin = inicio + timedelta(minutes=duracion)

        origen, destino = self._estaciones()
        usuario_id = rng.randint(1, self.n_usuarios)
        tipo_bici = "electrica" if rng.random() < 0.25 else "mecanica"

        return {
            "viaje_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
            "usuario_id": usuario_id,
            "estacion_origen_id": origen,
            "estacion_destino_id": destino,
            "inicio_viaje": inicio.isoformat(timespec="seconds"),
            "fin_viaje": fin.isoformat(timespec="seconds"),
            "tipo_bici": tipo_bici,
            "costo": self._costo(duracion, tipo_bici, self.membresias[usuario_id - 1]),
        }

    def ensuciar(self, viaje):
        """Aplica UN defecto al azar a un viaje (modifica el diccionario)."""
        rng = self.rng
        defecto = rng.choice(["nulo", "nulo", "fechas_invertidas", "texto"])
        if defecto == "nulo":
            campo = rng.choice(["usuario_id", "estacion_destino_id", "fin_viaje", "costo"])
            viaje[campo] = None
        elif defecto == "fechas_invertidas":
            viaje["inicio_viaje"], viaje["fin_viaje"] = viaje["fin_viaje"], viaje["inicio_viaje"]
        else:  # mayúsculas/espacios mal puestos
            viaje["tipo_bici"] = rng.choice([" Electrica", "MECANICA", "Mecanica ", "ELECTRICA"])
        return viaje

    def lineas(self, n, **kwargs):
        """Genera n renglones JSON (texto) listos para escribir o enviar.

        Además de los defectos de ensuciar(), aquí se insertan:
          - duplicados exactos del renglón anterior
          - renglones con JSON cortado (malformados)
        Por eso el número real de renglones puede ser un poco mayor que n.
        """
        rng = self.rng
        tasa = self.tasa_suciedad
        for _ in range(n):
            viaje = self.nuevo_viaje(**kwargs)
            r = rng.random()
            if r < tasa * 0.6:
                self.ensuciar(viaje)
            linea = json.dumps(viaje, ensure_ascii=False, separators=(",", ":"))

            if r >= 1 - tasa * 0.05:                 # JSON roto
                linea = linea[: rng.randint(10, len(linea) - 5)]
            yield linea

            if tasa * 0.6 <= r < tasa * 0.9:         # duplicado exacto
                yield linea
