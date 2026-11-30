# MiBici Big Data — Proyecto final

Pipeline de datos de viajes en bici compartida (inspirado en MiBici, Guadalajara).

- **Parte I:** batch con Spark en AWS EMR (≥30 GB → Parquet particionado en S3).
- **Parte II:** streaming con Kafka → Spark Structured Streaming → Neo4j.

```
mibici-bigdata/
├── generador/              # Datos sintéticos (Faker) — usado por Parte I y Parte II
│   ├── mibici.py           #   lógica de generación (esquema único para todo el proyecto)
│   ├── generar_datos.py    #   CLI: genera los 30 GB (o una muestra) y los sube a S3
│   └── requirements.txt
├── infra/
│   ├── base/main.tf        # Bucket S3 (permanente, protegido contra borrado)
│   └── compute/            # EC2 generadora + clúster EMR (temporales)
├── spark/
│   ├── pipeline_batch.py   # Job de Spark de la Parte I
│   └── enviar_step.ps1     # Envía el job como Step de EMR
├── streaming/
│   ├── docker-compose.yml  # Kafka + Neo4j + consumer
│   ├── producer.py         # Manda viajes a Kafka
│   ├── consumer.py         # Spark Structured Streaming → Neo4j
│   ├── neo4j/              # restricciones y consultas de validación
│   └── .env.example
└── docs/                   # Borradores de los dos documentos (en inglés)
```

---

## 0. Lo que necesitas instalado (una sola vez)

- Python 3.10+ (`python --version`)
- Terraform (`terraform -version`)
- AWS CLI v2 (`aws --version`)
- Docker Desktop (solo para la Parte II)

---

## 1. Cada vez que abras el Learner Lab

1. **Start Lab** → espera a que el círculo esté verde.
2. **AWS Details** → junto a *AWS CLI* clic en **Show** → copia todo el bloque.
3. Pégalo en `C:\Users\<tu_usuario>\.aws\credentials` (reemplaza lo que haya).
4. Verifica: `aws sts get-caller-identity` debe mostrar tu cuenta.

> ⏱ La sesión dura ~4 h. Para reiniciar el reloj, dale **Start Lab** otra vez antes de que llegue a 0:00.
> Si la sesión se acaba con el clúster EMR prendido, el clúster muere (los datos en S3 se conservan).

---

## 2. Prueba local del generador (5 minutos, sin AWS)

```powershell
cd generador
pip install -r requirements.txt
python generar_datos.py --muestra
```

Crea `generador/datos/` con estaciones, usuarios y 2 archivos de 50,000 viajes (~23 MB).
Abre un `.json` para ver que se vea bien. **Esta carpeta también la usa la Parte II.**

---

## 3. Crear el bucket (una sola vez)

```powershell
cd infra/base
terraform init
terraform apply
```

Anota el nombre del bucket que imprime (`mibici-bigdata-<numero_de_cuenta>`).
Este bucket **no se destruye**: tiene `prevent_destroy`.

---

## 4. Generar los 30 GB en AWS

```powershell
cd infra/compute
terraform init
terraform apply -var="crear_generador=true"
```

Esto prende una EC2 `m5.large` que instala Faker, genera **36 archivos × 4 millones de viajes
(~33 GB, ~144.6 millones de viajes)** y los sube a `s3://<bucket>/raw/`. Tarda aprox. 30–45 min.
**Cuando termina, la EC2 se apaga sola.**

**Ver el avance:**
- Consola de S3 → `raw/viajes/` (van apareciendo los archivos), o
- Consola de EC2 → selecciona `mibici-generador` → **Connect** → **Session Manager** →
  `sudo tail -f /var/log/generador.log`

**Si se acabó la sesión antes de terminar:** al iniciar la siguiente sesión, la EC2 se vuelve a prender.
Entra con Session Manager y corre (se salta lo que ya está en S3):

```bash
cd /opt/generador
sudo nohup python3 -u generar_datos.py --bucket <bucket> --salida /opt/generador/datos > /var/log/generador.log 2>&1 &
```

**Cuando termine**, borra la EC2:

```powershell
terraform destroy
```

**Evidencia para el documento:** captura de `raw/viajes/` en S3 y el tamaño total
(en S3: selecciona la carpeta → **Actions → Calculate total size**).

---

## 5. Procesar con Spark en EMR

```powershell
cd infra/compute
terraform apply -var="crear_emr=true"
```

Tarda ~10–15 min en quedar en estado *Waiting*. Imprime `emr_cluster_id` (j-XXXX).
El clúster es 1 primario + 4 core `m4.large` (dentro del límite de 9 instancias / 32 vCPU)
y **se apaga solo tras 1 h sin trabajos**.

```powershell
cd ../../spark

# (opcional) prueba rápida con 1 archivo: solo transforma y muestra resultados, no escribe
.\enviar_step.ps1 -ClusterId j-XXXX -Bucket <bucket> -Modo transformar -Viajes viajes/viajes_0001.json

# el job completo: escribe Parquet particionado en s3://<bucket>/processed/
.\enviar_step.ps1 -ClusterId j-XXXX -Bucket <bucket> -Modo persistir

# leer de vuelta y mostrar una muestra
.\enviar_step.ps1 -ClusterId j-XXXX -Bucket <bucket> -Modo validar
```

El script imprime la configuración del Step: **cópiala al documento**.

**Capturas para el documento:**
- EMR → tu clúster → pestaña **Steps** con el step en *Completed*.
- EMR → **Application user interfaces** → **Spark History Server** → stages y métricas de tareas.
- Salida de `show()`: EMR → Steps → **stdout** del step.
- S3 → `processed/viajes_enriquecidos/` (carpetas `anio=2024/`, `mes=1/`...) y dentro, los `.parquet`.

**Al terminar:** `cd infra/compute` → `terraform destroy`. Revisa en la consola de EMR que diga *Terminated*.

---

## 6. Parte II — Streaming (en tu compu)

Requisito: haber hecho el paso 2 (`generador/datos/` debe existir).

```powershell
cd streaming
copy .env.example .env        # y cambia la contraseña dentro de .env
pip install -r requirements.txt

# Terminal 1: infraestructura (la primera vez descarga imágenes, tarda)
docker compose up -d kafka neo4j kafka-init neo4j-init

# Terminal 2: producer
python producer.py --tasa 20

# Terminal 1: consumer (la primera vez descarga los .jar de Kafka y Neo4j)
docker compose up consumer
```

- **Neo4j Browser:** http://localhost:7474 (usuario `neo4j`, la contraseña de `.env`).
  Pega las consultas de `streaming/neo4j/validacion.cypher`.
- **Spark UI del consumer:** http://localhost:4040 (pestaña *Structured Streaming*).

**Para apagar:** `Ctrl+C` en el producer y `docker compose down`
(con `docker compose down -v` también se borran los datos de Neo4j y los checkpoints).

### Guion para la demo en vivo
1. Mostrar Neo4j vacío (`MATCH (n) RETURN count(n)` → 0).
2. Arrancar el **producer**: se ven los viajes enviándose.
3. Arrancar el **consumer**: se ven los lotes procesados en la terminal.
4. En Neo4j, correr las consultas 1, 2 y 4 de `validacion.cypher` varias veces: los números suben.
5. Mostrar el grafo (consulta 5) y los flujos por ventana (consulta 3).

---

## Presupuesto aproximado (de $50)

| Recurso | Tiempo | Costo aprox. |
|---|---|---|
| EC2 m5.large (generador) | ~1 h | ~$0.10 |
| EMR 5 × m4.large | ~2–3 h en total | ~$2–3 |
| S3 (~45 GB) | 1 mes | ~$1 |

La Parte II no gasta presupuesto (corre en tu compu).
