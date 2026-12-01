# Proyecto Final — Parte I: Pipeline de Procesamiento por Lotes con Apache Spark en AWS EMR

**Curso:** Procesamiento de Datos Masivos — ITESO

**Equipo:**
- Diana Denisse Valdivia Vargas
- Paulina Flores Sánchez
- Regina Plascencia Gómez

**Repositorio:** https://github.com/regiplgmikp/Big_Data_Project.git

## Planteamiento del problema

El sistema de bicicletas públicas compartidas de Guadalajara registra cada viaje: quién utilizó una bicicleta, dónde y cuándo la recogió y dónde la devolvió. Con millones de viajes al año, responder preguntas como "*¿qué estaciones se saturan durante las horas pico?*", "*¿cuáles son las rutas más populares?*" o "*¿cómo afecta el tipo de membresía a los ingresos?*" no es posible en una sola máquina. Este pipeline ingiere un conjunto de datos de al menos 30 GB de viajes sintéticos, los limpia y enriquece utilizando Apache Spark en un clúster de AWS EMR y almacena tablas listas para su análisis en formato Parquet dentro de Amazon S3.

---

## 1. Conjunto de datos

### Fuente: generador de datos sintéticos (Faker)

El conjunto de datos se genera mediante un script de Python que utiliza **Faker** (configuración regional `es_MX`) para generar nombres realistas de calles para las estaciones y fechas de registro de usuarios, así como el módulo `random` de Python para la generación de viajes de alto volumen (Faker es demasiado lento para generar por sí solo 144 millones de registros).

- Script generador: _data_generator\generar_datos.py_
- Lógica de generación: _data_generator\mibici.py_

El generador es determinista (utiliza semillas fijas), paralelo (un proceso por CPU) y reanudable: cada archivo de salida se carga en S3 tan pronto como se escribe, y los archivos que ya existen en S3 se omiten en las siguientes ejecuciones. Se ejecutó en una instancia EC2 `m5.large` aprovisionada mediante Terraform (`infra/compute/main.tf`).

Para que la etapa de limpieza tenga trabajo real que realizar, aproximadamente el 1.5% de los viajes contienen datos intencionalmente "sucios": campos obligatorios nulos, marcas de tiempo de inicio y fin intercambiadas, inconsistencias en mayúsculas, minúsculas y espacios en blanco de `tipo_bici`, registros duplicados exactos y líneas JSON truncadas (malformadas).

### Tipo de modelo de datos y justificación

El modelo de datos es **relacional**: una tabla de hechos de gran tamaño (`viajes`) y dos tablas de dimensiones (`estaciones`, `usuarios`) vinculadas mediante claves foráneas (`estacion_origen_id`, `estacion_destino_id`, `usuario_id`). Este modelo, similar a un esquema estrella, es el más adecuado para cargas de trabajo analíticas: la tabla de hechos crece continuamente, mientras que las dimensiones son pequeñas y estables, lo que permite a Spark utilizar *broadcast joins*. Los registros se serializan como **JSON Lines**, lo que permite que cada viaje sea autocontenido y utiliza exactamente el mismo formato de mensajes que se reutiliza para el productor de Kafka en la Parte II.

### Esquema

**`viajes`** (tabla de hechos — viajes)

| Campo | Tipo | Descripción |
|---|---|---|
| `viaje_id` | string (UUID) | Identificador único del viaje |
| `usuario_id` | long | Usuario que realizó el viaje (FK → `usuarios`) |
| `estacion_origen_id` | int | Estación de recogida (FK → `estaciones`) |
| `estacion_destino_id` | int | Estación de devolución (FK → `estaciones`) |
| `inicio_viaje` | timestamp | Fecha y hora de recogida (`yyyy-MM-dd'T'HH:mm:ss`) |
| `fin_viaje` | timestamp | Fecha y hora de devolución (`yyyy-MM-dd'T'HH:mm:ss`) |
| `tipo_bici` | string | `mecanica` (mecánica) o `electrica` (eléctrica) |
| `costo` | double | Cargo adicional en MXN (0 si se encuentra dentro del tiempo incluido) |

**`estaciones`** (dimensión — 300 estaciones)

| Campo | Tipo | Descripción |
|---|---|---|
| `estacion_id` | int | Identificador de la estación |
| `nombre` | string | Nombre de la estación (intersección de calles) |
| `colonia` | string | Colonia |
| `municipio` | string | Guadalajara, Zapopan o Tlaquepaque |
| `latitud` | double | Latitud |
| `longitud` | double | Longitud |
| `capacidad` | int | Número de espacios para bicicletas |

**`usuarios`** (dimensión — 500,000 usuarios)

| Campo | Tipo | Descripción |
|---|---|---|
| `usuario_id` | long | Identificador del usuario |
| `genero` | string | M / F / O |
| `anio_nacimiento` | int | Año de nacimiento |
| `tipo_membresia` | string | `anual`, `semanal` o `dia` (anual, semanal o pase diario) |
| `fecha_registro` | date (string) | Fecha de registro |

### Estimación del tamaño

| Tabla | Registros | Tamaño |
|---|---|---|
| `viajes` | ~144.6 millones (36 archivos × 4,000,000 + ~0.5% de duplicados) | ~33 GB (~229 bytes/registro) |
| `usuarios` | 500,000 | ~56 MB |
| `estaciones` | 300 | ~48 KB |

### Evidencia de la creación de los datos en AWS
Captura de pantalla del bucket `mibici-bigdata-667198978206` creado correctamente con sus respectivas carpetas: estaciones, usuarios y viajes.

![Screenshot del bucket creado](./evidencias_png/bucket_creado.png)

![Screenshot de las carpetas del bucket](./evidencias_png/carpetas_bucket.png)

Captura de pantalla de la ejecución del script `data_generador/generar_datos.py` dentro de una instancia de EC2.  

![Screenshot de la ejecución del script en EC2](./evidencias_png/script_ec2.png)

Captura de pantalla de todos los archivos creados para la carpeta `mibici-bigdata-667198978206/raw/viajes` dentro de S3.

![Screenshot de los archivos de viajes](./evidencias_png/archivos_viajes.png)

Captura de pantalla del tamaño final del conjunto de datos en S3. Su contenido suma un total de 30.8 GB.

![Screenshot del tamanio de los datos](./evidencias_png/size_archivos_s3.png)

### Almacenamiento antes de la ingesta

```
s3://mibici-bigdata-667198978206/raw/viajes/viajes_0001.json ... viajes_0036.json
s3://mibici-bigdata-667198978206/raw/estaciones/estaciones.json
s3://mibici-bigdata-667198978206/raw/usuarios/usuarios.json
```

El bucket se crea mediante Terraform (`infra/base/main.tf`) y está protegido con `prevent_destroy`.

---

## 2. Transformaciones y acciones

Código fuente: `spark/pipeline_batch.py` (código completo en el Apéndice). Todas las transformaciones son perezosas (*lazy*); en el modo `transformar`, el trabajo únicamente ejecuta acciones de solo lectura (`show`, `explain`) y no escribe datos.

| # | Transformación | Implementación |
|---|---|---|
| 1 | **Limpieza de datos** | Eliminar JSON malformado (`_corrupt_record`), eliminar valores nulos en campos obligatorios, imputar `costo` nulo como 0, normalizar `tipo_bici` (`lower(trim())`), eliminar viajes cuya fecha de finalización sea anterior a la de inicio, `dropDuplicates(["viaje_id"])` |
| 2 | **Derivación de columnas** | `duracion_min`, `fecha`, `anio`, `mes`, `hora`, `dia_semana`, `es_fin_de_semana`, `franja_horaria`, `viaje_circular`; después de los joins: `distancia_km` (Haversine utilizando funciones nativas de Spark), `velocidad_kmh`, `edad_usuario`, `cruza_municipio` |
| 3 | **Filtrado** | Conservar viajes de entre 1 y 180 minutos (elimina errores al retirar bicicletas y bicicletas que no fueron devueltas) |
| 4 | **Uniones** | Viajes → estación de origen → estación de destino → usuario, utilizando *broadcast joins* (las dimensiones son pequeñas, es decir, no se requiere un *shuffle* de la tabla de 33 GB) |
| 5 | **Agregaciones** | Resumen mensual por estación; demanda por municipio × franja horaria × fin de semana; perfil por tipo de membresía × tipo de bicicleta |
| 6 | **Ordenamiento** | Las 50 principales rutas de origen–destino ordenadas por número de viajes |

### Evidencia de la creación del clúster de EMR
Captura de pantalla de la creación del clúster `j-01886112WZXTAF9T2809` en EMR.

![Creación del cluster en EMR](./evidencias_png/cluster_emr.png)

### Configuración de spark-submit / EMR Step
```
[
  {
      "Args":  [
                  "--deploy-mode",
                  "cluster",
                  "s3://mibici-bigdata-667198978206/scripts/spark/pipeline_batch.py",
                  "--modo",
                  "persistir",
                  "--entrada",
                  "s3://mibici-bigdata-667198978206/raw",
                  "--salida",
                  "s3://mibici-bigdata-667198978206/processed",
                  "--viajes",
                  "viajes/"
                ],
      "ActionOnFailure":  "CONTINUE",
      "Name":  "mibici-persistir",
      "Type":  "Spark"
  }
]
{                                                                                                                                                  
    "StepIds": [
        "s-0837226QB79F14VNU2A"
    ]
}
```

Clúster (Terraform, `infra/compute/main.tf`): EMR, 1 nodo primario + 4 nodos core `m4.large`, únicamente Spark, apagado automático después de 1 hora de inactividad.

### Evidencias de la ejecución de los Steps en EMR
Captura de pantalla del Step de persistencia (`-Modo persistir`) terminado.

![Captura del Step persistir](./evidencias_png/step_persistir.png)

Captura de pantalla de la carpeta `mibici-bigdata-667198978206/processed/` creada en S3.

![Captura de la carpeta processed](./evidencias_png/carpeta_processed.png)

Captura de pantalla del Step de validación (`-Modo validar`) terminado.

![Captura del Step validar](./evidencias_png/step_validar.png)

Captura de pantalla de los archivos parquet en S3.

![Captura de los archivos parquet](./evidencias_png/archivos_parquet.png)
---

## 3. Persistencia de datos

```python
(enriquecidos
 .repartition("anio", "mes")
 .write.mode("overwrite")
 .partitionBy("anio", "mes")
 .parquet("s3://mibici-bigdata-<account_id>/processed/viajes_enriquecidos"))
```

Las tablas agregadas se escriben en `processed/agregados/<table>/` (particionadas por `anio`, `municipio_origen` o `tipo_membresia`, cuando corresponde). Se calculan leyendo nuevamente la salida Parquet, lo cual es mucho más rápido que volver a analizar los 33 GB de JSON.

**Por qué Parquet.** Parquet es un formato columnar, comprimido y autocontenido. Las consultas analíticas leen únicamente las columnas que necesitan (*column pruning*) y los filtros se aplican directamente utilizando las estadísticas de los grupos de filas (*predicate pushdown*). La compresión en columnas con pocos valores distintos, como `municipio` o `tipo_bici`, es muy eficiente: la salida es de 10.7 GB frente a los 33 GB del JSON original. El esquema se almacena junto con los datos, por lo que no es necesario inferirlo al leerlos.

**Estrategia de particionamiento.** La tabla principal está particionada por `anio` y `mes` (24 particiones para 2024–2025). Casi todos los análisis de movilidad están delimitados por tiempo ("último mes", "mismo mes del año pasado"), por lo que Spark puede omitir carpetas completas (*partition pruning*). La granularidad mensual genera archivos de unos cientos de MB cada uno; las particiones diarias producirían cientos de archivos pequeños. `repartition("anio", "mes")` antes de escribir agrupa cada mes en una sola tarea, evitando el problema de los archivos pequeños.

**Ruta de salida y permisos.**
`s3://mibici-bigdata-667198978206/processed/`. Los nodos de EMR utilizan el perfil de instancia preexistente `EMR_EC2_DefaultRole`, que proporciona permisos de lectura y escritura en los buckets S3 de la cuenta (AWS Academy Learner Lab no permite crear roles de IAM).

![Captura del permiso en IAM](./evidencias_png/permisos_iam.png)

![Captura del acceso a S3](./evidencias_png/permisos_s3.png)

---

## 4. Resultados finales

Captura de pantalla de los nuevos valores agregados a viajes durante la ejecución de la validación (`-Modo validar`)

![Captura de validar viajes](./evidencias_png/validar_viajes.png)

![Captura de validar meses](./evidencias_png/validar_meses.png)

![Captura de validar rutas](./evidencias_png/validar_rutas.png)

![Captura de validar membresia](./evidencias_png/validar_membresia.png)

Captura de pantalla de los arquivos parquet dentro de cada carpeta de `processed/viajes_enriquecidos`. En este ejemplo se utiliza el archivo `mibici-bigdata-667198978206
/processed/viajes_enriquecidos/anio=2014/mes=1`

![Captura ejemplo parquet](.//evidencias_png/archivos_parquet.png)