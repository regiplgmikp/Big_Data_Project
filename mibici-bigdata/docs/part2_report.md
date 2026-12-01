# Proyecto Final — Parte II: Procesamiento de Flujos Estructurados con PySpark

**Curso:** Procesamiento de Datos Masivos — ITESO

**Equipo:**
- Diana Denisse Valdivia Vargas
- Paulina Flores Sánchez
- Regina Plascencia Gómez

**Repositorio:** https://github.com/regiplgmikp/Big_Data_Project.git

**Pull Request (productor + consumidor):** https://github.com/regiplgmikp/Big_Data_Project/pull/1

## 1. Introducción

### Datos

El flujo contiene los mismos eventos de viajes del sistema de bicicletas compartidas que en la Parte I (inspirado en MiBici, área metropolitana de Guadalajara). Cada mensaje de Kafka es un viaje en formato JSON con exactamente el mismo esquema de la Parte I: `viaje_id`, `usuario_id`, `estacion_origen_id`, `estacion_destino_id`, `inicio_viaje`, `fin_viaje`, `tipo_bici`, `costo`. Un viaje se emite cuando se devuelve la bicicleta, por lo que el tiempo del evento es `fin_viaje`. Está presente el mismo ~1.5% de registros sucios (valores nulos, duplicados, marcas de tiempo intercambiadas, JSON mal formado), por lo que el flujo debe limpiarse en tiempo real.

El objetivo es mantener un grafo en vivo de la red de bicicletas: qué usuarios viajan entre qué estaciones y cuántos viajes circulan entre cada par de estaciones por minuto.

### Arquitectura

```mermaid
flowchart LR
    G["generador/mibici.py<br/>(mismo generador que en la Parte I)"] --> P["producer.py<br/>confluent-kafka"]
    P -->|"Viajes JSON"| K[("Kafka<br/>topic: viajes<br/>3 particiones")]
    K --> C["consumer.py<br/>Spark Structured Streaming"]
    S[("Catálogos estáticos<br/>estaciones / usuarios")] -->|"unión flujo-estático"| C
    C -->|"foreachBatch<br/>consulta 1: viajes"| N[("Neo4j<br/>base de datos de grafos")]
    C -->|"foreachBatch<br/>consulta 2: ventanas de 1 min"| N
```

Todos los componentes se ejecutan en Docker Compose (`streaming/docker-compose.yml`): Apache Kafka 3.9 (modo KRaft, sin ZooKeeper), Neo4j 5 y Spark 3.5.8 para el consumidor. El productor se ejecuta en el equipo anfitrión.

### Tecnologías y justificación

| Tecnología | Función | Por qué |
|---|---|---|
| Apache Kafka 3.9 (KRaft) | Intermediario de mensajes | Registro persistente y particionado; desacopla al productor del consumidor; desplazamientos que pueden reproducirse |
| confluent-kafka (Python) | Cliente productor | Cliente maduro basado en librdkafka con funciones de devolución de llamada para la entrega |
| Spark Structured Streaming 3.5 | Procesamiento de flujos | La misma API de DataFrame y las mismas transformaciones que en la Parte I; ventanas basadas en tiempo de evento, marcas de agua y puntos de control de procesamiento exactamente una vez |
| Neo4j 5 | Capa de persistencia | Ver más abajo |
| Docker Compose | Orquestación | Entorno reproducible para el desarrollo y la demostración en vivo |

**Por qué Neo4j en lugar de MongoDB.** Una red de bicicletas compartidas es un grafo: los usuarios se conectan con los viajes, los viajes se conectan con las estaciones y las estaciones se conectan entre sí mediante flujos. Las preguntas más interesantes se relacionan con las conexiones: los corredores más transitados entre estaciones, las estaciones que se abastecen entre sí y los usuarios que comparten rutas. Estas consultas se realizan mediante recorridos en Cypher, pero requerirían etapas `$lookup` repetidas en MongoDB. Además, el comando `MERGE` de Neo4j permite que las escrituras de micro lotes sean idempotentes, lo cual funciona bien con la entrega de `foreachBatch` de Spark, que garantiza al menos una ejecución.

---

## 2. Aplicación Productora

`streaming/producer.py` importa **el mismo módulo generador utilizado en la Parte I** (`generador/mibici.py`). Produce exactamente la misma estructura de registros y la misma proporción de datos sucios. La única diferencia es la marca de tiempo: en lugar de una fecha aleatoria entre 2024 y 2025, cada viaje termina en el momento actual, simulando que las bicicletas se devuelven en tiempo real.

- Tasa configurable (`--tasa`, viajes por segundo) y cantidad total (`--total`, 0 = infinito).
- Cada viaje se serializa como una cadena JSON y se envía al topic `viajes` (3 particiones).
- `acks=all` y una función de devolución de llamada para la entrega contabilizan los envíos fallidos; `linger.ms=50` agrupa los mensajes.
- Los catálogos (estaciones, membresía de cada usuario) se generan con las mismas semillas que en la Parte I, por lo que los identificadores del flujo coinciden con las tablas estáticas utilizadas por el consumidor.

Pull Request: _[enlace]_

### Evidencia de las peticiones de la aplicación productora

Captura de pantalla del script `streaming/producer.py` ejecutandose en tiempo real.

![Captura producer](./evidencias2_png/inicio_producer.png)

---

## 3. Aplicación Consumidora

`streaming/consumer.py` ejecuta dos consultas de procesamiento de flujos sobre la misma fuente de Kafka.

**Flujo de procesamiento**
1. `readStream.format("kafka")` con `startingOffsets=earliest` y `maxOffsetsPerTrigger=5000`.
2. `from_json` con un esquema explícito (el JSON mal formado produce valores nulos).
3. Limpieza con las mismas reglas que en la Parte I: eliminar valores nulos en los campos obligatorios, imputar `costo`, normalizar `tipo_bici` y eliminar viajes cuya hora de finalización sea menor o igual que la de inicio.
4. `withWatermark("fin_viaje", "2 minutes")`: se aceptan eventos con hasta 2 minutos de retraso y el estado se mantiene acotado.

**Consulta 1 — viajes (append, activación cada 10 segundos)**
- `dropDuplicatesWithinWatermark(["viaje_id"])` elimina duplicados sin mantener un estado ilimitado.
- Columnas derivadas: `duracion_min`, `franja_horaria`; filtrar viajes de entre 1 y 180 minutos.
- **Uniones entre flujo y datos estáticos** con el catálogo de estaciones (dos veces: origen y destino) y el catálogo de usuarios, utilizando broadcast.
- Columnas derivadas después de la unión: `distancia_km` (Haversine), `velocidad_kmh`.
- `foreachBatch` escribe cada micro lote como un grafo en Neo4j.

**Consulta 2 — flujos (modo update, activación cada 10 segundos)**
- Ventanas fijas basadas en el tiempo del evento de 1 minuto: `groupBy(window("fin_viaje", "1 minute"), origin, destination)`.
- Métricas: `approx_count_distinct(viaje_id)` (viajes únicos, resistente a duplicados), duración promedio e ingresos.
- `foreachBatch` actualiza o crea una relación `FLUJO` por cada par de estaciones y ventana.

Ambas consultas utilizan puntos de control para tolerancia a fallos.

Captura de pantalla del script `streaming/consumer.py` ejecutandose en tiempo real.

![Captura consumer](./evidencias2_png/inicio_consumer.png)

Captura de pantalla de las acciones ejecutadas por Spark (Spark Jobs) durante las peticiones de la aplicación consumidora.

![Captura Spark Jobs](./evidencias2_png/spark_producer.png)

---

## 4. Persistencia de Datos

**Opción A — Neo4j**, utilizando `neo4j-connector-apache-spark_2.12:5.4.3_for_spark_3` dentro de `foreachBatch`.

### Esquema del grafo

| Elemento | Etiqueta / Tipo | Propiedades |
|---|---|---|
| Nodo | `Usuario` | `usuario_id` (único), `genero`, `anio_nacimiento`, `tipo_membresia` |
| Nodo | `Estacion` | `estacion_id` (único), `nombre`, `municipio`, `colonia`, `latitud`, `longitud` |
| Nodo | `Viaje` | `viaje_id` (único), `inicio`, `fin`, `duracion_min`, `distancia_km`, `velocidad_kmh`, `costo`, `tipo_bici`, `franja_horaria`, `procesado_en` |
| Relación | `(Usuario)-[:REALIZO]->(Viaje)` | — |
| Relación | `(Viaje)-[:INICIA_EN]->(Estacion)` | — |
| Relación | `(Viaje)-[:TERMINA_EN]->(Estacion)` | — |
| Relación | `(Estacion)-[:FLUJO]->(Estacion)` | `ventana_inicio`, `ventana_fin`, `viajes`, `duracion_promedio_min`, `ingresos_mxn` |

Las restricciones de unicidad sobre los tres identificadores (`streaming/neo4j/constraints.cypher`) se crean al iniciar mediante un contenedor de ejecución única llamado `neo4j-init`. Estas evitan la duplicación de nodos e indexan las búsquedas realizadas mediante `MERGE`.

### Uso del conector

Cada micro lote se escribe con el modo `query` del conector, utilizando `MERGE` para que las reproducciones después de un fallo sean idempotentes:

```python
(df.coalesce(1).write
   .format("org.neo4j.spark.DataSource")
   .mode("Append")
   .option("url", NEO4J_URL)
   .option("authentication.basic.username", NEO4J_USER)
   .option("authentication.basic.password", NEO4J_PASSWORD)
   .option("query", CYPHER_VIAJE)
   .save())
```

`coalesce(1)` utiliza un único escritor por micro lote, evitando la contención de bloqueos entre operaciones `MERGE` concurrentes sobre los mismos nodos de estaciones.

### Gestión de credenciales

Las credenciales nunca se escriben directamente en el código. Se almacenan en `streaming/.env` (excluido mediante `.gitignore`; se incluye una plantilla `.env.example` en el repositorio). Docker Compose las inyecta como variables de entorno en el contenedor de Neo4j (`NEO4J_AUTH`) y en el consumidor (`NEO4J_USER`, `NEO4J_PASSWORD`).

### Consultas en Neo4j

```cypher
MATCH (v:Viaje)-[:INICIA_EN]->(e:Estacion)
RETURN e.estacion_id, e.nombre, e.municipio, count(v) AS viajes
ORDER BY viajes DESC LIMIT 10;
```

Captura de pantalla de la cantidad de viajes registrados en una sola estación.

![Captura consulta prueba](./evidencias2_png/consulta_neo4j.png)

```cypher
MATCH ()-[r]->() 
RETURN type(r) AS relacion, count(*) AS total 
ORDER BY total DESC;
```

Captura de pantalla de la cantidad total de nodos en cada relación.

![Captura consulta 1](./evidencias2_png/consulta1_neo4j.png)

```cypher
MATCH (v:Viaje)-[:INICIA_EN]->(e:Estacion)
RETURN e.estacion_id, e.nombre, e.municipio, count(v) AS viajes
ORDER BY viajes DESC LIMIT 10;
```

Captura de pantalla de las 10 estaciones con mayor cantidad de viajes.

![Captura consulta 2](./evidencias2_png/consulta2_neo4j.png)

```cypher
MATCH (o:Estacion)-[f:FLUJO]->(d:Estacion)
RETURN f.ventana_inicio, o.nombre AS origen, d.nombre AS destino,
       f.viajes, f.duracion_promedio_min, f.ingresos_mxn
ORDER BY f.ventana_inicio DESC, f.viajes DESC LIMIT 20;
```

Captura de pantalla de los flujos más recientes.

![Captura consulta 3](./evidencias2_png/consulta1_neo4j.png)

```cypher
MATCH p = (u:Usuario)-[:REALIZO]->(:Viaje)-[:INICIA_EN|TERMINA_EN]->(:Estacion)
RETURN p LIMIT 25;
```

Captura de pantalla de los viajes de 5 usuarios.

![Captura consulta 4](./evidencias2_png/consulta4_neo4j.png)
