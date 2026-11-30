// Consultas para validar el sink (pégalas en http://localhost:7474)

// 1) Cuántos nodos y relaciones hay de cada tipo
MATCH (n) RETURN labels(n)[0] AS etiqueta, count(*) AS nodos ORDER BY nodos DESC;
MATCH ()-[r]->() RETURN type(r) AS relacion, count(*) AS total ORDER BY total DESC;

// 2) Las 10 estaciones de donde salen más viajes
MATCH (v:Viaje)-[:INICIA_EN]->(e:Estacion)
RETURN e.estacion_id, e.nombre, e.municipio, count(v) AS viajes
ORDER BY viajes DESC LIMIT 10;

// 3) Flujos agregados por ventana de 1 minuto (los más recientes)
MATCH (o:Estacion)-[f:FLUJO]->(d:Estacion)
RETURN f.ventana_inicio, o.nombre AS origen, d.nombre AS destino,
       f.viajes, f.duracion_promedio_min, f.ingresos_mxn
ORDER BY f.ventana_inicio DESC, f.viajes DESC LIMIT 20;

// 4) Viajes que llegaron en los últimos 2 minutos (prueba de "tiempo real")
MATCH (v:Viaje) WHERE v.procesado_en > datetime() - duration('PT2M')
RETURN count(v) AS viajes_ultimos_2_min;

// 5) Para ver el grafo: un usuario con sus viajes y estaciones
MATCH p = (u:Usuario)-[:REALIZO]->(:Viaje)-[:INICIA_EN|TERMINA_EN]->(:Estacion)
RETURN p LIMIT 25;
