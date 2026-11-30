// Restricciones de unicidad: evitan nodos duplicados y crean índices,
// lo que hace rápidos los MERGE del consumer.
CREATE CONSTRAINT estacion_id IF NOT EXISTS FOR (e:Estacion) REQUIRE e.estacion_id IS UNIQUE;
CREATE CONSTRAINT usuario_id  IF NOT EXISTS FOR (u:Usuario)  REQUIRE u.usuario_id  IS UNIQUE;
CREATE CONSTRAINT viaje_id    IF NOT EXISTS FOR (v:Viaje)    REQUIRE v.viaje_id    IS UNIQUE;
