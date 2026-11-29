# ADR-005: Proxy como entrada única
- Estado: Propuesto; pendiente de revisión por los integrantes
- Fecha: 2026-11-29
- Decisores: equipo CampusBite

## Contexto
El cliente necesita REST; no necesita acceso directo al broker ni la base. Se requiere balancear réplicas y reducir exposición.

## Decisión propuesta
Nginx sin root publica únicamente HTTP_PORT. API, workers, Kafka y PostgreSQL usan una red internal sin bindings al host. El proxy pertenece a las redes de entrada e interna. Direcciones de aplicaciones y credenciales se inyectan por entorno; .env local se excluye de Git. Nombres DNS de infraestructura se mantienen como contrato Compose.

## Consecuencias
El cliente no selecciona réplica. Se reduce exposición pero no se sustituye autenticación/TLS: no implementados para esta práctica local. El proxy es punto único de fallo. Relación con calidad: disponibilidad ante caída de una réplica y aislamiento. Validar bindings y comportamiento ante caída, documentando errores transitorios.
