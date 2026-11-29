# ADR-006: Escalabilidad según estado y comunicación
- Estado: Propuesto; pendiente de revisión por los integrantes
- Fecha: 2026-11-29
- Decisores: equipo CampusBite

## Contexto
REST distribuye peticiones entre procesos; Kafka distribuye particiones dentro de cada grupo. Los escenarios de disponibilidad y no duplicación del CampusBite original no quedan garantizados por aumentar contenedores.

## Decisión propuesta
Dos réplicas REST con estado en PostgreSQL. Tres particiones por topic permiten hasta tres consumidores activos por grupo. Cocina puede repartir pedidos, pero su deduplicación en memoria no sobrevive reinicios. Caja tiene el mismo límite para facturas. Mantener una instancia de Ventas: sus totales son locales y se perderían o fragmentarían al escalar. No declarar PostgreSQL o Kafka escalables añadiendo réplicas Compose: requerirían configurar replicación y coordinación.

## Consecuencias
API puede crecer sin fragmentar pedidos ni idempotencia. La base y el broker siguen siendo cuellos de botella. At-least-once implica posibles repeticiones; no se promete exactamente una vez. Relación con calidad: recuperación, consistencia eventual y reintentos. Medir con cargas, observar IDs de backend y registrar fallos reales.
