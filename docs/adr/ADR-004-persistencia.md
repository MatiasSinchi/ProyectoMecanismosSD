# ADR-004: Estado compartido en PostgreSQL
- Estado: Propuesto; pendiente de revisión por los integrantes
- Fecha: 2026-11-29
- Decisores: equipo CampusBite

## Contexto
Los escenarios de recuperación e idempotencia documentados en arquitectura.md requieren conservar pedidos y atender reintentos con varias réplicas. Los diccionarios y candados originales son locales.

## Decisión propuesta
PostgreSQL 16 con volumen, clave de idempotencia UNIQUE y bloqueo transaccional compartido por clave. Pedido y outbox se insertan juntos. Consumidores de PedidoListo actualizan el estado compartido. Alternativas: SQLite complica la concurrencia distribuida; Redis requeriría decidir durabilidad y modelo de consulta adicionales.

## Consecuencias
Reiniciar la API no pierde pedidos y ambas réplicas consultan lo mismo. PostgreSQL es dependencia y punto único de fallo. La publicación outbox admite duplicados y cambia el contrato de aceptación cuando Kafka está caído. Relación con calidad: reintentos seguros y recuperación de pedidos. Validar mediante las pruebas de persistencia e idempotencia de entrega-docker.md.
