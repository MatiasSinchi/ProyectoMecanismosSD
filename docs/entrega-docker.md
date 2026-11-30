# Despliegue Docker de CampusBite

Se conservan los mecanismos REST y Kafka según la autorización del docente comunicada por Erick. No se añadió un tercer mecanismo.

## Diagrama de despliegue

```mermaid
flowchart LR
 C[Cliente] -->|"HTTP :${HTTP_PORT} (8088) → 8080"| P[proxy<br/>nginx-unprivileged]
 subgraph entrada[Red entrada]
 P
 end
 subgraph interna[Red interna — internal: true, sin puertos publicados]
 P -->|8000| A[api x2<br/>FastAPI]
 A -->|5432| D[(db<br/>PostgreSQL 16)]
 A -->|9092| K[kafka<br/>KRaft]
 T[topics<br/>tarea única] --> K
 KP[kafka-permisos<br/>tarea única] -.-> KV
 K --> CO[cocina]
 K --> CA[caja]
 K --> V[ventas]
 CO --> K
 K --> A
 D --- PG[(Volumen datos_pg)]
 K --- KV[(Volumen datos_kafka)]
 end
```

El proxy es el único contenedor conectado a las dos redes y el único con un puerto publicado en el host.

## Cambios y límites

El código original `main.py` se conserva como referencia de la versión en memoria; Compose ejecuta `deploy/api.py`. El estado y las claves de idempotencia se comparten entre réplicas mediante PostgreSQL. El pedido y su evento pendiente se insertan en la misma transacción (outbox). Un hilo publica los pendientes y los marca como enviados después de que Kafka confirma. Si la API cae entre publicar y marcar, el evento puede repetirse: la entrega es *at-least-once*, no exactamente una vez.

El POST confirma la persistencia aunque Kafka esté caído temporalmente: el evento queda pendiente y la cocina lo recibe cuando Kafka vuelve. La versión anterior respondía 503 en ese caso.

Cocina y Caja conservan la deduplicación en memoria: si caen antes de confirmar el offset, al reiniciar pueden repetir efectos. Ventas lleva estadísticas locales: no es un agregado durable y escalarla fragmentaría los totales. Kafka y PostgreSQL son nodos únicos, sin alta disponibilidad. Reiniciar procesos no protege frente a perder el host o borrar los volúmenes.

Los workers esperan a que PostgreSQL esté sano y los topics creados; el proxy espera a que la API esté sana. La API tiene un healthcheck contra la base, pero un healthcheck fallido no reinicia un proceso vivo. `restart: unless-stopped` recupera procesos que terminan; no reinicia un contenedor detenido a mano con `docker stop`.

## Evidencias

Las pruebas se hacen con el sistema levantado; `python3 scripts/verificar.py` comprueba el flujo completo y la idempotencia concurrente entre réplicas.

| Prueba | Cómo se hace | Evidencia |
|--------|--------------|-----------|
| Dos réplicas detrás del proxy | `docker compose ps` y peticiones repetidas a `/salud`; el campo `instancia` y la cabecera `X-Upstream` identifican la réplica | [contenedores.txt](evidencias/contenedores.txt) |
| Persistencia | Crear un pedido, esperar `LISTO`, `docker compose down`, `bash scripts/iniciar.sh` y consultar el mismo ID. Nunca `down -v` | [persistencia.txt](evidencias/persistencia.txt) |
| Aislamiento | `docker compose ps` no publica 5432, 9092 ni 8000; `docker compose port db 5432` y `docker compose port kafka 9092` no tienen binding | [aislamiento.txt](evidencias/aislamiento.txt) |
| Caída de una réplica | `docker compose kill -s SIGKILL api` durante una secuencia de POST; registrar códigos HTTP, reintentos con la misma clave y reinicios | [recuperacion-api.txt](evidencias/recuperacion-api.txt) |
| API escalada con estado en memoria | `bash scripts/prueba-memoria.sh` con el sistema levantado: dos réplicas de la versión original `main:app` en la red interna | [api-en-memoria.txt](evidencias/api-en-memoria.txt) |

### Resultado de la API escalada con estado en memoria

Con dos réplicas de `main.py`, cada una con su propio diccionario `pedidos`:

1. El pedido creado en `mem-1` se consulta bien en `mem-1` (200), pero `mem-2` responde **404**: la otra réplica no lo conoce. Detrás de un proxy, el cliente vería su pedido aparecer y desaparecer según la réplica que le toque.
2. **La idempotencia se rompe:** el reintento con la misma `Idempotency-Key` atendido por `mem-2` crea **otro pedido con otro ID (201)**, mientras que en `mem-1` devuelve el original (200). El candado por clave de `main.py` solo protege dentro de un proceso.
3. Al reiniciar `mem-1`, el pedido se pierde (404).
4. **Resultado inesperado:** el pedido nunca pasó a `LISTO`, aunque Cocina lo procesó. El hilo consumidor de `main.py` tiene `localhost:9092` fijo en el código (no lee `KAFKA_BOOTSTRAP_SERVERS`) y dentro del contenedor `localhost` es el propio contenedor, no el broker. El log muestra `Connect to ipv4#127.0.0.1:9092 failed`. Fuera de Docker funcionaba porque Kafka sí estaba en `localhost`.

Esto justifica [ADR-004](adr/ADR-004-persistencia.md): mover pedidos y claves a PostgreSQL con un bloqueo compartido por clave. Con `deploy/api.py`, `scripts/verificar.py` envía 16 POST simultáneos con la misma clave repartidos entre las dos réplicas y obtiene un único pedido que llega a `LISTO`.

La prueba publica eventos reales en `campusbite.pedidos`, así que Cocina, Caja y Ventas también procesan esos dos pedidos de prueba.

## Defensa

- Arranque desde un clon limpio: `bash scripts/iniciar.sh`.
- Cambio de puerto: editar `HTTP_PORT` en `.env` y volver a ejecutar el script.
- Escalar: `docker compose up -d --scale api=3`; el proxy vuelve a resolver el DNS del servicio cada 5 s.
- Conceptos clave: bloqueo de idempotencia en PostgreSQL, outbox, grupos y particiones de Kafka, y la diferencia entre `down` y `down -v`.
