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
| Persistencia | `bash scripts/prueba-persistencia.sh`: crea un pedido, espera `LISTO`, `docker compose down`, `bash scripts/iniciar.sh` y consulta el mismo ID. Nunca `down -v` | [persistencia.txt](evidencias/persistencia.txt) |
| Aislamiento | `docker compose ps` no publica 5432, 9092 ni 8000; `docker compose port db 5432` y `docker compose port kafka 9092` no tienen binding | [aislamiento.txt](evidencias/aislamiento.txt) |
| Caída de una réplica mientras se crean pedidos | `bash scripts/prueba-caida.sh`: 30 POST por el proxy y, en el POST 8, se detiene `api-1` de dos formas (fase A y fase B) | [caida-durante-pedidos.txt](evidencias/caida-durante-pedidos.txt), [recuperacion-api.txt](evidencias/recuperacion-api.txt) |
| API escalada con estado en memoria | `bash scripts/prueba-memoria.sh` con el sistema levantado: dos réplicas de la versión original `main:app` en la red interna | [api-en-memoria.txt](evidencias/api-en-memoria.txt) |

### Resultado de la persistencia

El pedido llega a `LISTO`, `docker compose down` elimina todos los contenedores y las redes pero conserva los volúmenes `campusbite_datos_pg` y `campusbite_datos_kafka`, y después de `bash scripts/iniciar.sh` los contenedores nuevos devuelven el mismo pedido con estado `LISTO`.

Observación: en un primer intento, justo después de las pruebas de caída, el pedido seguía en `RECIBIDO`. La cocina tenía 65 pedidos en cola (3 s cada uno). El pedido no se había perdido: llegó a `LISTO` unos minutos después, y la cola de Kafka también sobrevivió al `down`.

### Resultado de la caída de una réplica mientras se crean pedidos

- **Ningún pedido se perdió ni se duplicó.** En cada fase, PostgreSQL tiene exactamente 30 pedidos para 30 claves.
- **Fase A (`docker kill`):** la petición que tocó a la réplica muerta esperó los 2 s de `proxy_connect_timeout`. En dos corridas anteriores, que no guardamos, nginx la reenvió a la otra réplica (`upstream=172.22.0.6:8000, 172.22.0.8:8000`) y respondió 201. En la corrida guardada respondió **504** sin probar la otra réplica; no confirmamos la causa. Como esa petición nunca llegó a la API, el cliente la reintentó con la misma `Idempotency-Key` y obtuvo 201 sin duplicar. Desde ahí, el proxy envió todo a la réplica viva.
- **Resultado inesperado:** después de `docker kill`, `api-1` quedó `exited` y **no se reinició**. Docker trata `docker kill` y `docker stop` como paradas manuales, y `restart: unless-stopped` no actúa en ese caso. Hubo que levantarla con `docker compose up -d api`.
- **Fase B (el proceso muere sin pasar por Docker):** el SIGKILL se envía al PID de uvicorn en el host Docker, como si el proceso se cayera solo. Docker lo reinició de inmediato: `iniciado` cambia a la hora de la caída, y el POST siguiente ya lo atendió `api-1` con 201. Esta es la recuperación sin intervención que pide la guía.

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
