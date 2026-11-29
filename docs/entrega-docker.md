# Despliegue Docker — propuesta para revisión del equipo

Se conserva REST y Kafka según la autorización del docente comunicada por Erick. No se añadió un tercer mecanismo.

```mermaid
flowchart LR
 C[Cliente] -->|HTTP puerto configurable 8088| P[Proxy Nginx no root]
 subgraph entrada
 P
 end
 subgraph interna[Red interna sin puertos publicados]
 P --> A[API FastAPI x2 puerto 8000]
 A --> D[(PostgreSQL 5432)]
 A --> K[Kafka 9092]
 K --> CO[Cocina]
 K --> CA[Caja]
 K --> V[Ventas]
 CO --> K
 K --> A
 D --- PG[Volumen datos_pg]
 K --- KV[Volumen datos_kafka]
 end
```

## Cambios y límites

El código original main.py se conserva como referencia de la versión en memoria; Compose ejecuta deploy/api.py. El estado y las claves son compartidos entre réplicas mediante PostgreSQL. La inserción del pedido y del evento pendiente ocurre en una transacción (outbox). Un hilo publica los pendientes y los marca enviados después de la confirmación. Si cae entre publicar y marcar, puede repetir el evento: no se promete exactamente una vez.

El POST ahora confirma la persistencia, incluso si Kafka cae temporalmente. El evento queda pendiente y la cocina lo recibe cuando Kafka vuelve. Esto cambia el 503 de la versión anterior y debe explicarse en la defensa.

Cocina y Caja conservan deduplicación en memoria: un reinicio puede repetir efectos si cae antes de confirmar offset. Ventas conserva estadísticas locales: no representa un agregado durable y no debe escalarse para obtener un total global. Kafka y PostgreSQL son nodos únicos, sin alta disponibilidad. Reiniciar procesos no protege frente a perder el host o borrar volúmenes.

Los workers esperan PostgreSQL y la creación de topics al arrancar. La API tiene healthcheck contra la base; un healthcheck fallido no reinicia automáticamente un proceso vivo. restart: unless-stopped recupera procesos que terminan, no un contenedor detenido manualmente con docker stop.

## Evidencias por obtener en su máquina

Ejecutar scripts/verificar.py con el sistema activo. Guardar su salida y capturas reales, sin reemplazar los resultados por los esperados.

1. Dos réplicas: docker compose ps y solicitudes repetidas a /salud; la instancia y X-Upstream identifican el backend.
2. Persistencia: crear pedido, esperar LISTO, docker compose down, bash scripts/iniciar.sh, consultar el mismo ID. Nunca usar down -v para esta prueba.
3. Aislamiento: docker compose ps no publica 5432 ni 9092 ni 8000. docker compose port db 5432 y docker compose port kafka 9092 deben carecer de binding. Una conexión localhost rechazada es evidencia complementaria; otro proceso del host podría ocupar ese puerto.
4. Caída: durante una secuencia de POST, usar docker compose kill -s SIGKILL api. Registrar códigos HTTP, errores, reintentos con la misma clave, reinicios y estados. Puede haber errores transitorios; no ocultarlos. No usar docker stop para probar reinicio automático.
5. Versión en memoria: en un checkout separado de la versión original, ejecutar dos uvicorn en puertos distintos, crear en uno y consultar en el otro. Registrar el 404 y la pérdida después de reiniciar. Esta prueba sigue pendiente: el análisis del código no sustituye una ejecución.

## Defensa

Arranque desde clon limpio: bash scripts/iniciar.sh. Cambio de puerto: HTTP_PORT en .env y volver a arrancar. Escala: docker compose up -d --scale api=3; el proxy resuelve el DNS del servicio periódicamente. Ambos integrantes deben entender el bloqueo de idempotencia en PostgreSQL, el outbox, los grupos y particiones Kafka y la diferencia entre down y down -v.

El historial de commits de ambos integrantes y la prueba en una segunda máquina deben hacerlos realmente los integrantes. No se fabrican autores ni evidencias.
