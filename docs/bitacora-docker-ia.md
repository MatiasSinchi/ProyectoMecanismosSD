# Bitácora de uso de IA — Dockerización

Consultas hechas a herramientas de IA durante la práctica de contenedores, qué respondió la herramienta y qué hicimos con esa respuesta.

| Fecha | Integrante | Consulta | Respuesta de la herramienta | Qué hicimos |
|-------|------------|----------|-----------------------------|-------------|
| 2026-11-29 | Alex Paucar | ¿Qué pide la guía de Dockerización y qué partes del sistema afecta? | Resumen de los requisitos: Compose completo, réplicas REST detrás de un proxy, persistencia en base de datos, redes aisladas y documentación | Usamos el resumen como lista de verificación de requisitos |
| 2026-11-29 | Alex Paucar | ¿Qué hay que cambiar del CampusBite entregado para poder escalar la API? | Detectó REST y Kafka, el estado en memoria de `main.py` y que solo el broker corría en un contenedor | Confirmamos que se conservan los dos mecanismos según la autorización del docente; el estado se movió a PostgreSQL en `deploy/api.py` |
| 2026-11-29 | Alex Paucar | ¿Cómo estructurar el despliegue: Dockerfile, Compose, persistencia de pedidos y publicación a Kafka? | Propuesta de Dockerfile por etapas (un target por servicio), Compose con healthchecks, API con PostgreSQL y outbox, y borradores de ADR | Revisamos la propuesta, la ejecutamos y registramos las evidencias en `docs/evidencias/`. Los ADR se revisaron y aceptaron en equipo |
| 2026-11-29 | Alex Paucar | ¿Un contenedor detenido sigue ocupando su puerto publicado? | Primero respondió que sí | **Error de la IA:** un contenedor detenido no mantiene el binding del puerto. Quedó corregido en la documentación |
| 2026-11-29 | Alex Paucar | ¿Reiniciar un contenedor borra sus datos? | Reiniciar no borra la capa de escritura; eliminar y recrear el contenedor sí, salvo lo que esté en un volumen | Por eso los pedidos y Kafka usan los volúmenes `datos_pg` y `datos_kafka`; la prueba de persistencia usa `down` y no `down -v` |
| 2026-11-30 | Matias Sinchi | ¿El despliegue cumple todos los requisitos de la guía? | Encontró que existía un `docker-compose.override.yml` aparte (la guía pide un solo archivo), textos de borrador en la documentación y evidencias pendientes | Unimos el servicio `kafka-permisos` al `docker-compose.yml` y limpiamos la documentación |
| 2026-11-30 | Matias Sinchi | ¿Cómo demostrar qué pasa al escalar la API cuando los pedidos siguen en memoria? | Propuso levantar dos réplicas de `main:app` en la red interna con la misma imagen, crear un pedido en una, consultarlo en la otra, reintentar con la misma clave y reiniciar | Ejecutamos `scripts/prueba-memoria.sh` y guardamos la salida en `docs/evidencias/api-en-memoria.txt`. Resultado inesperado: el pedido nunca llegó a `LISTO` porque el consumidor de `main.py` tiene `localhost:9092` fijo |
| 2026-11-30 | Matias Sinchi | ¿Cómo probar la caída de una réplica mientras se crean pedidos y la persistencia tras `down`? | Propuso los scripts `prueba-caida.sh` y `prueba-persistencia.sh` y explicó que `docker kill` cuenta como parada manual y `restart: unless-stopped` no la recupera | Ejecutamos ambas pruebas y guardamos las salidas en `docs/evidencias/`. Añadimos una segunda fase en la que el proceso muere sin pasar por Docker para comprobar el reinicio automático |
| 2026-11-30 | Matias Sinchi | ¿Por qué `docker compose` no funciona en mi Mac con Colima? | Explicó que Compose está instalado como binario `docker-compose` y no como plugin de la CLI de Docker | **No aplicaba directamente:** la guía y el script asumen Docker Desktop. Documentamos en el README cómo registrar el plugin para que `bash scripts/iniciar.sh` funcione también con Colima |

## Casos en que la IA se equivocó o no aplicaba

- Afirmó que un contenedor detenido seguía ocupando el puerto publicado; es incorrecto.
- Los ADR que propuso eran borradores genéricos: el equipo los revisó y los relacionó con los requisitos de `docs/arquitectura.md` antes de aceptarlos.
- Sus instrucciones asumían Docker Desktop; en una de las máquinas del equipo se usa Colima y hubo que adaptar la configuración.
