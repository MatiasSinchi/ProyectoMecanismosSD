# Validación realizada el 29 de noviembre de 2026

- Construcción de imágenes API, Cocina, Caja y Ventas: completada en el entorno de asistencia.
- Para instalar dependencias se montó temporalmente el certificado CA del proxy del entorno como secreto de BuildKit. Este certificado y el override local no forman parte de la entrega. El Dockerfile permite ese secreto opcional y funciona sin él en redes normales.
- `docker compose config -q`: correcto con configuración local generada.
- `python3 -m compileall -q deploy scripts`: correcto.
- Prueba de arranque integral: NO completada. Docker devolvió `no space left on device` creando el contenedor de inicialización de Kafka. No se ha demostrado aquí el flujo HTTP/Kafka/PostgreSQL, ni la recuperación ni persistencia del CampusBite modificado.
- Se retiraron los contenedores de prueba. No se incluyó `.env` en el ZIP.

El equipo debe ejecutar las pruebas de docs/entrega-docker.md, guardar resultados reales, revisar los ADR propuestos y realizar commits auténticos de ambos integrantes antes de entregar. Las evidencias antiguas corresponden al sistema anterior y no prueban el despliegue nuevo.
