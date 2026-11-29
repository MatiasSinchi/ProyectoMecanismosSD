# Bitácora de asistencia IA — Docker

Registro de esta conversación; revisar y completar con acciones reales del equipo.

| Consulta | Respuesta de la herramienta | Acción / validación |
|---|---|---|
| Interpretar guía Dockerización | Compose completo, réplicas REST, proxy, persistencia, redes y documentación | Equipo debe verificar cada requisito |
| Revisar ZIP CampusBite | Detectó REST y Kafka, estado en memoria y broker como único contenedor | Usuario aclaró autorización docente para dos mecanismos |
| Preparar despliegue urgente | Generó Dockerfile por etapas/servicios, Compose, API PostgreSQL/outbox y borradores ADR | Revisar decisiones, ejecutar pruebas y registrar resultados |
| Errores previos de asesoría | Se dijo que un contenedor detenido podía ocupar un puerto; es incorrecto: un contenedor detenido no mantiene el binding. Se sugirió borrar/recrear Flask por conflicto de nombre, que sí correspondía | Conservar esta corrección como caso de error IA |
| Advertencia de guía | Reiniciar no borra automáticamente la capa de escritura de un contenedor. El volumen permite conservar y volver a montar datos al eliminar/recrear | Se probó volumen en ejercicio anterior; repetir evidencia en CampusBite |

No se han fabricado commits de integrantes ni resultados de pruebas. Los ADR nuevos son propuestas de la herramienta; el equipo debe revisarlos y registrar su propia decisión y razones antes de marcarlos aceptados.
