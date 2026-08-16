# Base de datos

PostgreSQL se inicializa mediante `init.sql`.

Tablas:

- students
- academic_events
- student_metrics
- student_alerts

Si modificas `init.sql` después de crear el volumen de PostgreSQL, elimina el
volumen y vuelve a levantar la infraestructura solo si no necesitas conservar
los datos:

```bash
docker compose down -v
docker compose up -d
```
