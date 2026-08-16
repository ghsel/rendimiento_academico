#!/usr/bin/env bash
set -euo pipefail

JOBMANAGER_CONTAINER="${JOBMANAGER_CONTAINER:-rendimiento_flink_jobmanager}"
JAR="/opt/flink/usrlib/rendimiento-academico-flink-1.0.0.jar"

echo "Esperando a Flink JobManager..."
until docker exec "$JOBMANAGER_CONTAINER" \
    curl -sf http://localhost:8081/overview >/dev/null 2>&1; do
    sleep 3
done

echo "Flink JobManager disponible."

# Evita lanzar dos veces el mismo job.
RUNNING=$(docker exec "$JOBMANAGER_CONTAINER" \
    /opt/flink/bin/flink list -r 2>/dev/null | grep -c "Analitica de desempeno academico" || true)

if [ "$RUNNING" -gt 0 ]; then
    echo "El job de analítica ya está en ejecución."
    exit 0
fi

docker exec "$JOBMANAGER_CONTAINER" \
    /opt/flink/bin/flink run -d \
    -c bo.edu.rendimiento.AcademicAnalyticsJob \
    "$JAR" \
    --kafka kafka:29092 \
    --input-topic academic-events \
    --results-topic academic-results \
    --alerts-topic student-alerts \
    --group-id flink-academic-analytics \
    --risk-threshold "${RISK_THRESHOLD:-60}"

echo "Job de Flink enviado correctamente."
