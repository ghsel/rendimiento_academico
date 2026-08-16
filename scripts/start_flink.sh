#!/usr/bin/env bash
set -euo pipefail

echo "Construyendo imagen de Flink..."
docker compose build flink-jobmanager flink-taskmanager

echo "Levantando infraestructura..."
docker compose up -d postgres kafka flink-jobmanager flink-taskmanager api

echo "Creando topics..."
bash scripts/create_topics.sh

echo "Enviando Job de Flink..."
bash flink-app/job-controller.sh

echo "Flink disponible en http://localhost:${FLINK_UI_PORT:-8081}"
echo "API disponible en http://localhost:${API_PORT:-8000}"
