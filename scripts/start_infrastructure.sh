#!/usr/bin/env bash
set -e
docker compose up -d
bash scripts/create_topics.sh
echo "Infraestructura lista."
