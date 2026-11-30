#!/usr/bin/env bash
#
# Starts the QueueLens backend for local development.
# Loads .env (copied from .env.example) and maps docker-compose style variable
# names to the Spring Boot placeholders used by application.yml.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$REPO_ROOT/.env"

if [[ ! -f "$ENV_FILE" ]]; then
  echo ".env not found — copying .env.example (edit passwords as needed)."
  cp "$REPO_ROOT/.env.example" "$ENV_FILE"
fi

# Export KEY=VALUE lines (ignore comments/blank lines)
set -a
# shellcheck disable=SC1090
source <(grep -E '^[A-Z_]+=' "$ENV_FILE")
set +a

# docker-compose variable names -> Spring placeholders
export SPRING_DATASOURCE_URL="jdbc:postgresql://localhost:${POSTGRES_PORT:-5432}/${POSTGRES_DB:-queuelens}"
export SPRING_DATASOURCE_USERNAME="${POSTGRES_USER:-queuelens}"
export SPRING_DATASOURCE_PASSWORD="${POSTGRES_PASSWORD:-queuelens}"
export SPRING_RABBITMQ_USERNAME="${RABBITMQ_USER:-queuelens}"
export SPRING_RABBITMQ_PASSWORD="${RABBITMQ_PASSWORD:-queuelens}"
export SPRING_PROFILES_ACTIVE="${1:-dev}"

echo "Starting QueueLens backend (profile=$SPRING_PROFILES_ACTIVE)..."
echo "  DB  : $SPRING_DATASOURCE_URL"
cd "$REPO_ROOT/backend"
mvn -DskipTests spring-boot:run
