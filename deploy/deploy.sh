#!/usr/bin/env bash
set -euo pipefail
APP_DIR="${APP_DIR:-/root/telegram-comments}"
BRANCH="${BRANCH:-main}"
cd "$APP_DIR"
COMPOSE=(docker compose -f docker-compose.prod.yml)
PG=telegram-comments-prod-postgres-1
OLD_WEB=telegram-comments-prod-web-1
[ -z "$(git status --porcelain --untracked-files=no)" ] || { echo "Dirty working tree"; exit 1; }
[ -f .env ] || { echo "Missing .env"; exit 1; }
if docker inspect "$PG" >/dev/null 2>&1; then
  mkdir -p backups
  umask 077
  BACKUP="backups/telegram_comments-$(date +%F-%H%M%S)-pre-deploy.dump"
  docker exec "$PG" sh -c 'pg_dump -U "$POSTGRES_USER" -Fc "$POSTGRES_DB"' </dev/null > "$BACKUP"
  [ -s "$BACKUP" ] || { echo "Empty database backup"; exit 1; }
fi
git fetch origin "$BRANCH"
git checkout "$BRANCH"
git pull --ff-only origin "$BRANCH"
"${COMPOSE[@]}" build dagster-webserver
"${COMPOSE[@]}" up -d --wait postgres
# Stop the old app and current collector before sharing the Telegram session.
if docker inspect "$OLD_WEB" >/dev/null 2>&1; then
  docker stop "$OLD_WEB"
fi
"${COMPOSE[@]}" stop dagster-daemon dagster-webserver
"${COMPOSE[@]}" run --rm migrate
"${COMPOSE[@]}" up -d --remove-orphans --wait dagster-webserver dagster-daemon
"${COMPOSE[@]}" ps
