#!/usr/bin/env bash
set -euo pipefail
APP_DIR="${APP_DIR:-/root/telegram-comments}"
BRANCH="${BRANCH:-main}"
RESET_DATABASE="${RESET_DATABASE:-0}"
FIRST_RUN="${FIRST_RUN:-0}"
cd "$APP_DIR"
COMPOSE=(docker compose -f docker-compose.prod.yml)
PG=telegram-comments-prod-postgres-1
OLD_WEB=telegram-comments-prod-web-1
[[ "$RESET_DATABASE" =~ ^[01]$ && "$FIRST_RUN" =~ ^[01]$ ]] || { echo "Flags must be 0 or 1"; exit 1; }
[ -z "$(git status --porcelain --untracked-files=no)" ] || { echo "Dirty working tree"; exit 1; }
[ -f .env ] || { echo "Missing .env"; exit 1; }
git fetch origin "$BRANCH"
git checkout "$BRANCH"
git pull --ff-only origin "$BRANCH"
"${COMPOSE[@]}" config --quiet
"${COMPOSE[@]}" build dagster-webserver
"${COMPOSE[@]}" up -d --wait postgres
if docker inspect "$OLD_WEB" >/dev/null 2>&1; then
  docker stop "$OLD_WEB"
fi
"${COMPOSE[@]}" stop dagster-daemon dagster-webserver
# The Telegram session and channels live in app-data; never remove that volume.
# Backup and verify the archive before any database reset.
mkdir -p backups
umask 077
BACKUP="backups/telegram_comments-$(date +%F-%H%M%S)-pre-deploy.dump"
docker exec "$PG" sh -c 'pg_dump -U "$POSTGRES_USER" -Fc "$POSTGRES_DB"' </dev/null > "$BACKUP"
[ -s "$BACKUP" ] || { echo "Empty database backup"; exit 1; }
docker exec -i "$PG" pg_restore --list < "$BACKUP" >/dev/null
echo "Backup: $BACKUP"
if [ "$RESET_DATABASE" = 1 ]; then
  docker exec "$PG" sh -eu -c '
    case "$POSTGRES_DB" in ""|postgres|template0|template1) echo "Refusing to reset system database"; exit 1;; esac
    dropdb --force -U "$POSTGRES_USER" --maintenance-db=postgres -- "$POSTGRES_DB"
    createdb -U "$POSTGRES_USER" --maintenance-db=postgres -- "$POSTGRES_DB"
  '
fi
"${COMPOSE[@]}" run --rm --no-deps migrate
"${COMPOSE[@]}" up -d --remove-orphans --wait dagster-webserver
# Keep the scheduler stopped during the initial explicit run.
RESULT=0
if [ "$FIRST_RUN" = 1 ]; then
  "${COMPOSE[@]}" exec -T dagster-webserver dagster job execute -f /app/dagster_pipeline.py -j collect_telegram_messages || RESULT=$?
fi
# The daemon has no healthcheck, and compose refuses --wait for it:
# check instead that it is still running a few seconds after the start.
"${COMPOSE[@]}" up -d dagster-daemon
sleep 10
[ -n "$("${COMPOSE[@]}" ps --status running -q dagster-daemon)" ] || { echo "dagster-daemon is not running"; "${COMPOSE[@]}" logs --tail 50 dagster-daemon; exit 1; }
"${COMPOSE[@]}" ps
exit "$RESULT"
