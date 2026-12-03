# TG Parser — Dagster collector

Серверный сборщик сообщений Telegram. Один asset `telegram_messages`
обходит все каналы из `channels.json` и их привязанные обсуждения.
Не требуется список пользователей: сохраняются сообщения любых авторов,
а выборки по автору выполняются после сбора.

Одна PostgreSQL. Новая таблица `raw_telegram_messages` содержит публикации,
комментарии, сообщения без текста и служебные записи, доступные через API.
Ключ — пара `chat_id, message_id`; ID пользователей и чатов, текст/подпись,
дата, ссылка на родительское сообщение и тип медиа хранятся отдельно.
Бинарные файлы вложений не скачиваются. Старые таблицы профилей, чанков, эмбеддингов и аналитики удаляются миграцией 0008. Старые данные не переносятся. До обновления обязательна резервная копия.
FastAPI, React, Android и аналитика не запускаются.

## Запуск на сервере

Используется прежнее имя Compose-проекта `telegram-comments-prod` и прежние
тома `postgres-data`, `app-data`. Сделайте резервную копию до обновления.
В `.env` задайте `API_ID`, `API_HASH`, `POSTGRES_PASSWORD` (прежний пароль
при наличии базы), при необходимости `POSTGRES_USER`, `POSTGRES_DB`,
`DAGSTER_PORT` (по умолчанию 3000).
Для старой базы не меняйте значения PostgreSQL.

```bash
docker compose -f docker-compose.prod.yml build dagster-webserver
docker compose -f docker-compose.prod.yml up -d --wait postgres
# Остановите старый web-контейнер, если он запущен, до работы с сессией.
docker compose -f docker-compose.prod.yml run --rm migrate
# Только если Telegram-сессия ещё не создана:
docker compose -f docker-compose.prod.yml run --rm migrate python -m scripts.login
docker compose -f docker-compose.prod.yml up -d --remove-orphans dagster-webserver dagster-daemon
```

Вместо ручного обновления на существующем сервере используйте
`deploy/deploy.sh`: он сохраняет backup, обновляет ветку, собирает образ,
останавливает старый web и запускает Dagster.

Для первого перехода с очисткой старой базы, после проверки CI и слияния PR:
```bash
cd /root/telegram-comments
git fetch origin main
git checkout main
git pull --ff-only origin main
RESET_DATABASE=1 FIRST_RUN=1 bash deploy/deploy.sh
```
Флаг RESET_DATABASE=1 удаляет и пересоздаёт только базу приложения, после
проверки резервной копии. Не используйте его при обычных обновлениях.
Том app-data с Telegram-сессией и списком каналов не удаляется.
FIRST_RUN=1 выполняет первую материализацию до запуска daemon.
Обычное обновление: bash deploy/deploy.sh (без флагов).
Обе команды Compose используют одну конфигурацию: docker-compose.yml
указывает на docker-compose.prod.yml. Старый код удалён из рабочего дерева и доступен в истории Git.

Dagster UI доступен только на loopback. Для удалённого доступа:
```bash
ssh -L 3000:127.0.0.1:3000 user@SERVER
```
Откройте http://localhost:3000. Не публикуйте UI без аутентификации.
В Dagster выберите asset `telegram_messages` и нажмите Materialize,
либо дождитесь расписания: ежедневно в 03:00 Asia/Almaty.
Расписание можно выключить в UI. Один запуск одновременно;
блокировка файла защищает Telegram-сессию.

## Поведение

Первый проход читает всю доступную историю каждого чата.
Последующие запуски читают только сообщения новее отдельного курсора каждого
чата (`raw_collection_cursors`). При сбое курсор не продвигается, уже
записанные пакеты сохраняются; повторный запуск не создаёт дубликатов.
Суммарные и поканальные метрики доступны в Dagster.
Правки и удаления старых сообщений не синхронизируются.
Не обходите ограничения Telegram и не используйте один файл сессии на нескольких серверах.
Список каналов сохраняется в `/app/data/channels.json`.
История запусков Dagster находится в `/app/data/dagster`.

## Проверка

```bash
pip install -r requirements.txt pytest
python -m pytest -q collector_tests/test_dagster_pipeline.py
```

Исторические миграции сохранены для совместимости. Миграция 0008 необратима без резервной копии. Предыдущая документация и аналитические эксперименты остались в истории Git.
