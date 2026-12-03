# TG Parser — Dagster collector

Серверный сборщик исходных Telegram-комментариев. Один asset
`telegram_comments` обновляет данные по уже собранным профилям
(`users.profile_collected_at IS NOT NULL`) и списку каналов из `channels.json`.
Новые профили и каналы автоматически не добавляются.

Сообщения записываются в существующий PostgreSQL; уникальность определяется
парой `channel_id, tg_message_id`. Старые сообщения и производные таблицы
не удаляются. Старый FastAPI, React, Android и аналитические модули
не запускаются и не устанавливаются в новом серверном образе.
Код прежней версии оставлен в репозитории для безопасного перехода.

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

Dagster UI доступен только на loopback. Для удалённого доступа:
```bash
ssh -L 3000:127.0.0.1:3000 user@SERVER
```
Откройте http://localhost:3000. Не публикуйте UI без аутентификации.
В Dagster выберите asset `telegram_comments` и нажмите Materialize,
либо дождитесь расписания: ежедневно в 03:00 Asia/Almaty.
Расписание можно выключить в UI. Один запуск одновременно;
блокировка файла защищает Telegram-сессию.

## Поведение

Сборщик один раз обходит каждый настроенный discussion-чат, сохраняя только
текстовые комментарии ранее собранных профилей. Курсор последнего полностью
обработанного сообщения хранится в той же PostgreSQL (collection_cursors).
Последующие запуски читают только сообщения новее курсора, включая новые
ответы к старым публикациям. При изменении состава профилей история
перечитывается для полноты; первый проход также может быть долгим.
Запись идёт пакетами, дубликаты исключаются существующим ограничением.
При неполном проходе asset завершится ошибкой, записанные данные остаются,
курсор неудачного канала не продвигается. В metadata материализации доступны
суммарные и поканальные показатели.
Ошибки авторизации требуют восстановления сессии. Не обходите ограничения
Telegram и не используйте один файл сессии на нескольких серверах.

На свежей базе без переноса профилей сбор ничего не скачает; используйте
backup прежнего PostgreSQL. Список каналов на сервере сохраняется в
`/app/data/channels.json` (при первом старте копируется из репозитория).
История запусков Dagster находится в `/app/data/dagster`.

## Проверка

```bash
pip install -r requirements.collector.txt pytest
python -m pytest -q tests/test_dagster_pipeline.py
```

Предыдущая документация и аналитические эксперименты остались в истории Git.
