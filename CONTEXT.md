# TG Parser

Серверный Dagster-пайплайн: одна PostgreSQL, один asset telegram_messages, запуск ежедневно в 03:00 Asia/Almaty. Настройки каналов: channels.json. Сборщик и курсоры находятся в parser/dagster_collector.py; схема в db/models.py; выкладка в deploy/deploy.sh. Старое приложение хранится в истории Git.