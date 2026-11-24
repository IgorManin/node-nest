# Messenger

Учебный проект мессенджера на Node.js (ESM) и TypeScript. Стек: Prisma 7, PostgreSQL 16, Redis, native MongoDB driver и Docker Compose.

PostgreSQL — основное постоянное хранилище, Redis — временное и быстро меняющееся состояние, MongoDB — события и аналитика.

## Запуск

```bash
docker compose up -d --build
curl --fail http://localhost:3000/health
```

Compose применяет миграции и запускает API, Publisher, Analytics и Notifications.
Для локального запуска достаточно Docker с Compose. Инструкции по запуску
воркеров на хосте и переходу существующего Kafka-топика описаны в документации
задания №10. Replay аналитики за последние 14 дней читает исходные события
из PostgreSQL Outbox; Kafka сохраняет 7 дней. Команды, требования к хранению
и границы проверки описаны в [разделе Replay](docs/task-10-README.md#replay-analytics-за-выбранный-период).

## Задания

Каждое задание описано в `docs/task-N-README.md`.

1. [Схема, чаты и участники](docs/task-1-README.md)
2. [Реакции и вложения к сообщениям (JSONB и NULL)](docs/task-2-README.md)
3. [Поиск по сообщениям: индексы и EXPLAIN](docs/task-3-README.md)
4. [N+1, список чатов и LEFT JOIN](docs/task-4-README.md)
5. [Аналитика чатов: подзапросы, CTE и LATERAL](docs/task-5-README.md)
6. [Продвинутые индексы PostgreSQL](docs/task-6-README.md)
7. [Транзакции, изоляция и дедлоки](docs/task-7-README.md)
8. [Горячие данные и realtime через Redis](docs/task-8-README.md)
9. [MongoDB и polyglot persistence](docs/task-9-README.md)
10. [Transactional Outbox, Kafka и запуск системы](docs/task-10-README.md)
