# Messenger

Учебный проект мессенджера на Node.js (ESM) и TypeScript. Стек: Prisma 7, PostgreSQL 16, Redis, native MongoDB driver и Docker Compose.

PostgreSQL — основное постоянное хранилище, Redis — временное и быстро меняющееся состояние, MongoDB — события и аналитика.

## Запуск

```bash
docker compose up -d    # поднять PostgreSQL, Redis и MongoDB
npx prisma migrate dev  # применить миграции PostgreSQL
npx prisma db seed      # наполнить PostgreSQL тестовыми данными
```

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
