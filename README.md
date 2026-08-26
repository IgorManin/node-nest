# Messenger

Учебный проект мессенджера. Стек: Node.js (ESM) + Prisma 7 + PostgreSQL 16.

## Запуск

```bash
docker compose up -d       # поднять PostgreSQL в контейнере
npx prisma migrate dev     # применить миграции (создать/обновить таблицы)
npx prisma db seed         # наполнить базу тестовыми данными
```

## Задания

Каждое задание описано в `docs/task-N-README.md`.

1. [Схема мессенджера, чаты и участники](docs/task-1-README.md)
2. [Реакции и вложения к сообщениям (JSONB и NULL)](docs/task-2-README.md)
3. [Поиск по сообщениям — индексы и EXPLAIN](docs/task-3-README.md)
4. [Список чатов и непрочитанное — N+1 и LEFT JOIN](docs/task-4-README.md)
5. [Аналитика чатов — подзапросы, CTE и LATERAL](docs/task-5-README.md)
6. TODO
7. TODO
8. TODO
9. TODO
