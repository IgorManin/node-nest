# Задание 4 — N+1, список чатов и LEFT JOIN

Задание реализовано в standalone-скриптах, без NestJS.

## Подготовка и запуск

```bash
npx prisma migrate dev
npx prisma generate
npm run task4:setup
npm run task4
```

`task4:setup` добавляет пользователя `task4-alice`, второго участника и 10
детерминированных чатов. В первых девяти чатах есть сообщения, десятый чат
остаётся пустым. В чётных чатах `lastReadAt` установлен после первого сообщения,
в нечётных он `NULL`. Сообщения `task4-alice` намеренно исключаются из unread.
Повторный запуск не создаёт новые task-4 чаты.

## N+1 на этом примере

Наивная версия получает участников, а затем для каждого чата выполняет запрос за
последним сообщением и запрос `COUNT` для unread. Теоретическая формула:

```text
1 запрос за ChatMember + N запросов за lastMessage + N запросов за unread = 1 + 2N
```

На Prisma 7.8.0 с текущим adapter запрос `chatMember.findMany` с вложенным
`chat` фактически выполняется двумя SQL-запросами: отдельно загружаются
`ChatMember` и `Chat`. Поэтому для 10 чатов фактический результат наивной версии
составляет 22 SQL-запроса: 2 + 2 × 10. В логах видны повторяющиеся запросы
`Message ... ORDER BY ... LIMIT 1` и `COUNT` с разными параметрами `chatId`.

## Optimized-версия

`getChatsOptimized` использует один `prisma.$queryRaw` с PostgreSQL
`LEFT JOIN LATERAL`: один lateral-подзапрос выбирает последнее сообщение,
другой считает unread. Фактический результат для 10 чатов:

```text
=== NAIVE ===
Chats: 10
Queries: 22

=== OPTIMIZED ===
Chats: 10
Queries: 1
Results match: true
```

Последнее сообщение выбирается через `ORDER BY createdAt DESC, id DESC LIMIT 1`.
Чат без сообщений сохраняется благодаря `LEFT JOIN`: его поля последнего
сообщения равны `NULL`, а `unreadCount` равен 0. При `INNER JOIN` или
`CROSS JOIN LATERAL` такой чат исчез бы из результата.

## `include` и SQL JOIN

В отдельном эксперименте проверен запрос Prisma с
`chat.messages.orderBy(createdAt desc).take(1)`. На установленной Prisma 7.8.0
и adapter PostgreSQL он фактически выполняет 3 SQL-запроса: `ChatMember`, затем
`Chat`, затем `Message` для набора чатов. Это наблюдение относится к текущей
конфигурации проекта; оно не означает, что `include` всегда делает отдельные
запросы или всегда превращается в SQL JOIN.

`include` — API Prisma для загрузки relations, а `JOIN` — конкретная SQL-операция.
Выбор стратегии определяется Prisma и её настройками relation loading. Для
учебного сравнения `$queryRaw` удобнее, потому что явно задаёт один SQL-запрос,
`LEFT JOIN LATERAL` и поведение для чатов без сообщений.

## Индексы

В проекте уже есть индексы `Message(chatId)` и `Message(createdAt)`. Задание не
добавляет автоматически индекс `Message(chatId, createdAt)`: это отдельная
оптимизация, которую следует подтвердить через `EXPLAIN ANALYZE` на реальном
объёме данных.
