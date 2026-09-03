# Задание 6 — продвинутые индексы PostgreSQL

## Цель

Проверить partial index, covering index с `INCLUDE` и expression index через
`EXPLAIN (ANALYZE, BUFFERS)`. Все три индекса добавлены вручную в SQL Prisma-
миграции `20260826141000_task6_advanced_indexes`.

## Подготовка

```bash
npx prisma migrate dev
npx prisma generate
npm run task6:setup
npx tsx scripts/shared/seed-messages.ts
```

`seed-messages.ts` создаёт около 50 000 сообщений в 15 чатах. Каждое десятое
сообщение получает `isRead = false`, остальные — `true`. `task6:setup` создаёт
5 000 пользователей с уникальными username. Скрипт добавления сообщений, как и
в предыдущем задании, рассчитан на учебную базу и повторный запуск добавляет
новый набор сообщений.

`Message.isRead` — намеренно упрощённая модель задания. В production статус
прочтения обычно хранится отдельно для каждого участника; одного флага на
сообщении недостаточно. В проекте уже есть персональный `ChatMember.lastReadAt`,
но значение из другой таблицы нельзя использовать в partial predicate индекса
`Message`.

## 1. Partial index

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT "id", "chatId", "senderId", "text", "createdAt"
FROM "Message"
WHERE "chatId" = 'CHAT_ID' AND "isRead" = false
ORDER BY "createdAt" DESC;
```

До применения advanced-index миграции фактический план был `Bitmap Heap Scan`
через `Message_chatId_idx` с фильтром `NOT isRead`, 1 872 отброшенными строками
и временем 6.341 ms. Затем создаётся:

```sql
CREATE INDEX "Message_unread_by_chat_idx" ON "Message" ("chatId", "createdAt" DESC)
WHERE "isRead" = FALSE;
```

После миграции фактический план использовал `Bitmap Index Scan on
Message_unread_by_chat_idx`, затем `Bitmap Heap Scan`, 196 строк и время 1.451 ms.
В индекс попадают только строки с `isRead = false`, поэтому он меньше полного
индекса и применим только к совместимому условию запроса.

## 2. Covering index и INCLUDE

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT "id", "createdAt", "senderId"
FROM "Message"
WHERE "chatId" = 'CHAT_ID'
ORDER BY "createdAt" DESC, "id" DESC
LIMIT 50;
```

Индекс:

```sql
CREATE INDEX "Message_chat_created_covering_idx"
ON "Message" ("chatId", "createdAt" DESC, "id" DESC)
INCLUDE ("senderId");
```

`id` находится в ключевой части, поскольку участвует в сортировке. `senderId`
нужен только для результата и поэтому находится в `INCLUDE`.

Перед финальным планом:

```sql
VACUUM (ANALYZE) "Message";
```

До индекса планировал существующий `Message_chatId_idx` (обычный `Index Scan`),
а после `VACUUM` фактический план был:

```text
Index Only Scan using "Message_chat_created_covering_idx"
  Index Cond: ("chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7'::text)
  Heap Fetches: 0
Execution Time: 0.063 ms
```

Нужно
проверить `Index Only Scan`, `Heap Fetches`, отсутствие отдельного `Sort`,
buffers и execution time. `INCLUDE` не гарантирует ни `Index Only Scan`, ни
`Heap Fetches: 0`: PostgreSQL использует visibility map, а недавно изменённые
heap-страницы могут потребовать проверки.

## 3. Expression index

До индекса PostgreSQL выполнял `Seq Scan` по `User` (таблица была маленькой).
После добавления 5 000 пользователей фактический план стал:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT "id", "username", "email"
FROM "User"
WHERE lower("username") = lower('task6-user-05000');
```

Индекс:

```sql
CREATE INDEX "User_username_lower_idx" ON "User" (lower("username"));
```

После создания фактический план:

```text
Index Scan using "User_username_lower_idx" on "User"
  Index Cond: (lower(username) = 'task6-user-05000'::text)
  Buffers: shared hit=1 read=2
Execution Time: 0.033 ms
```

Обычный
уникальный индекс `User_username_key` индексирует исходный `username`, а не
результат `lower(username)`, поэтому напрямую это выражение не обслуживает.

## 4. Сравнение планов

Для честного сравнения запрос до и после должен быть одинаковым. Небольшие
таблицы могут давать `Seq Scan`, даже когда индекс существует: стоимость чтения
всей маленькой таблицы иногда ниже стоимости обращения к индексу. Основное
доказательство — большая таблица, селективный запрос и фактический план, а не
`SET enable_seqscan = off`.

Планы можно получить командой:

```bash
npm run task6:explain
```

Она выводит текущие планы; планы ДО нужно снять до применения миграции
advanced indexes и сохранить отдельно в этом README. `TASK6_CHAT_ID` позволяет
выбрать конкретный чат:

```bash
TASK6_CHAT_ID=... npm run task6:explain
```

## Вывод

Partial index сокращает индексируемое множество, covering index хранит все
необходимые для выборки значения, а expression index хранит результат функции
`lower`. Реальное решение PostgreSQL определяется статистикой, размером таблицы
и селективностью запроса, поэтому итоговые цифры и `Heap Fetches` следует брать
только из локального `EXPLAIN (ANALYZE, BUFFERS)`.
