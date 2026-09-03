# Задание 3 — поиск по сообщениям: индексы и EXPLAIN

## Задание

На таблице `Message`, наполненной 50 000 сообщениями, сравнить план и время
выполнения поиска по подстроке (`ILIKE '%...%'`) до и после добавления
B-tree индексов на `chatId`/`createdAt`, добавить полнотекстовый поиск через
`tsvector` + GIN-индекс и сравнить план/время с ним.

Данные: [scripts/shared/seed-messages.ts](../scripts/shared/seed-messages.ts) — 15 чатов
(часть — из заданий 1-2, часть создана дозаполнением), 50 000 сообщений,
случайные `chatId`/`senderId`/`createdAt` (разброс за последний год), текст —
случайные русские предложения по шаблону "Открывашка, глагол объект хвост.".

Запросы: [scripts/task-3/explain-search.ts](../scripts/task-3/explain-search.ts) (ILIKE),
[scripts/task-3/fulltext-search.ts](../scripts/task-3/fulltext-search.ts) (tsvector/GIN).

## 1. EXPLAIN ANALYZE до индексов (ILIKE по подстроке)

Запрос:

```sql
EXPLAIN ANALYZE
SELECT id, "chatId", "senderId", text, "createdAt"
FROM "Message"
WHERE "chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7' AND text ILIKE '%задачу%'
```

Реальный вывод (только `id`/`text`/`createdAt` на таблице, без индексов
кроме первичного ключа):

```
Seq Scan on "Message"  (cost=0.00..2092.22 rows=34 width=184) (actual time=0.097..44.456 rows=159 loops=1)
  Filter: ((text ~~* '%задачу%'::text) AND ("chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7'::text))
  Rows Removed by Filter: 49856
Planning Time: 0.526 ms
Execution Time: 44.480 ms
```

**Seq Scan** — Postgres читает все 50 015 строк таблицы подряд, для каждой
проверяет оба условия как `Filter` (не как индексное условие), отбрасывает
49 856 неподходящих. `cost=0.00..2092.22` — оценка планировщика, `actual
time=...44.456` — реальное время сканирования. `Execution Time: 44.480 ms`.

## 2. Какие индексы добавлены и зачем каждый

Миграция: [prisma/migrations/20260723091142_add_message_indexes](../prisma/migrations/20260723091142_add_message_indexes/migration.sql).

- **`@@index([chatId])`** → `CREATE INDEX "Message_chatId_idx" ON "Message"("chatId")`.
  Почти все запросы к сообщениям идут в разрезе одного чата
  (`WHERE "chatId" = ...`) — обычный B-tree индекс по равенству резко
  сокращает число строк, которые вообще нужно проверять дальше.
- **`@@index([createdAt])`** → `CREATE INDEX "Message_createdAt_idx" ON "Message"("createdAt")`.
  Нужен для сортировки/пагинации ленты сообщений по времени и для выборок
  "сообщения за период" — B-tree отлично подходит для диапазонных условий
  (`>`, `<`, `BETWEEN`) и `ORDER BY`.
- **`message_text_gin_idx`** → `CREATE INDEX message_text_gin_idx ON "Message" USING GIN (to_tsvector('russian', text))`.
  Функциональный GIN-индекс по результату `to_tsvector` — именно он
  поддерживает полнотекстовый оператор `@@`. Добавлен вручную в тот же файл
  миграции, так как Prisma Schema Language не умеет описывать индексы по
  выражению (`to_tsvector(...)`), а только по колонкам.

> Примечание: в задании индекс просился как `CREATE INDEX ... ON messages
USING GIN (...)` (по имени таблицы в нижнем регистре). Реальная таблица в
> этом проекте называется `"Message"` (так Prisma по умолчанию мапит имя
> модели) — SQL адаптирован под фактическое имя, чтобы не переименовывать
> существующую таблицу и не ломать задания 1-2.

## 3. EXPLAIN ANALYZE после B-tree индексов на тот же ILIKE-запрос

```
Bitmap Heap Scan on "Message"  (cost=40.96..1432.28 rows=34 width=184) (actual time=0.314..7.563 rows=159 loops=1)
  Recheck Cond: ("chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7'::text)
  Filter: (text ~~* '%задачу%'::text)
  Rows Removed by Filter: 3184
  Heap Blocks: exact=1240
  ->  Bitmap Index Scan on "Message_chatId_idx"  (cost=0.00..40.95 rows=3288 width=0) (actual time=0.199..0.199 rows=3343 loops=1)
        Index Cond: ("chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7'::text)
Planning Time: 0.372 ms
Execution Time: 7.616 ms
```

Индекс `Message_chatId_idx` **используется** — план сменился с `Seq Scan` на
`Bitmap Index Scan` + `Bitmap Heap Scan`: сначала по индексу находятся все
3343 строки этого чата (`Index Cond: "chatId" = ...`), и только среди них
построчно проверяется `text ILIKE '%задачу%'` — но уже как `Filter`, а не
`Index Cond`. Время упало с 44.48 мс до 7.62 мс — почти в 6 раз, но не за
счёт поиска по тексту, а исключительно за счёт того, что не нужно читать
все 50 015 строк таблицы, достаточно 3343 строк одного чата. GIN-индекс по
tsvector в этом плане вообще не участвует — планировщик его даже не
рассматривает для `ILIKE`.

## 4. EXPLAIN ANALYZE на полнотекстовый запрос (GIN)

```sql
EXPLAIN ANALYZE
SELECT id, "chatId", "senderId", text, "createdAt"
FROM "Message"
WHERE "chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7'
  AND to_tsvector('russian', text) @@ to_tsquery('russian', 'задачу')
```

```
Bitmap Heap Scan on "Message"  (cost=51.00..113.99 rows=16 width=184) (actual time=1.601..1.934 rows=159 loops=1)
  Recheck Cond: ((to_tsvector('russian'::regconfig, text) @@ '''задач'''::tsquery) AND ("chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7'::text))
  Heap Blocks: exact=150
  ->  BitmapAnd  (cost=51.00..51.00 rows=16 width=0) (actual time=1.566..1.566 rows=0 loops=1)
        ->  Bitmap Index Scan on message_text_gin_idx  (cost=0.00..9.79 rows=250 width=0) (actual time=1.342..1.342 rows=2526 loops=1)
              Index Cond: (to_tsvector('russian'::regconfig, text) @@ '''задач'''::tsquery)
        ->  Bitmap Index Scan on "Message_chatId_idx"  (cost=0.00..40.95 rows=3288 width=0) (actual time=0.185..0.185 rows=3343 loops=1)
              Index Cond: ("chatId" = '75a417b0-e79c-4857-b4da-c276f19e25a7'::text)
Planning Time: 2.461 ms
Execution Time: 1.985 ms
```

Планировщик использовал **оба** индекса сразу через `BitmapAnd`: отдельно
по `message_text_gin_idx` нашёл строки, у которых tsvector текста матчит
`to_tsquery('задачу')` (в реальности сравнивается с лексемой `'задач'` —
`russian`-словарь стеммирует "задачу" → "задач"), отдельно по
`Message_chatId_idx` — строки нужного чата, пересёк битовые карты и прочитал
только 150 блоков кучи. `Execution Time: 1.985 ms` — быстрее, чем `Seq Scan`
(44.48 мс, ускорение ~×22), и быстрее, чем ILIKE с одними только B-tree
индексами (7.616 мс, ускорение ~×4), при этом здесь `text`-условие — это
`Index Cond`, а не построчный `Filter`.

## Вывод

`ILIKE '%подстрока%'` не может использовать обычный B-tree индекс, потому
что B-tree хранит значения в отсортированном виде и умеет быстро находить
диапазон/точное совпадение по **началу** значения (как обычный поиск в
телефонной книге по первым буквам). Шаблон с ведущим `%` означает "подстрока
может быть где угодно внутри текста" — для такого условия нет способа
сузить диапазон в отсортированном дереве, единственный вариант — проверить
каждую строку целиком, то есть `Seq Scan`/построчный `Filter`. B-tree индекс
на `chatId` в наших планах ускоряет запрос не потому, что помогает искать
подстроку, а потому что резко уменьшает количество строк, которые вообще
надо проверять по тексту.

Чтобы искать текст быстро и не построчно, нужна другая структура данных:
`GIN`-индекс поверх `tsvector`. `to_tsvector('russian', text)` разбирает
текст на нормализованные лексемы (леммы/стеммы слов, без стоп-слов), а GIN
(Generalized Inverted Index) — это, по сути, "словарь → список документов",
инвертированный индекс: для каждой лексемы хранится список строк, где она
встречается. Поиск `@@ to_tsquery(...)` превращается в быстрый lookup
нужных лексем в этом словаре вместо построчного сканирования текста, поэтому
он масштабируется на больших объёмах так же, как обычный индекс — в отличие
от `ILIKE`, время которого линейно растёт с размером таблицы.
