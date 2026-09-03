# Задание 9. MongoDB и polyglot persistence

## Архитектура

PostgreSQL остаётся source of truth для `User`, `Chat`, `ChatMember`, `Message` и `Reaction`. Redis обслуживает быстро меняющиеся или производные данные: presence, unread, recent chats, typing, cache и Pub/Sub. MongoDB хранит append-oriented аналитические события в `events`.

Events подходят MongoDB из-за различающейся формы `meta`, высокой частоты записи и последующей агрегации. Для событий не требуются FK и межтабличные транзакции PostgreSQL. MongoDB имеет гибкую document schema, но допустимые формы документов явно типизированы в TypeScript.

`Message` остаётся в PostgreSQL: он связан с `Chat` и `User`, `Reaction` связан с `Message`, а membership защищён FK и составным ключом. В task 7 `sendMessage` атомарно выполняет `INSERT Message`, `UPDATE Chat.lastMessageAt` и `UPDATE ChatMember.unreadCount`. Перенос Message в Mongo усложнил бы поддержание этих инвариантов и лишил бы проект естественной реляционной целостности.

## PostgreSQL vs Redis vs MongoDB

PostgreSQL даёт строгую схему, FK, ACID-транзакции и согласованную доменную модель. Redis оптимален для TTL, кэшей, счётчиков, sorted sets и realtime-координации; его состояние можно восстановить или оно быстро устаревает. MongoDB даёт BSON-документы с гибкой схемой и aggregation pipeline, удобные для event log и аналитических чтений. Это не утверждение о «быстрейшей базе вообще»: сравнивается характер нагрузки. PostgreSQL масштабирует запись через транзакционную модель и индексы, MongoDB — через документную запись и горизонтальное масштабирование при подходящем ключе, Redis — через оперативную память и распределение ключей.

## Polyglot persistence

Polyglot persistence — осознанное использование нескольких типов хранилищ, когда части системы имеют разные требования. В этом мессенджере PostgreSQL хранит истину, Redis обеспечивает скорость и временную координацию, MongoDB принимает гибкие события для аналитики. Это не использование баз «потому что модно», а разделение по требованиям к целостности, TTL, записи и аналитике.

## Event model

Каждый документ имеет `type`, `userId`, `chatId`, обязательный `messageId`, BSON `createdAt` и собственную форму `meta`: `message.sent` — `textLength` и `attachmentCount`; `message.delivered` — `deliveredToUserId` и `deliveryMethod`; `message.read` — `readByUserId` и `source`; `reaction` — `emoji`, `action` и необязательный `reactionId`.

## Aggregation pipeline

`message.sent` события проходят `$match` по периоду, `$group` по `userId` и UTC-дню, затем `$sort`. Top-5 использует `$match` за последние семь дней, `$group` по `chatId`, `$sort` по количеству и `$limit: 5`. Для latency sent-события используют `$lookup` в `events` по `messageId` с фильтром `message.read`, сортировкой по `createdAt` и `$limit: 1`; затем `$unwind`, `$set` с разностью дат, фильтр отрицательных значений и `$group` по чату.

`$match` похож на `WHERE`, `$group` — на `GROUP BY`, `$lookup` — на `JOIN`, `$sort` — на `ORDER BY`, `$project`/`$set` — на вычисляемый `SELECT`. Pipeline последовательно преобразует документы. SQL window functions лучше выражают ранжирование, соседние строки и running totals; aggregation не является заменой всех оконных функций.

У sent без read нет пары, поэтому они не участвуют в среднем. При нескольких read берётся первое. Отрицательная latency отбрасывается. `averageLatencyMs` — среднее только по валидным paired messages.

## Индексы

Создаются идемпотентно `{ type: 1, createdAt: 1 }` для периодических `$match` и `{ type: 1, messageId: 1, createdAt: 1 }` для read lookup, выбора первого чтения и сортировки по времени.

## Запуск

```bash
docker compose up -d mongo
npm run task9:setup
npm run task9:events
npm run task9:analytics
```

Setup использует стабильные `task9-*` IDs, контролируемые UTC timestamps и удаляет только документы с task 9 marker. MongoDB не является источником истины реальных Message entities.

PostgreSQL хранит согласованную доменную модель и является source of truth. Redis обслуживает временное и быстро меняющееся состояние. MongoDB хранит поток аналитических событий с гибкой структурой. Redis и MongoDB не заменяют PostgreSQL для сообщений, участников и других данных, требующих строгой целостности.
