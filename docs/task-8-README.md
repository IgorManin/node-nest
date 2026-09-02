# Задание 8 — горячие данные и realtime через Redis

Redis используется для горячих, временных и производных данных. PostgreSQL остаётся источником истины для пользователей, чатов, membership и сообщений.

## Инфраструктура

Redis запускается через Docker Compose как `redis:7-alpine` на `localhost:6379`. Подключение задаётся `REDIS_URL=redis://localhost:6379`; в `src/redis/client.ts` есть такой же fallback. Клиент — `ioredis`.

```bash
docker compose up -d redis
npm run task8:redis
# Redis PING: PONG
```

## Presence — String + TTL

Ключ: `presence:{userId} = "1"`, TTL — 30 секунд. `heartbeat` выполняет `SET presence:{userId} 1 EX 30`, `isOnline` — `EXISTS`. `getOnlineMembers` получает IDs через PostgreSQL `ChatMember`, затем проверяет ключи через Redis pipeline. Membership остаётся в PostgreSQL как постоянная информация.

Presence не хранится в PostgreSQL: heartbeat частый, состояние быстро устаревает, а TTL автоматически переводит пользователя в offline без UPDATE и очистки.

## Unread — Hash

`unread:{userId}` содержит поля `chatId → count`. В `src/redis/unread.ts` реализованы `incrementUnread`, batch-`incrementUnreadForUsers`, `getUnread`, `getAllUnread` и `markAsRead`. Используются `HINCRBY`, `HGET`, `HGETALL` и `HDEL`.

Hash объединяет счётчики пользователя под одним ключом и поддерживает атомарный `HINCRBY`. В задании 7 уже существует PostgreSQL `ChatMember.unreadCount`; текущий task8 `sendMessage` увеличивает оба значения. Это учебная последовательность, а не рекомендуемая production-модель двух независимых источников. Возможны PostgreSQL source of truth с восстанавливаемым Redis cache или event/outbox synchronization.

## Recent chats — Sorted Set

`recent_chats:{userId}`: member — `chatId`, score — `message.createdAt.getTime()`. `src/redis/recent-chats.ts` использует `ZADD`, `ZREVRANGE` и pipeline batch update. Повторный `ZADD` обновляет score существующего chatId без дубля. Recent chats обновляются для всех участников, включая sender; unread sender не получает.

Sorted Set выполняет сортировку по timestamp внутри Redis, в отличие от Hash, для которого пришлось бы получать и сортировать все entries в Node.js.

## Typing — Set + TTL

`typing:{chatId}` — Set user IDs с TTL 4 секунды. `startTyping` выполняет `SADD`, затем `EXPIRE typing:{chatId} 4`; `stopTyping` — `SREM`; `getTypingUsers` — `SMEMBERS`.

TTL относится ко всему ключу, а не к отдельному пользователю. Поэтому `startTyping(userB)` продлевает жизнь Set и может оставить userA дольше ожидаемого. Более точная альтернатива — `typing:{chatId}:{userId}` с индивидуальным TTL, но текущая реализация намеренно соответствует условию задания.

Typing не хранится в PostgreSQL: оно часто меняется, живёт секунды и не имеет ценности после expiration.

## Cache-Aside истории

Ключ версии: `messages:version:{chatId}`. Ключ страницы: `messages:{chatId}:v{version}:limit:{limit}:offset:{offset}`. TTL — 60 секунд. `getMessages` использует offset pagination с defaults 50/0 и сортировку `createdAt DESC, id DESC`.

Flow: Redis GET; при hit — JSON.parse и return; при miss — PostgreSQL `Message.findMany`, затем Redis `SET key value EX 60`. Даты сериализуются как ISO-строки одинаково при hit и miss.

После нового сообщения или `editMessage` выполняется `INCR messages:version:{chatId}`. Старый ключ может жить до TTL, но новые запросы используют новый namespace. Это избавляет от `KEYS messages:{chatId}:*` и массового удаления. Ошибка GET допускает PostgreSQL fallback; ошибка SET/invalidation не откатывает PostgreSQL.

### Cache-Aside, Write-Through и Write-Behind

| Стратегия     | Схема                            | Особенность                                                       |
| ------------- | -------------------------------- | ----------------------------------------------------------------- |
| Cache-Aside   | cache miss → DB → cache          | приложению принадлежит управление cache; используется для истории |
| Write-Through | cache layer → persistent storage | cache сразу актуален, но write path сложнее                       |
| Write-Behind  | cache → асинхронная запись в DB  | быстрые writes, но риск потери данных                             |

Cache-Aside выбран, потому что PostgreSQL остаётся source of truth, cache можно восстановить, история преимущественно читается, а Redis failure допускает чтение из PostgreSQL.

## TTL и LRU eviction

TTL (Time To Live) — время автоматического удаления ключа: presence — 30 секунд, typing — 4 секунды, history cache — 60 секунд. У unread и recent chats TTL сейчас нет.

При `maxmemory` Redis может применять eviction policy. LRU (Least Recently Used) вытесняет давно не использовавшиеся ключи. В текущем Compose LRU явно не настроен. Потеря history cache приводит к восстановлению из PostgreSQL; потеря presence/typing временно меняет состояние; потеря unread/recent chats требует стратегии восстановления.

## Pub/Sub

В `src/redis/client.ts` используются три Redis connections: `redis` для обычных команд, `redisPublisher` для `PUBLISH`, `redisSubscriber` для `SUBSCRIBE`. Subscriber отдельный, потому что после SUBSCRIBE находится в subscriber mode.

Канал — `chat:{chatId}`. `src/redis/pubsub.ts` публикует JSON-событие `message.created` с полями `id`, `chatId`, `senderId`, `text`, `createdAt`; дата — ISO string.

Публикация идёт после PostgreSQL commit и остальных Redis side effects. Pub/Sub не хранит события, не поддерживает replay и не доставляет события offline subscriber. Это realtime notification, а не history; источник истины — PostgreSQL.

## Итоговый sendMessage flow

```text
sendMessage(chatId, senderId, text)
  PostgreSQL transaction:
    Message.create
    Chat.lastMessageAt update
    ChatMember.unreadCount increment except sender
    COMMIT
  after COMMIT:
    Redis unread HINCRBY for recipients
    Redis recent chats ZADD for all members
    message cache version INCR
    Redis PUBLISH chat:{chatId}
```

PostgreSQL и Redis не образуют одну распределённую транзакцию. Если PostgreSQL commit успешен, а Redis завершился ошибкой, сообщение не удаляется и не откатывается. Это допускает eventual inconsistency. Production-варианты: retry, transactional outbox, background reconciliation и event-driven synchronization.

## Redis-структуры

| Задача       | Структура          | Ключ                     | Назначение                     |
| ------------ | ------------------ | ------------------------ | ------------------------------ |
| Presence     | String + TTL       | `presence:{userId}`      | временное online-состояние     |
| Unread       | Hash               | `unread:{userId}`        | счётчики по chatId             |
| Recent chats | Sorted Set         | `recent_chats:{userId}`  | сортировка по timestamp        |
| Typing       | Set + TTL          | `typing:{chatId}`        | уникальные userId и expiration |
| History      | String(JSON) + TTL | `messages:{chatId}:v...` | кэш страницы                   |
| Realtime     | Pub/Sub            | `chat:{chatId}`          | realtime delivery              |

## Команды

```bash
npm run task8:redis
npm run task8:presence
npm run task8:unread
npm run task8:send-message
npm run task8:recent-chats
npm run task8:typing
npm run task8:cache
npm run task8:pubsub
npm run typecheck
npm run lint
npm run format:check
```

Демонстрационные скрипты используют реальные PostgreSQL-данные, очищают тестовое Redis-состояние и не удаляют созданные тестовые PostgreSQL-сообщения автоматически.
