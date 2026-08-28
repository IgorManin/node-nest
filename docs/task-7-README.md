# Задание 7 — транзакции, изоляция и дедлоки

## Подготовка

```bash
npx prisma migrate status
npx prisma generate
npm run task7:setup
```

Миграция `20260828091800_task7_transaction_fields` добавляет nullable `Chat.lastMessageAt` и `ChatMember.unreadCount INTEGER NOT NULL DEFAULT 0`. При создании миграции Prisma предложила удалить ручной covering index задания 6; этот `DROP INDEX` был удалён до применения. Индексы `Message_unread_by_chat_idx`, `Message_chat_created_covering_idx` и `User_username_lower_idx` сохранены.

## 1. Атомарная отправка сообщения

### sendMessage

`sendMessage` выполняет `Message INSERT`, обновление `Chat.lastMessageAt` и `ChatMember.updateMany` с `increment: 1` в одной интерактивной транзакции.

### Rollback experiment

Эксперимент создаёт сообщение с заранее известным UUID, обновляет чат, затем выбрасывает исключение до обновления участников. Проверка вне транзакции показывает `messageExists: false`, а значения чата и счётчика не изменяются.

### Atomicity

Операции либо коммитятся все, либо откатываются все.

## 2. Lost update

### Наивный read-modify-write

Две транзакции читают один `unreadCount`, синхронизируются barrier и записывают `прочитанное + 1` конкретным числом.

### READ COMMITTED

При стандартном PostgreSQL `READ COMMITTED` это недостаточно защищённый алгоритм: обе транзакции могут прочитать `0`.

### Фактический результат

Ожидаемый запуск: `expected: 2, actual: 1`.

## 3. Atomic increment

Две параллельные операции дают `2`. Концептуально Prisma отправляет:

```sql
UPDATE "ChatMember"
SET "unreadCount" = "unreadCount" + 1
WHERE "userId" = $1 AND "chatId" = $2;
```

PostgreSQL блокирует изменяемую строку на время `UPDATE`, поэтому второе увеличение работает с актуальным значением.

## 4. SELECT FOR UPDATE

Каждая транзакция сначала выполняет параметризованный `SELECT ... FOR UPDATE`, затем читает значение и записывает `+1`. Вторая транзакция ждёт освобождения row lock и получает уже обновлённое значение. Итог — `2`.

## 5. Serializable + retry

Наивный read-modify-write запускается с `Serializable`. Конфликт сериализации обрабатывается через `PrismaClientKnownRequestError` с кодом `P2034`; выполняется до пяти попыток с backoff. В логах показываются конфликт и номер retry. Итог после двух логических инкрементов — `2`.

## 6. Deadlock

### Противоположный порядок блокировок

Первая транзакция блокирует строку A, вторая — строку B. После barrier первая пытается заблокировать B, а вторая — A.

### Фактическая ошибка

PostgreSQL обнаруживает цикл ожиданий и отменяет одну транзакцию. В этом эксперименте используется `$queryRaw`, поэтому Prisma вернула `P2010` с исходным SQLSTATE `40P01` в сообщении (`deadlock detected`). Для конфликтов интерактивной транзакции Prisma обычно используется `P2034`; код зависит от способа, которым ошибка дошла до Prisma Client.

### Исправление единым порядком

Обе транзакции сортируют `userId` и блокируют строки в одинаковом порядке. Одна может ждать другую, но deadlock отсутствует; обе завершаются успешно.

## 7. ACID на примере sendMessage

### Atomicity

Rollback удаляет созданное сообщение и отменяет остальные изменения.

### Consistency

После успешной операции существует сообщение, `lastMessageAt` отражает его активность, а счётчики получателей увеличены. Это совместный результат ограничений, логики приложения и транзакционной границы.

### Isolation

Эксперименты показывают разницу между небезопасным read-modify-write и защищёнными вариантами.

### Durability

После `COMMIT` PostgreSQL считает изменения зафиксированными в рамках гарантий СУБД; аварийное выключение сервера для демонстрации не требуется.

## 8. Сравнение подходов

| Подход | Плюсы | Минусы |
|---|---|---|
| Atomic increment | Простой, один атомарный UPDATE, хороший выбор для счётчиков | Не подходит для произвольной сложной логики |
| SELECT FOR UPDATE | Явная pessimistic lock, удобен для сложной логики после чтения | Ожидание блокировок и риск deadlock при разном порядке |
| Serializable | Сильная изоляция, логика близка к последовательной | Возможны abort/conflicts, обязателен retry |

## Вывод

Для простого счётчика предпочтителен `increment`. `SELECT FOR UPDATE` подходит, когда нужен контролируемый lock перед сложной логикой. `Serializable` даёт сильную гарантию, но требует обработки `P2034` и повторов.

## Фактический запуск

```text
Atomicity: messageExists=false, chatUnchanged=true, unreadUnchanged=true
Lost update: expected=2, actual=1
Atomic increment: 2
FOR UPDATE: 2
Serializable: P2034 на первой попытке, затем actual=2
Deadlock: Prisma P2010, SQLSTATE 40P01
Ordered locks: обе транзакции успешно завершены
```

## Воспроизведение

```bash
npm run task7:setup
npm run task7:transactions
```
