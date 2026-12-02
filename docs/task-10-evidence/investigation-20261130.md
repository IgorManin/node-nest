# Исторический снимок до исправления отказа SQL ROLLBACK

900s результаты ниже относятся к прежнему runtime. Текущие correctness checks и
необходимая повторная нагрузка описаны в README/D-22. Выборочный staging разрешён
в текущем продолжении; прежние записи «staging не выполнялся» исторические.

# Расследование30.11.2026

Исходные evidence29.11 сохранены. Никаких commit/push/merge/staging не выполнялось.
Рабочее дерево на входе:7 modified,39 untracked; поштучная классификация39 файлов —
[TSV](untracked-classification-20261130.tsv). В TSV размер/SHA относятся к моменту
классификации, не к последующим изменениям скриптов. Все39 сохранены.

## Старый900s профиль29.11

450000 слотов;446192 отправлены,3808 не отправлены из-за maxInflight2048.
296285 HTTP201,149841 HTTP500,66 client TimeoutError10s. Внутри900s —294843
201 (327.6033/s), с хвостом902.19s —328.41/s. Это измерение до окончательного
Publisher. Полная корреляция403 неопределённых исходов по requestIndex/MessageId
находится в [old-load-analysis](old-load-analysis-20261130.json).

| Участок        | Сохранённое доказательство                                                                                               | Предел вывода                                                                                                                 |
| -------------- | ------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| API/PostgreSQL | P2028 начала interactive transaction; PG snapshot5 idle-in-transaction,5 active/ClientRead; CPU API mean83.16%,PG110.34% | Нет полных request traces; нельзя объяснить все149841 одним снимком или выделить независимый аппаратный потолок PG            |
| Publisher      | Старый EXPLAIN20heads:202352 predecessor probes,2186.855ms,1370134hits,13552reads; max pending203212                     | Выборка после подачи, не каждая пачка в пике; Publisher также потреблял общие PG ресурсы                                      |
| Kafka          | Analytics lag максимум1367 при большой Outbox; Kafka CPU mean25.47%                                                      | Низкий lag отражает только опубликованные записи; ACK latency старого теста отсутствует; прямой зависимости POST от Kafka нет |
| Consumers      | Notifications lag44953; pending jobs88178; завершение jobs142–275/s против Message commits279–384/s                      | Это дельты БД, не HTTP201/s; двум получателям нужно2 jobs/Message                                                             |
| MongoDB/jobs   | Mongo CPU mean73.51%,Notifications34.42%; serial selection/lease/notification/sent и durability                          | Нет старых per-step timings; нельзя объявить Mongo CPU единственной причиной                                                  |
| Генератор      | 3808 именно skipped при inflight guard; mean0.4066core,ELU.5427,dispatch p99 776ms                                       | Пропуски не дошли до API/Kafka; наблюдаемая скорость не абсолютный предел сервиса                                             |

Источник этих чисел: [разбор](root-cause-analysis-20261130.txt), исходные пути в нём,
[машинный отчёт](old-load-analysis-20261130.json). CPU100%=одно ядро.

337 committed HTTP500 и66 committed TimeoutError не имеют старой request-scoped
границы COMMIT. Для337 возможны неопределённый для Prisma результат COMMIT либо
ошибка members-read/Redis после COMMIT; данных для выбора нет. Для66 неизвестно,
был COMMIT до или после deadline клиента. Начальный P2028 без callback не объясняет
появление Message данного запроса. Клиент500 получил generic error без id;
TimeoutError не дал подтверждения201/id. POST без Idempotency-Key нельзя безопасно
повторить. Контролируемые новые воспроизведения — доказательство механизма,
не ретроспективная атрибуция старых403.

## Найденный дефект и воспроизведение

Prisma7.8 TransactionManager отменяет start по maxWait, позднее вызывает только
adapter tx.rollback. Adapter-pg non-phantom rollback освобождает connection,
ожидая SQL ROLLBACK от engine; его в этом пути нет. Код установленных версий,
хеши и snippets сохранены в [источнике](prisma-late-start-source-20261130.txt).
Репозиторий node_modules не менялся.

Контрольный тест pool1/maxWait50ms: callback не вызывается,P2028; оригинал оставляет
idle-in-transaction, последующий raw INSERT невидим observer. Safe wrapper даёт
idle,INSERT видим; explicit rollback по-прежнему оставляет0 строк. Нормальные
terminal COMMIT/ROLLBACK не повторяются, phantom adapter не меняется.
[Протокол](replay-14d-20261130T080913Z.txt).

В HTTP-тесте подтверждённый COMMIT→redis.unread throw даёт500 без id,Message/Outbox
сохраняются. Повтор того же тела создаёт другой MessageId. При задержке после
COMMIT client250ms получает TimeoutError, сервер позже пишет201/destroyed=true;
writableFinished=true не означает receipt. Queued abort и503 до admission не
создают Message. Active abort не обещает отмену транзакции/эффектов.

Добавлен FIFO10active/1024queued/2s перед Prisma. Pool10 и timeout5s не увеличены,
writeConcern majority+journal сохранён.503 всегда считается ошибкой пика.

## Отдельная корректность окончательного Publisher

[Протокол](load-15min-20261130T081305Z-review.json):3 Publisher,300 HTTP201,40 чатов;
однократный SQL отказ PUBLISHED после Kafka ACK через sequence+trigger.
325 wire records,25 повторов,chat sequence не убывает. Message/Outbox/events по300,
notifications/sent jobs600;missing/extra/duplicates0. В отдельной integration-проверке
locked head не пропускается,40 candidates делятся25+15 без overlap, legacy и
other-type barriers сохранены. Это не900s нагрузочный профиль.

## Диагностический900s профиль до late-start/admission

[Отчёт](diagnostic-load-report-20261130.json):253809 HTTP201,191669 HTTP500,
0 timeout,4522 skipped. Все191669 связаны с P2028 postgres.acquire-and-create,
commitConfirmed=false; pool waiting max2203. Среднее Publisher select23.312ms,
ACK3.630ms,mark4.283ms; max5s window Analytics effectLagP99 84730ms,
Notifications613020ms (не глобальные p99).

После подачи Consumers масштабировались до3 с теми же4CPU и caps ниже8GB,
что отдельно описано в [recovery](diagnostic-recovery-20261130.txt). До сверки
1365.602s от HTTP result, включая это вмешательство. Финал253809Message/Outbox/events,
507618notifications/sent jobs,missing/extra/duplicates0,unconfirmed commits0.
Этот прогон не является приёмкой окончательного кода или одной реплики.

## Окончательный900s профиль: подача и границы

[Исходный протокол](load-15min-20261130T081445Z-review.json), проект task10-15min-f6a02dd524.
500 плановых запросов/s,900s,4 общих CPU (cpuset0–3), прежние caps7GiB с
генератором/probe. Одна реплика каждой роли. Без изменений приложения/реплик/БД
во время подачи или догоняния. Дополнительно после подачи снят read-only EXPLAIN
без ANALYZE, не VACUUM/ANALYZE/перестройка индексов.

План450000,dispatch449049,skip951 по inflight2048;290530HTTP201,158496HTTP503,
0HTTP500,23TimeoutError. Внутри900s —289863HTTP201 =322.07/s; с хвостом902.027s
322.0857/s. Успешные client p95=2223.940ms,p99=2973.389ms. Пятнадцать60s окон
201/s:345.117,503.583,398.233,424.283,352.283,244.367,341.667,304.450,
314.400,317.150,274.150,254.733,245.300,286.283,225.050. После900s ещё667201.
Один интервал выше500 не заменяет требование всего900s без ошибок/пропусков.

Все158519 client failures сопоставлены с api.admission/commitConfirmed=false:
141609 admission deadline,16887 queue full,23 queued peer abort. Последние23
видны клиенту как TimeoutError fetch (нет HTTP headers); серверный default200
при destroyed=true/writableFinished=false не является HTTP200 клиента.
[Полная корреляция таймаутов](final-error-boundaries-20261130.json).
Для23 queued abort отсутствие коммитов дополнительно проверяется итоговой сверкой.

Max pool10,waiting0,admission active10/queued1024,pendingHttp1034;P2028 нет.
Success mean после admission31.096ms; само admission1748.427ms. Порядок SQL и
Redis не менялся.10 active /31.096ms ≈321.6/s согласуется с наблюдаемым322.1/s;
это предел данного saturating профиля, не доказанный аппаратный максимум PG.
SQL acquire+create6.589ms,chat3.264,unread3.022,outbox3.409,commit4.615,
members2.761; четыре Redis стадии суммарно7.145ms. Это wall times с клиентом,
планировщиком и сетью, не чистое CPU/исполнение SQL.

### Publisher/PostgreSQL

В feed select mean21.396ms,p99=542.944ms,max4472.931ms;ACKmean3.179ms,
p99=17.039ms;markmean4.016ms. После подачи отдельные select2.7–3.3s для20heads,
ACK2–11ms. Значит эти задержки происходят до Kafka, в SQL-выборке.
[План/индексы/table stats](final-publisher-plan-20261130.json) сняты без исполнения
SELECT: оценка pending1 при тысячах фактических pending; recursive heads выбирает
status_createdAt_id +Sort, а не доступный partial pending_chat_sequence; earlier
также использует status index. В Outbox estimated dead tuples46072,last autoanalyze
08:29:32UTC. Это согласуется с неустойчивым выбором плана/статистикой; EXPLAIN
литеральной ordered=true ветки НЕ выдаётся за фактический EXPLAIN ANALYZE всех
параметризованных batch. Наличие нового индекса не гарантировало стабильный план.
Во время benchmark статистика/индексы вручную не исправлялись.

### Consumers/MongoDB

За полные reported5s окна feed Notifications handled125277,handle mean5.311ms,
offset commitmean1.751ms; worker worked121215 за900s (~134.68jobs/s),
loop mean7.388ms,collisions0. Job timing sums:selection288119ms,claim248823,
notification175858,complete175897. Последовательный worker занят, а нужен поток
2 jobs/Message: даже322.07Messages/s создаёт644.14jobs/s. Также Consumer
последовательно фиксирует offset каждого события и пишет durable plan/jobs.
Это отдельные ограничения от API. Mongo majority+journal не ослаблялись.
Нет изолированного аппаратного потолка MongoDB: CPU и roundtrips делятся с
остальным стеком. Догоняние/итоговая сверка добавляются после завершения очередей.

Post-feed Publisher также получил5 SQL errors57014(statement_timeout5s) в
08:30:20,08:30:28,08:30:36,08:30:44,08:31:07UTC; каждая ошибка в postgres.select,
до Kafka ACK, total~5s, затем штатная пауза retry. Source PENDING сохраняется.
Источники: load-15min-20261130T081445Z-postgres.txt и-publisher.txt. Feed-only
сводка не включает эти post-feed ошибки; selectMs=0 в error trace означает,
что await не завершился и отдельный таймер не присвоен, НЕ нулевую цену запроса.
Пять таймаутов Publisher не являются HTTP500 (их в этом прогоне0).

## Финал500/s после полного догоняния

Все290530 принятых messageId присутствуют в Message,Outbox,events. Notifications
581060 уникальных пар (messageId,userId),jobs581060sent. Missing/extra/duplicates0,
unconfirmed committed Messages0. Поэтому23 queued timeout этого прогона
дополнительно не дали сохранённых Message. Это не меняет неопределённость старых66.

Script drain+key scan1441.171s: этот таймер начинается после сохранения client
records/передачи accepted IDs, а не ровно на900s. Первый flow с полными
Message/Outbox/events и созданными jobs отмечен через864.307s после конца подачи;
первый flow со всеми уведомлениями sent —через1446.097s после конца подачи.
[Временные границы](final-catchup-milestones-20261130.json).

За весь feed+drain sampled peaks:Outbox29526,Analytics lag27045,
Notifications lag159839,pending jobs293952;RAM2303113294B(2.145GiB),
тома3055251456B(2.845GiB),host free минимум48243363840B(44.930GiB).
Защиты не сработали. Основной Compose-проект идентичен исходному по
ID/start/restart/mounts; тестовые тома сохранены под task10-15min-f6a02dd524.
[Контейнеры](final-container-state-20261130.json),[исходники](runtime-source-audit-20261130.json).

После завершения500-profile изменены только offline harness/reconcile metadata:
requestIndex поддерживает произвольный offered rate; копируемые helper-файлы
берутся из snapshot; offered_profile_passed отделён от неизменного500/s критерия.
Эти изменения не затрагивают приложение/Publisher/индексы/ресурсы. Дополнительный
200/s профиль будет сопоставлен по runtime hashes и не заменяет неудачный500/s.

## Дополнительный полный профиль200/s

Команда: `TASK10_LOAD_RATE=200 python3 scripts/task-10/task10-load-15min.py`.
[Протокол](load-15min-20261130T085615Z-review.json),проект task10-15min-01011a8ba5.
Runtime hashes идентичны500/s,ресурсы/реплики/fixture profile те же.180000 слотов
отправлены,179709HTTP201,291HTTP503,0timeout/skip/HTTP500. Внутри900s
179677HTTP201(199.6411/s),полное900.237s завершение199.6240/s. Success p95/p99
533.027/1766.020ms. Все291 —admission deadline до COMMIT; профиль НЕ прошёл.
Срезы вокруг первого всплеска сохранены отдельно: [трассы](operating-point-200-transient-20261130.json),
[системные метрики](operating-point-200-transient-system-20261130.json). Одновременный
рост SQL/Redis wall times и CPU около4core согласуется с конкуренцией ресурсов,
но не доказывает единственную причину каждой задержки.

Worker обработал262259jobs за reported feed windows(~~291.40/s) при потребности
400/s. При500/s входе он выполнял лишь~~134.68jobs/s,а больше работы оставалось
в Kafka. Поэтому322HTTP201/s из перегруженного500-profile нельзя объявить
устойчивой сквозной мощностью, сравнивая лишь HTTP с200-profile.

Конечная сверка179709Message/Outbox/events,359418notifications/sent jobs;
missing/extra/duplicates/unconfirmed commits0. Drain+scan239.581s по таймеру
скрипта. Peeks:Outbox434,lag Analytics650/Notifications9697,pending jobs96809,
RAM2108120099B,тома2072162304B,min host free46024015872B. Основной проект
не пересоздавался; свой проект завершён,тома сохранены.
[Полный отчёт](operating-point-200-load-report-20261130.json).

Закрытые Nov30 service logs сжаты без потери байтов; SHA-256 исходных и gzip
проверены,индекс [здесь](raw-log-archives-20261130.json). Helper читает .txt.gz
автоматически. JSONL compact хранит повторные acceptedRecords ссылкой на полный
client-records gzip с проверкой содержимого. Все численные отчёты повторно
сопоставлены до/после преобразования; изменена лишь неверная подпись CPU probe.
Nov29 evidence и39 исходных путей не удалялись,staging отсутствует.

## Дополнительный полный профиль100/s и итог границ

Команда `TASK10_LOAD_RATE=100 python3 scripts/task-10/task10-load-15min.py`.
[Протокол](load-15min-20261130T091924Z-review.json),проект task10-15min-30b43fb02d,
[отчёт](operating-point-100-load-report-20261130.json). Те же runtime hashes,
4CPU/caps7GiB,900s,20 чатов,256B,2 получателя,одна реплика всех ролей.
90000/90000HTTP201,0HTTP500/503/timeout/skip. Внутри900s89996HTTP201
(99.99556/s),хвост4 ответа,весь client elapsed900.029s. Success p95/p99
24.011/270.299ms. Offered profile passed=true,peak requirement passed=false.

Итог90000 уникальных Message/Outbox/events,180000notifications/sent jobs,
missing/extra/duplicates/unconfirmed commits0;drain+key scan6.980s.
Sampled peaks:Outbox150,lag Analytics138/Notifications233,pending jobs400,
RAM1764281545B,тома1119952896B,min host free45638582272B.
Это самая высокая из ПРОВЕРЕННЫХ полных безошибочных HTTP-точек. Профили
200/s и500/s не прошли. Точный устойчивый максимум между ними не установлен;
100/s не подменяет требование500/s. Другая concurrency/реализация,другой профиль
сообщений или отсутствие полной диагностики не проверены как аппаратный потолок.

Во всех завершённых новых профилях resource guards не прерывали подачу.
Запись kind=guard-stop после stage-result в500/200 —финальный сигнал провала
критерия после сверки,не раннее resource interruption; interrupted=false,
seconds=900. Runtime/Publisher/индексы/реплики в feed/drain не менялись.
Обычный проект не останавливался/не пересоздавался,свои тома сохранены.

После100/s дополнительно сжаты5 service logs. Всего28 архивов:
832330099B→147063091B,каждый decompressedSHA проверен. Отчёт100/s до/после
архивации/compaction полностью совпал. В runtime-source-audit нет изменений
runtime между500/200/100 и нет изменений non-doc sources в ходе100-profile.
Четыре изменённых после500 offline helpers перечислены отдельно от runtime.

Не доказаны:500 успешных/s×900s;точный независимый аппаратный предел каждого
компонента/выделенного VPS;production throughput без полной диагностики;
полнота14 дней реального трафика и его Replay;точная старая фаза337 committed500
и66 committed timeout. Старые403 коррелированы по ID,но request-scoped timestamps
не появились задним числом. POST без Idempotency-Key по-прежнему нельзя считать
безопасно повторяемым.
