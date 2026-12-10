# Требования: арм'а `table-polling`

Арм'а для стенда `streaming-polling-outbox-benchmark`: доставка outbox-сообщений SQL-чтением
таблицы по курсору `(transaction_id, id)` вместо чтения слота. Роль арм'ы — дать числа,
сопоставимые с `polling` (peek слота), `streaming` (replication) и `competing` (SKIP LOCKED),
при сохранении детерминированного порядка чтения.

Основание: подход из `C:\Projects\StreamingOutbox` (`CdcOutbox.Core/Polling`). Общий дизайн
стенда (Writer, KafkaValidator, сценарии s1–s5, артефакты, вердикт) не меняется — см. §8.

## 1. Что измеряем и как экстраполируем

1. Измеряется **один читатель** на одной таблице: его скорость вычитки и публикации,
   латентность, CPU/RAM, стоимость обслуживания таблицы.
2. Физические таблицы-партиции в арм'е **не вводятся**. Параллелизм моделируется
   мультипликатором: `пропускная способность ≈ N × (пропускная способность одного читателя)`.
3. В каждом отчёте публикуются **оба** числа: измеренная скорость одного читателя и
   экстраполяция `×N` (N указывается рядом с числом). Экстраполяция помечается как оценка,
   а не как измерение.
4. Допущение экстраполяции фиксируется явно: читатели независимы (своя таблица/партиция,
   своё состояние), разделяют только PostgreSQL и Kafka; конкуренция за общий ресурс
   множителем не моделируется. Риск завышения оценки при росте N признаётся.
5. Сценарии s1–s5, warmup и порядок «wipe → цикл» — как у остальных арм' (см. §8).

## 2. Схема БД

```sql
-- Таблица очереди арм'ы: id выдаёт БД, transaction_id — курсорная колонка.
CREATE TABLE IF NOT EXISTS public.outbox_messages_polling (
    id             bigint       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic          varchar(255) NOT NULL,
    body           jsonb        NOT NULL,
    created_at     timestamptz  NOT NULL,
    transaction_id xid8         NOT NULL DEFAULT pg_current_xact_id()
);

-- Единственный индекс, обслуживающий и фильтр, и порядок чтения.
CREATE INDEX IF NOT EXISTS ix_outbox_messages_polling_cursor
    ON public.outbox_messages_polling (transaction_id, id);

-- Состояние читателя: четыре колонки (три поля курсора + метка свежести).
CREATE TABLE IF NOT EXISTS public.outbox_polling_state (
    partition_id                  integer     PRIMARY KEY,
    last_processed_transaction_id xid8        NULL,
    last_processed_message_id     bigint      NULL,
    updated_at                    timestamptz NOT NULL DEFAULT now()
);
```

Права:

- писатель — существующая роль `sys_writer`: `INSERT` на таблицу очереди **и колоночный
  `SELECT (id)`** (без него `RETURNING id` запрещён, а id-набор нужен валидатору);
- читатель — отдельная роль `sys_poll_reader`: `SELECT` на таблицу очереди,
  `SELECT/INSERT/UPDATE` на таблицу состояния. Атрибут `REPLICATION` не нужен, слот не
  используется.

Ретеншн: в течение прогона строки **не удаляются**; между прогонами — `TRUNCATE`
таблицы очереди и состояния вне измеряемого окна.

## 3. Модель состояния и нейминг

```csharp
public sealed record OutboxPollingState(
    int PartitionId,
    ulong? LastProcessedTransactionId,
    long? LastProcessedMessageId)
{
    public static OutboxPollingState Initialize(int partitionId) =>
        new(partitionId, null, null);

    public OutboxPollingState Advance(ulong transactionId, long messageId)
    {
        if (LastProcessedTransactionId is { } currentTransactionId)
        {
            var currentMessageId = LastProcessedMessageId ?? long.MinValue;
            if (transactionId < currentTransactionId
                || (transactionId == currentTransactionId && messageId <= currentMessageId))
            {
                throw new InvalidOperationException(
                    $"Курсор не продвигается: ({transactionId}, {messageId}) " +
                    $"не больше ({currentTransactionId}, {currentMessageId}).");
            }
        }

        return this with
        {
            LastProcessedTransactionId = transactionId,
            LastProcessedMessageId = messageId,
        };
    }
}
```

Обязательные правила:

1. Тип называется **`OutboxPollingState`**.
2. Фабрика называется **`Initialize`**.
3. Публичных методов два: `Initialize` и `Advance`. Проверка монотонности живёт **внутри
   `Advance`**; отдельный метод `Validate` не вводится — он избыточен.
4. Поля модели — три: `PartitionId`, `LastProcessedTransactionId`, `LastProcessedMessageId`.
   Согласованность пары (оба `null` или оба заданы) обеспечивается тем, что `Advance`
   выставляет их вместе; отдельной проверки нет.
5. Понятие «позиция внутри транзакции» называется **сообщением**:
   `LastProcessedMessageId`, `last_processed_message_id`; в сообщении — `MessageId`.
6. `updated_at` — колонка **таблицы**, не поле модели: её проставляет хранилище при записи
   (`TimeProvider`), значение означает «момент последнего реального продвижения курсора».
   Смысл — сигнал свежести для алертов (`now() - updated_at` по партиции).

## 4. Чтение

```sql
SELECT id, transaction_id, topic, body, created_at
FROM public.outbox_messages_polling
WHERE transaction_id < pg_snapshot_xmin(pg_current_snapshot())
  AND (transaction_id, id) > ($1, $2)
ORDER BY transaction_id, id
LIMIT $3
```

Правила:

1. `ORDER BY transaction_id, id` обязателен: без него пачка не является префиксом
   упорядоченного множества, и сдвиг курсора на её последнюю строку теряет недоставленные
   строки. Сортировка бесплатна — совпадает с порядком индекса.
2. `transaction_id < pg_snapshot_xmin(pg_current_snapshot())` обязателен: отсечка
   гарантирует, что все транзакции ниже неё завершены и ниже прочитанного диапазона
   не появятся строки, которые курсор перескочит.
3. Курсор передаётся всегда; отсутствие позиции кодируется **sentinel-парой `(0, 0)`**, а не
   NULL: `xid8 = 0` PostgreSQL не выдаёт (счётчик полных транзакций начинается с 3),
   `id` начинается с 1, поэтому пара строго меньше любой реальной строки. Предикат —
   сравнение строк `(transaction_id, id) > ($1, $2)`: только оно попадает в `Index Cond`
   составного индекса. Прежний вид `$1 IS NULL OR (transaction_id = $1 AND id > $2) OR
   transaction_id > $1` отклонён по замеру на 4.09 млн строк: `Index Cond` оставался только
   по `xmin`, предикат уходил в `Filter` (`Rows Removed by Filter` ≈ 3.5 млн), пачка
   1000 строк стоила 8.7 с против 0.32 мс у сравнения строк (~27 000×), а дрейп бэклога
   деградировал квадратично.
4. **Приведение `xid8` к тексту запрещено** — ни в `SELECT`, ни в параметрах, ни в `WHERE`.
   Значение читается как `ulong` (`GetFieldValue<ulong>`), параметр передаётся с
   `NpgsqlDbType.Xid8`; касты `::text` и `::xid8` в SQL отсутствуют.
5. Параметры всегда заданы: `$1` — `xid8` (`ulong`, для первого прохода sentinel `0`),
   `$2` — `bigint` (`long`, для первого прохода sentinel `0`), `$3` — `int`.
   NULL-параметры и `DBNull` не используются: отсутствие курсора выражается sentinel-парой.
6. `body` читается как строка JSON (маппинг `jsonb → string` по умолчанию Npgsql).
7. Изоляция чтения — `READ COMMITTED`, без явной транзакции: отсечка должна браться
   из свежего снапшота каждого оператора.

Модель сообщения:

```csharp
public sealed record PollingOutboxMessage(
    long MessageId,
    ulong TransactionId,
    string Topic,
    string BodyJson,
    DateTimeOffset CreatedAt);
```

## 5. Сохранение позиции

```sql
INSERT INTO public.outbox_polling_state AS s
    (partition_id, last_processed_transaction_id, last_processed_message_id, updated_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (partition_id) DO UPDATE
SET last_processed_transaction_id = EXCLUDED.last_processed_transaction_id,
    last_processed_message_id     = EXCLUDED.last_processed_message_id,
    updated_at                    = EXCLUDED.updated_at
WHERE s.last_processed_transaction_id IS NULL
   OR EXCLUDED.last_processed_transaction_id > s.last_processed_transaction_id
   OR (EXCLUDED.last_processed_transaction_id = s.last_processed_transaction_id
       AND EXCLUDED.last_processed_message_id > s.last_processed_message_id)
RETURNING 1
```

Правила:

1. Параметры типизированы: `$1` — `int`, `$2` — `NpgsqlDbType.Xid8` (`ulong`),
   `$3` — `bigint`, `$4` — `timestamptz` (`TimeProvider`). Текстовых приведений нет.
2. `RETURNING 1` остаётся в SQL как явный маркер изменения строки, но читается **не через
   `ExecuteScalar`**: результат возвращается числом затронутых строк —
   `ExecuteNonQueryAsync`, флаг `affectedRows > 0`. Смешивания «пустой результат / NULL /
   false» нет: `false` — просто «0 строк изменено».
3. `updated_at` обновляется только вместе с реальным продвижением: guard не даёт обновить
   строку, если позиция не больше сохранённой.
4. Позиция сохраняется **только после** подтверждённой публикации всей пачки (at-least-once).
5. `false` означает «ничего не сохранено, в БД позиция не меньше предлагаемой». Это не
   штатный исход: при одном читателе такое возможно только при внешнем вмешательстве
   в состояние. Поведение — исключение `PollingStateConflictException` (терминальное для
   арм'ы): в сообщении партиция, предлагаемая и сохранённая позиция; цикл останавливается,
   ошибка логируется, ретраев и пауз нет.
6. Метод хранилища называется `TryAdvanceAsync`.

## 6. Писатель (Writer)

1. Новый режим записи: `insertOnlyPolling` — вставка без удаления (строка должна пережить
   commit, иначе polling её никогда не увидит).
2. Идентификатор — **`bigint`, не GUID**, и его **выдаёт БД**: `id bigint GENERATED ALWAYS
   AS IDENTITY`. Писатель id не передаёт, `nextval` не вызывает, `OVERRIDING SYSTEM VALUE`
   не использует.
3. Ids получаются **постфактум**: батч вставляется одной multi-row вставкой без id и
   возвращается через `RETURNING id`; полученный набор отдаётся в
   `GET /api/generation/results/ids` как «ожидаемые» для валидатора.
4. Для `RETURNING` роль писателя получает колоночный `SELECT (id)` (§2) — без него
   PostgreSQL запрещает возвращать колонку.
5. Тело сообщения не меняется и **не содержит id**: `{"eventType","runId","payload"}`.
   Идентичность сообщения — `id` строки в конверте Kafka; группировка прогона — `body.runId`.
6. `transaction_id` писатель не передаёт — его проставляет `DEFAULT pg_current_xact_id()`.
7. Kafka key — `id` (строка), value — конверт стенда. Дизайн публикации не меняется.
8. Неоднозначный commit (обрыв соединения после commit'а): ids закоммиченных строк
   неизвестны, повторной вставкой тех же id он не разрешается — в отличие от UUID-режима.
   Поэтому прогон с неоднозначным commit исключается из отчёта и перезапускается; это
   фиксируется в отчёте арм'ы как отдельный счётчик (`ambiguousRuns`).

## 7. Сервис арм'ы

- Один процесс, один читатель, один `partition_id` (значение `0`).
- Конфигурация: `POLLING_BATCH_SIZE` (по умолчанию 1000), `POLLING_PARTITION_ID` (0),
  HTTP-порт по конвенции стенда. Пауза между опросами не конфигурируется: она адаптивная,
  включается только на пустой результат и **гейтится по времени с последних данных**:
  поток активен (данные были меньше 2 с назад) — пустой опрос ждёт 10 мс без эскалации;
  тишина дольше 2 с — лестница 50 → 100 → 150 → 200 мс (потолок). После непустой пачки
  паузы нет, ступень и окно сбрасываются.
- Цикл: прочитать пачку → опубликовать (`acks=all`, идемпотентный продюсер) →
  `TryAdvanceAsync` → сразу следующий цикл; пауза (10→200 мс по лестнице) только если
  пачка пустая.
- State API (форма как у других арм'): состояние, счётчики `messagesRead`/`messagesPublished`/
  `errors`, `lastProcessed {transactionId, messageId}`, e2e-процентили, латентность цикла.
- Метрики: `table_polling_*` (read/published/errors/last_processed_message_id/
  poll_latency/e2e).

## 8. Интеграция в харнесс стенда

1. Сервис в `docker-compose.yml` под профилем `table-polling` (по образцу `cdc-competing`),
   Writer получает режим `insertOnlyPolling` без изменения прочих режимов.
2. `scripts/test/benchmark.sh --arm table-polling` — переключение арм'ы, `wipe` между
   циклами A/B, сценарии s1–s5 без изменений.
3. `bench-runner/run-sweep.sh` — строки для арм'ы: свип по `POLLING_BATCH_SIZE`
   (пауза не параметр — она адаптивная); `make-sweep-summary.py` пересобирает `sweep-summary.md`.
4. Артефакты и вердикт — общие: `result.json`, `timeseries.csv`, `docker-stats`, вердикт
   валидатора; отчёт арм'ы — `results/benchmark/benchmark-tablepolling-b<batch>.json`.
5. README: раздел арм'ы + строка в таблице результатов; `docs/deviations.md`: запись о
   сознательном нарушении правила «SELECT-polling таблицы запрещён» и о сознательном
   отказе от физических партиций в пользу мультипликатора.
6. Общие требования стенда к арм'ам сохраняются: одинаковый Writer-контракт, независимый
   валидатор без коммита оффсетов, `pass ⇔ missing=0 ∧ unexpected=0`, дубликаты допустимы,
   минимальная длительность стабильных прогонов 5–10 минут.

## 9. Критерии приёмки

1. Арм'а собирается и проходит `s1–s5` с вердиктом `pass` (нет потерь и лишних id).
2. В отчёте по каждому сценарию: скорость и e2e одного читателя, экстраполяция `×N`,
   CPU/RAM по ролям, WAL, размер таблицы очереди и индекса, число вызовов `TryAdvanceAsync`.
3. `s5` (дрейп 4M pre-seeded backlog) — основной сценарий; запись выполняется при
   остановленной арм'е.
4. Набор ожидаемых id собирается из ответов `RETURNING id`; отсутствие колоночного
   `SELECT (id)` у роли писателя — ошибка приёмки (вставка пройдёт, набор id получить нечем).
5. Интеграционный тест фиксирует маппинг `xid8 ↔ ulong` (`NpgsqlDbType.Xid8`) — зависимость
   от маппинга драйвера не должна остаться непокрытой.
6. Тест-инвариант: в SQL арм'ы отсутствует `::text` и касты курсорных параметров; модель
   состояния содержит ровно три поля, `Advance` отвергает непродвигающий курсор.

## 10. Запреты

1. Приведение `xid8` к тексту — запрещено.
2. Физические таблицы-партиции и любая логика выбора партиции — не вводятся.
3. Поля модели сверх трёх (четвёртая колонка таблицы — только `updated_at`) — запрещены.
4. Отдельный метод `Validate`, ретраи с паузами, «принятие чужой позиции» — запрещены.
5. Удаление строк из очереди внутри измеряемого окна — запрещено.
6. Изменение контракта тела сообщения/валидатора и сценариев s1–s5 — запрещено.
7. Передача id из сервисного слоя и любые клиентские id для этой арм'ы — запрещены.

## 11. Принятые по умолчанию решения (подтвердить)

1. Имена: таблица очереди `public.outbox_messages_polling`, состояние —
   `public.outbox_polling_state` с ключом `partition_id`.
2. `updated_at` пишет хранилище (не модель), при каждом реальном продвижении.
3. `false` от `TryAdvanceAsync` → исключение `PollingStateConflictException`, арм'а
   останавливается (без ретраев).
4. `partition_id` в прогоне всегда `0`; число читателей живёт только в формуле `×N`.
5. Отдельный ordered-тест (key = бизнес-агрегат, проверка монотонности) в объём не входит.
6. Сценарий с неоднозначным commit исключается и перезапускается (§6 п. 8).
7. Начальный курсор кодируется sentinel-парой `(0, 0)`, nullable-предикат не используется
   (обоснование и замеры — §4 п. 3).

## 12. Вне объёма v1

- Множественные подписки (несколько наборов состояния на одну БД).
- Изоляция по отсечке: `pg_snapshot_xmin` кластерный, долгая транзакция тормозит читателя —
  принимается как свойство подхода и фиксируется в отчёте, не устраняется.
- Ретеншн/очистка очереди под нагрузкой.
