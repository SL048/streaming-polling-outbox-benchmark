using CdcTablePolling.Configuration;
using CdcTablePolling.State;
using Npgsql;
using NpgsqlTypes;

namespace CdcTablePolling.Polling;

/// <summary>
/// Чтение пачки строк public.outbox_messages_polling по курсору (transaction_id, id).
/// ORDER BY обязателен: без него пачка не является префиксом упорядоченного множества,
/// и сдвиг курсора на её последнюю строку теряет недоставленные строки (сортировка
/// бесплатна — совпадает с порядком индекса). Отсечка pg_snapshot_xmin гарантирует,
/// что все транзакции ниже неё завершены. Приведения xid8 к тексту нет: значение
/// читается как ulong, параметры типизированы.
/// </summary>
public sealed class OutboxPollReader
{
    // Курсор — сравнение строк (transaction_id, id) > ($1, $2). Это единственная форма,
    // которую планировщик превращает в Index Cond по составному индексу
    // ix_outbox_messages_polling_cursor; сортировка при этом бесплатна (Index Scan без Sort).
    //
    // Замерено EXPLAIN ANALYZE на 4.09 млн строк (курсор в конце таблицы):
    //   row comparison  -> Index Cond: xmin + ROW(...) > ROW(...), 0.32 мс на пачку 1000;
    //   прежний вариант  -> Index Cond только по xmin, а предикат курсора уходил в Filter
    //                       (Rows Removed by Filter: 3 519 500), 8 736 мс на пачку 1000.
    // То есть прежняя форма давала O(n^2) по мере дрейпа: каждая пачка перечитывала
    // индекс от начала таблицы. На глубоком курсоре разница ~27 000 раз.
    private const string BatchSql = """
        SELECT id, transaction_id, topic, body, created_at
        FROM public.outbox_messages_polling
        WHERE transaction_id < pg_snapshot_xmin(pg_current_snapshot())
          AND (transaction_id, id) > ($1, $2)
        ORDER BY transaction_id, id
        LIMIT $3
        """;

    private readonly PollingStateStore _store;
    private readonly int _batchSize;
    private readonly int _commandTimeoutSeconds;

    public OutboxPollReader(PollingStateStore store, CdcTablePollingOptions options)
    {
        _store = store;
        _batchSize = options.Polling.ClampBatchSize();
        _commandTimeoutSeconds = 60;
    }

    public async Task<IReadOnlyList<PollingOutboxMessage>> ReadBatchAsync(
        OutboxPollingState state,
        CancellationToken ct)
    {
        // «Курсора ещё нет» (первый проход) кодируется sentinel-парой (0, 0), а не NULL.
        //
        // Почему sentinel, а не NULL:
        //  * xid8 = 0 PostgreSQL не выдаёт никогда (счётчик полных транзакций начинается
        //    с 3), id начинается с 1, поэтому (0, 0) строго меньше любой реальной строки —
        //    чтение начинается с начала таблицы без отдельной ветки запроса;
        //  * NULL-параметр потребовал бы DBNull плюс явный NpgsqlDbType, а главное —
        //    прежний запрос вида
        //        $1 IS NULL OR (transaction_id = $1 AND id > $2) OR transaction_id > $1
        //    планировщик НЕ сводил к диапазону индекса: Index Cond оставался только по
        //    xmin, предикат курсора уходил в Filter (Rows Removed by Filter — миллионы),
        //    и дрейп бэклога деградировал квадратично (8.7 с на пачку 1000). Свернуть
        //    трёхветвевое ИЛИ в сравнение строк PostgreSQL не умеет.
        //  * поэтому nullable-ветка удалена: пара параметров передаётся всегда, а её
        //    отсутствие выражается значением, которое не может встретиться в данных.
        //
        // Вариант «два разных SQL: первый проход без предиката, продолжение с row
        // comparison» тоже рабочий, но он дублирует текст запроса и оставляет два плана;
        // sentinel даёт один запрос с одним планом.
        var transactionId = state.LastProcessedTransactionId ?? 0UL;
        var messageId = state.LastProcessedMessageId ?? 0L;

        await using var conn = await _store.Source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(BatchSql, conn) { CommandTimeout = _commandTimeoutSeconds };

        // xid8 передаётся типизированным параметром — без приведения к тексту и без каста в SQL.
        cmd.Parameters.Add(new NpgsqlParameter { Value = transactionId, NpgsqlDbType = NpgsqlDbType.Xid8 });
        cmd.Parameters.Add(new NpgsqlParameter { Value = messageId, NpgsqlDbType = NpgsqlDbType.Bigint });
        cmd.Parameters.Add(new NpgsqlParameter { Value = _batchSize, NpgsqlDbType = NpgsqlDbType.Integer });

        var messages = new List<PollingOutboxMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            messages.Add(new PollingOutboxMessage(
                MessageId: reader.GetInt64(0),
                TransactionId: reader.GetFieldValue<ulong>(1),
                Topic: reader.GetString(2),
                BodyJson: reader.GetString(3),
                CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(4)));
        }

        return messages;
    }
}
