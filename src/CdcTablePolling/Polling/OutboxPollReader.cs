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
    private const string BatchSql = """
        SELECT id, transaction_id, topic, body, created_at
        FROM public.outbox_messages_polling
        WHERE transaction_id < pg_snapshot_xmin(pg_current_snapshot())
          AND (
               $1 IS NULL
               OR (transaction_id = $1 AND id > $2)
               OR transaction_id > $1
              )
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
        await using var conn = await _store.Source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(BatchSql, conn) { CommandTimeout = _commandTimeoutSeconds };

        // NULL-курсор: параметры присутствуют всегда, но несут DBNull (тип задан явно,
        // иначе сервер не выведет тип NULL-параметра).
        cmd.Parameters.Add(new NpgsqlParameter
        {
            Value = state.LastProcessedTransactionId is { } transactionId ? transactionId : DBNull.Value,
            NpgsqlDbType = NpgsqlDbType.Xid8,
        });
        cmd.Parameters.Add(new NpgsqlParameter
        {
            Value = state.LastProcessedMessageId is { } messageId ? messageId : DBNull.Value,
            NpgsqlDbType = NpgsqlDbType.Bigint,
        });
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
