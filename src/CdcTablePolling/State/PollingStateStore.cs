using CdcTablePolling.Configuration;
using Npgsql;
using NpgsqlTypes;

namespace CdcTablePolling.State;

/// <summary>
/// Хранилище состояния читателя (public.outbox_polling_state) и источник подключения
/// к БД. Три поля курсора + updated_at, который проставляется здесь же при каждом
/// реальном продвижении (сигнал свежести для алертов).
/// </summary>
public sealed class PollingStateStore : IAsyncDisposable
{
    private const string LoadSql = """
        SELECT partition_id, last_processed_transaction_id, last_processed_message_id
        FROM public.outbox_polling_state
        WHERE partition_id = $1
        """;

    // Guard монотонности: строку нельзя откатить назад. 0 строк изменено —
    // «в БД уже не меньше» → PollingStateConflictException у вызывающего.
    private const string AdvanceSql = """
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
        """;

    private readonly NpgsqlDataSource _pgbouncerSource;
    private readonly NpgsqlDataSource _directSource;
    private readonly string _mode;

    public PollingStateStore(CdcTablePollingOptions options)
    {
        _mode = options.Connection.Mode;
        _pgbouncerSource = BuildSource(options.Connection.Pgbouncer, options.Connection.Database,
            viaPgBouncer: true, maxPool: 8);
        _directSource = BuildSource(options.Connection.Direct, options.Connection.Database,
            viaPgBouncer: false, maxPool: 8);
    }

    /// <summary>Источник для SQL-операций arm'ы (по режиму подключения).</summary>
    public NpgsqlDataSource Source =>
        string.Equals(_mode, "direct", StringComparison.OrdinalIgnoreCase) ? _directSource : _pgbouncerSource;

    public async Task<OutboxPollingState?> LoadAsync(int partitionId, CancellationToken ct)
    {
        await using var conn = await Source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(LoadSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter { Value = partitionId, NpgsqlDbType = NpgsqlDbType.Integer });

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        var storedPartition = reader.GetInt32(0);
        var transactionId = reader.IsDBNull(1) ? (ulong?)null : reader.GetFieldValue<ulong>(1);
        var messageId = reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2);
        return new OutboxPollingState(storedPartition, transactionId, messageId);
    }

    /// <summary>
    /// Сохранить позицию. false — ни одна строка не изменена (в БД позиция не меньше
    /// предлагаемой); вызывающий обязан превратить это в PollingStateConflictException.
    /// </summary>
    public async Task<bool> TryAdvanceAsync(OutboxPollingState state, CancellationToken ct)
    {
        if (state.LastProcessedTransactionId is not { } transactionId ||
            state.LastProcessedMessageId is not { } messageId)
        {
            throw new InvalidOperationException("нельзя сохранить пустое состояние (курсор не задан).");
        }

        await using var conn = await Source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(AdvanceSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter { Value = state.PartitionId, NpgsqlDbType = NpgsqlDbType.Integer });
        // xid8 передаётся типизированным параметром — без приведения к тексту.
        cmd.Parameters.Add(new NpgsqlParameter { Value = transactionId, NpgsqlDbType = NpgsqlDbType.Xid8 });
        cmd.Parameters.Add(new NpgsqlParameter { Value = messageId, NpgsqlDbType = NpgsqlDbType.Bigint });
        cmd.Parameters.Add(new NpgsqlParameter
        {
            Value = DateTimeOffset.UtcNow,
            NpgsqlDbType = NpgsqlDbType.TimestampTz,
        });

        var affected = await cmd.ExecuteNonQueryAsync(ct);
        return affected > 0;
    }

    /// <summary>Проба БД для /ready (SELECT 1 без обращения к таблицам).</summary>
    public async Task ProbeAsync(CancellationToken ct)
    {
        await using var conn = await Source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand("SELECT 1", conn);
        await cmd.ExecuteScalarAsync(ct);
    }

    private static NpgsqlDataSource BuildSource(EndpointOptions ep, DatabaseOptions db, bool viaPgBouncer, int maxPool)
    {
        var csb = new NpgsqlConnectionStringBuilder
        {
            Host = ep.Host,
            Port = ep.Port,
            Database = db.Name,
            Username = db.Username,
            Password = db.Password,
            MaxPoolSize = maxPool,
            MinPoolSize = 1,
            Timeout = 15,
            CommandTimeout = 60,
            NoResetOnClose = viaPgBouncer,
        };
        return NpgsqlDataSource.Create(csb);
    }

    public async ValueTask DisposeAsync()
    {
        await _pgbouncerSource.DisposeAsync();
        await _directSource.DisposeAsync();
    }
}
