namespace CdcTablePolling.Polling;

/// <summary>
/// Снимок состояния для GET /api/cdc/state. Имена полей совместимы с harness'ом
/// бенчмарка: state/messagesDelivered/messagesRead/readErrors/kafkaErrors/retries/
/// reconnects/e2e*. LSN/WAL-полей нет — arm работает с таблицей, а не со слотом
/// (walLagBytes в сэмплере для отсутствующего ключа получает 0).
/// </summary>
public sealed class CdcStateSnapshot
{
    public string State { get; init; } = "";
    public DateTimeOffset StartedAt { get; init; }
    public DateTimeOffset? StateChangedAt { get; init; }
    public ConfigEcho Config { get; init; } = new();

    public long MessagesRead { get; init; }
    public long MessagesDelivered { get; init; }
    public long ReadBatches { get; init; }
    public long PublishBatches { get; init; }
    public long ReadErrors { get; init; }
    public long KafkaErrors { get; init; }
    public long Retries { get; init; }
    public long Reconnects { get; init; }

    public ulong? LastProcessedTransactionId { get; init; }
    public long? LastProcessedMessageId { get; init; }

    public double? LastReadMs { get; init; }
    public double? LastPublishMs { get; init; }
    public double E2eP50Ms { get; init; }
    public double E2eP95Ms { get; init; }
    public double E2eP99Ms { get; init; }

    public string? LastError { get; init; }
    public string? LastKafkaError { get; init; }
}

public sealed class ConfigEcho
{
    public string ConnectionMode { get; init; } = "";
    public int BatchSize { get; init; }
    public int[] IdleBackoffLadderMs { get; init; } = [];
    public int IdleBackoffActiveWindowMs { get; init; }
    public int PartitionId { get; init; }
    public int KafkaBatchSize { get; init; }
    public string KafkaTopic { get; init; } = "";
    public string KafkaBrokers { get; init; } = "";
}
