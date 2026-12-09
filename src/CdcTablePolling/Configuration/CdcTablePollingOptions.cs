using CdcKafka;

namespace CdcTablePolling.Configuration;

/// <summary>
/// Конфигурация arm'ы table-polling (секция "CdcTablePolling", env-префикс CDCTABLEPOLLING__).
/// Один читатель читает outbox-таблицу SQL-запросом по курсору (transaction_id, id)
/// с отсечкой pg_snapshot_xmin, публикует в Kafka и сохраняет позицию только после
/// подтверждённой доставки пачки (at-least-once). Слот и publication не используются.
///   Polling.BatchSize        — LIMIT пачки;
///   Polling.PollIntervalMs   — пауза между неполными пачками (пустой опрос);
///   Polling.PartitionId      — идентификатор партиции в состоянии (в прогоне 0);
///   Kafka.BatchSize          — прикладной чанк публикации внутри пачки.
/// </summary>
public sealed class CdcTablePollingOptions
{
    public const string SectionName = "CdcTablePolling";

    public ConnectionOptions Connection { get; set; } = new();
    public PollingOptions Polling { get; set; } = new();
    public KafkaPublishOptions Kafka { get; set; } = new();
    public RetryOptions Retry { get; set; } = new();
}

public sealed class ConnectionOptions
{
    /// <summary>pgbouncer | direct (диагностическое прямое подключение к primary).</summary>
    public string Mode { get; set; } = "pgbouncer";

    public EndpointOptions Pgbouncer { get; set; } = new() { Host = "pgbouncer", Port = 6432 };
    public EndpointOptions Direct { get; set; } = new() { Host = "haproxy", Port = 5432 };
    public DatabaseOptions Database { get; set; } = new();
}

public sealed class EndpointOptions
{
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 5432;
}

public sealed class DatabaseOptions
{
    public string Name { get; set; } = "outbox";
    public string Username { get; set; } = "sys_poll_reader";
    public string Password { get; set; } = "";
}

public sealed class PollingOptions
{
    public int BatchSize { get; set; } = 1000;

    public int PollIntervalMs { get; set; } = 100;

    public int PartitionId { get; set; }

    public int ClampBatchSize() => Math.Clamp(BatchSize, 1, 10_000);

    public int ClampPollIntervalMs() => Math.Clamp(PollIntervalMs, 1, 60_000);
}

public sealed class RetryOptions
{
    public int BaseDelayMs { get; set; } = 250;
    public int MaxDelayMs { get; set; } = 5000;
}
