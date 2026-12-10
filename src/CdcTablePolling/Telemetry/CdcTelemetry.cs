using CdcTablePolling.Configuration;
using CdcTablePolling.Metrics;
using CdcTablePolling.Polling;
using CdcTablePolling.State;

namespace CdcTablePolling.Telemetry;

/// <summary>
/// Наблюдаемость арм'ы: счётчики, окно e2e-латентностей, состояние жизненного цикла и
/// сборка снимка для <c>GET /api/cdc/state</c>.
///
/// Зачем отдельный класс: чтение (SELECT → publish → advance) к этим данным не обращается,
/// а эндпоинт читает их из другого потока. Вся синхронизация сосредоточена здесь, в движке
/// на горячем пути локов нет.
///
/// Почему счётчики и e2e-окно — на Interlocked, без локов: публикация пачки идёт
/// параллельно (<c>Task.WhenAll</c> по сообщениям), поэтому инкременты и сэмплы e2e
/// приходят из многих потоков. Кольцевой буфер e2e (последние 4096 сэмплов) пишется
/// через Interlocked-индекс и Volatile-запись слота; снимок копирует его без лока —
/// для телеметрии достаточно, чтобы каждый слот был целым double.
///
/// Лок (<see cref="_lifecycleSync"/>) остался только на редком пути — смена состояния и
/// запоминание текста последней ошибки; там важна согласованность полей.
/// </summary>
internal sealed class CdcTelemetry
{
    private const int E2eWindowSize = 4096;
    private const string InitialState = "starting";

    private readonly CdcTablePollingOptions _options;
    private readonly CdcTablePollingMetrics? _metrics;

    private readonly object _lifecycleSync = new();
    private Lifecycle _lifecycle = new(InitialState, DateTimeOffset.UtcNow, null, null);

    // Кольцевой буфер e2e: пишется из параллельных продолжений публикации, читается снимком.
    private readonly double[] _e2eRing = new double[E2eWindowSize];
    private long _e2eCount;

    private long _messagesRead;
    private long _messagesDelivered;
    private long _readBatches;
    private long _publishBatches;
    private long _readErrors;
    private long _kafkaErrors;
    private long _retries;
    private long _reconnects;

    // Длительности храним в микросекундах (0 — «ещё не было»), чтобы обновлять их одним
    // Interlocked.Exchange: double в long-поле иначе требует unsafe-обмена битов.
    private long _lastReadMicros;
    private long _lastPublishMicros;

    public CdcTelemetry(CdcTablePollingOptions options, CdcTablePollingMetrics? metrics = null)
    {
        _options = options;
        _metrics = metrics;
    }

    /// <summary>Результат чтения пачки: счётчики чтения и длительность SELECT.</summary>
    public void OnBatchRead(int count, double readMs)
    {
        Interlocked.Increment(ref _readBatches);
        Interlocked.Add(ref _messagesRead, count);
        Interlocked.Exchange(ref _lastReadMicros, ToMicros(readMs));

        _metrics?.ReadBatchSize.Record(count);
        if (count > 0)
        {
            _metrics?.ReadBatchDurationMs.Record(readMs);
            _metrics?.MessagesRead.Add(count);
        }
    }

    /// <summary>Пачка опубликована целиком: счётчик пачек и длительность публикации.</summary>
    public void OnBatchPublished(int count, double publishMs)
    {
        Interlocked.Increment(ref _publishBatches);
        Interlocked.Exchange(ref _lastPublishMicros, ToMicros(publishMs));

        _metrics?.PublishBatchDurationMs.Record(publishMs);
        _metrics?.PublishBatchSize.Record(count);
    }

    /// <summary>Одно сообщение получило delivery report: счётчик, e2e-сэмпл, окно.</summary>
    public void OnMessageDelivered(double e2eMs)
    {
        Interlocked.Increment(ref _messagesDelivered);
        _metrics?.MessagesDelivered.Add(1);
        _metrics?.E2eLatencyMs.Record(e2eMs);

        var index = Interlocked.Increment(ref _e2eCount) - 1;
        Volatile.Write(ref _e2eRing[(int)(index % E2eWindowSize)], e2eMs);
    }

    /// <summary>
    /// Транзиентный сбой цикла: счётчики ошибок/ретраев и текст последней ошибки.
    /// Различаем Kafka и БД — это две разные ветки ретраев и два разных счётчика.
    /// </summary>
    public void OnTransientError(Exception exception, bool fromKafka)
    {
        Interlocked.Increment(ref _retries);
        _metrics?.Retries.Add(1);

        if (fromKafka)
        {
            Interlocked.Increment(ref _kafkaErrors);
            _metrics?.KafkaErrors.Add(1, new KeyValuePair<string, object?>("reason", "produce"));
            lock (_lifecycleSync)
                _lifecycle = _lifecycle with { LastKafkaError = exception.Message };
        }
        else
        {
            Interlocked.Increment(ref _readErrors);
            _metrics?.ReadErrors.Add(1, new KeyValuePair<string, object?>("reason", "transient"));
            if (exception is Npgsql.NpgsqlException)
                Interlocked.Increment(ref _reconnects);

            lock (_lifecycleSync)
                _lifecycle = _lifecycle with { LastError = exception.Message };
        }
    }

    /// <summary>Смена состояния жизненного цикла (то же значение — не событие).</summary>
    public void SetState(string state, int code)
    {
        lock (_lifecycleSync)
        {
            if (_lifecycle.State == state)
                return;
            _lifecycle = _lifecycle with { State = state, ChangedAt = DateTimeOffset.UtcNow };
        }

        _metrics?.ObserveState(code);
    }

    /// <summary>Снимок для HTTP-эндпоинта: конфигурация арм'ы, счётчики, перцентили e2e.</summary>
    public CdcStateSnapshot BuildSnapshot(OutboxPollingState? cursor, DateTimeOffset startedAtUtc)
    {
        string state;
        DateTimeOffset stateChangedAt;
        string? lastError;
        string? lastKafkaError;
        lock (_lifecycleSync)
        {
            state = _lifecycle.State;
            stateChangedAt = _lifecycle.ChangedAt;
            lastError = _lifecycle.LastError;
            lastKafkaError = _lifecycle.LastKafkaError;
        }

        var (p50, p95, p99) = Percentiles(CopyE2eWindow());

        return new CdcStateSnapshot
        {
            State = state,
            StartedAt = startedAtUtc,
            StateChangedAt = stateChangedAt,
            Config = new ConfigEcho
            {
                ConnectionMode = _options.Connection.Mode,
                BatchSize = _options.Polling.ClampBatchSize(),
                IdleBackoffLadderMs = IdleBackoff.LadderMs,
                IdleBackoffActiveWindowMs = (int)IdleBackoff.ActiveWindow.TotalMilliseconds,
                PartitionId = _options.Polling.PartitionId,
                KafkaBatchSize = _options.Kafka.ClampBatchSize(),
                KafkaTopic = _options.Kafka.Topic,
                KafkaBrokers = _options.Kafka.Brokers,
            },
            MessagesRead = Interlocked.Read(ref _messagesRead),
            MessagesDelivered = Interlocked.Read(ref _messagesDelivered),
            ReadBatches = Interlocked.Read(ref _readBatches),
            PublishBatches = Interlocked.Read(ref _publishBatches),
            ReadErrors = Interlocked.Read(ref _readErrors),
            KafkaErrors = Interlocked.Read(ref _kafkaErrors),
            Retries = Interlocked.Read(ref _retries),
            Reconnects = Interlocked.Read(ref _reconnects),
            LastProcessedTransactionId = cursor?.LastProcessedTransactionId,
            LastProcessedMessageId = cursor?.LastProcessedMessageId,
            LastReadMs = FromMicros(Interlocked.Read(ref _lastReadMicros)),
            LastPublishMs = FromMicros(Interlocked.Read(ref _lastPublishMicros)),
            E2eP50Ms = p50,
            E2eP95Ms = p95,
            E2eP99Ms = p99,
            LastError = lastError,
            LastKafkaError = lastKafkaError,
        };
    }

    /// <summary>
    /// Копия последних сэмплов e2e (не больше размера окна). Без лока: слот всегда
    /// содержит целый double (запись — Volatile, чтение — Volatile), а сэмпл, попавший
    /// в окно между чтением счётчика и копированием, для телеметрии не критичен.
    /// </summary>
    private double[] CopyE2eWindow()
    {
        var total = Interlocked.Read(ref _e2eCount);
        var size = (int)Math.Min(total, E2eWindowSize);
        var copy = new double[size];
        for (var i = 0; i < size; i++)
        {
            var index = (int)((total - size + i) % E2eWindowSize);
            copy[i] = Volatile.Read(ref _e2eRing[index]);
        }

        return copy;
    }

    private static (double P50, double P95, double P99) Percentiles(double[] values)
    {
        if (values.Length == 0)
            return (0, 0, 0);
        Array.Sort(values);
        return (At(values, 0.50), At(values, 0.95), At(values, 0.99));
    }

    private static double At(double[] sorted, double percentile)
    {
        var index = (int)Math.Ceiling(percentile * sorted.Length) - 1;
        return sorted[Math.Clamp(index, 0, sorted.Length - 1)];
    }

    private static long ToMicros(double ms) => (long)Math.Round(ms * 1000, MidpointRounding.AwayFromZero);

    private static double? FromMicros(long micros) => micros == 0 ? null : micros / 1000.0;

    private sealed record Lifecycle(string State, DateTimeOffset ChangedAt, string? LastError, string? LastKafkaError);
}
