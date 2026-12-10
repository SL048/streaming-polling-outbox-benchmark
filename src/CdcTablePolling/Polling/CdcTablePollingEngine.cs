using System.Diagnostics;
using System.Globalization;
using CdcCommon;
using CdcKafka;
using CdcTablePolling.Configuration;
using CdcTablePolling.Metrics;
using CdcTablePolling.State;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace CdcTablePolling.Polling;

/// <summary>
/// Единственный читатель arm'ы table-polling: цикл «прочитать пачку → опубликовать →
/// сохранить позицию». Позиция сохраняется только после подтверждённой доставки
/// всей пачки (at-least-once). Единственные терминальные исходы — конфликт состояния
/// (в БД позиция не меньше предлагаемой) и несоответствие схемы: арм'а останавливается,
/// ретраи и «принятие чужой позиции» запрещены контрактом.
/// </summary>
public sealed class CdcTablePollingEngine : BackgroundService
{
    private const int E2eWindowSize = 4096;

    private readonly CdcTablePollingOptions _options;
    private readonly PollingStateStore _store;
    private readonly OutboxPollReader _reader;
    private readonly OutboxKafkaPublisher _publisher;
    private readonly CdcTablePollingMetrics _metrics;
    private readonly ILogger<CdcTablePollingEngine> _logger;

    private readonly object _sync = new();
    private readonly Queue<double> _e2eWindow = new();
    private readonly IdleBackoff _idleBackoff = new();
    private DateTimeOffset _lastDataAtUtc = DateTimeOffset.MinValue;

    private OutboxPollingState? _cursor;
    private string _state = "starting";
    private DateTimeOffset _stateChangedAt = DateTimeOffset.UtcNow;
    private string? _lastError;
    private string? _lastKafkaError;
    private long _messagesRead;
    private long _messagesDelivered;
    private long _readBatches;
    private long _publishBatches;
    private long _readErrors;
    private long _kafkaErrors;
    private long _retries;
    private long _reconnects;
    private double? _lastReadMs;
    private double? _lastPublishMs;
    private int _transientAttempts;

    public CdcTablePollingEngine(
        CdcTablePollingOptions options,
        PollingStateStore store,
        OutboxPollReader reader,
        OutboxKafkaPublisher publisher,
        CdcTablePollingMetrics metrics,
        ILogger<CdcTablePollingEngine> logger)
    {
        _options = options;
        _store = store;
        _reader = reader;
        _publisher = publisher;
        _metrics = metrics;
        _logger = logger;
    }

    public DateTimeOffset StartedAtUtc { get; } = DateTimeOffset.UtcNow;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await InitializeWithRetryAsync(stoppingToken);
        SetState("running", CdcTablePollingMetrics.StateRunning);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RunCycleAsync(stoppingToken);
                _transientAttempts = 0;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (PollingStateConflictException ex)
            {
                _logger.LogCritical(ex,
                    "arm table-polling: позиция не сохранена — в БД уже не меньше; останавливаю сервис");
                SetState("failed", CdcTablePollingMetrics.StateFailed);
                throw;
            }
            catch (PostgresException ex) when (IsSchemaMismatch(ex))
            {
                _logger.LogCritical(ex,
                    "arm table-polling: схема outbox_messages_polling/outbox_polling_state не соответствует ожидаемой; останавливаю сервис");
                SetState("failed", CdcTablePollingMetrics.StateFailed);
                throw;
            }
            catch (Exception ex)
            {
                await WaitOnTransientAsync(ex, stoppingToken);
            }
        }

        SetState("stopped", CdcTablePollingMetrics.StateStopped);
    }

    private async Task InitializeWithRetryAsync(CancellationToken ct)
    {
        var partitionId = _options.Polling.PartitionId;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                _cursor = await _store.LoadAsync(partitionId, ct) ?? OutboxPollingState.Initialize(partitionId);
                _logger.LogInformation(
                    "arm table-polling: старт с позиции ({TransactionId}, {MessageId})",
                    _cursor.LastProcessedTransactionId?.ToString(CultureInfo.InvariantCulture) ?? "null",
                    _cursor.LastProcessedMessageId?.ToString(CultureInfo.InvariantCulture) ?? "null");
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                await WaitOnTransientAsync(ex, ct);
            }
        }
    }

    private async Task RunCycleAsync(CancellationToken ct)
    {
        var cursor = _cursor ?? throw new InvalidOperationException("курсор не инициализирован");

        var readStarted = Stopwatch.GetTimestamp();
        var batch = await _reader.ReadBatchAsync(cursor, ct);
        var readMs = Stopwatch.GetElapsedTime(readStarted).TotalMilliseconds;

        _metrics.ReadBatchSize.Record(batch.Count);
        lock (_sync)
        {
            _readBatches++;
            _lastReadMs = readMs;
        }

        if (batch.Count == 0)
        {
            // Пустой опрос: очередь разобрана (или ближайшая транзакция ещё не закоммичена —
            // её строки не видны из-за отсечки по xmin). Пауза зависит от того, как давно
            // были данные: активный поток — 10 мс, реальный простой — лестница до 200 мс.
            var sinceLastData = DateTimeOffset.UtcNow - _lastDataAtUtc;
            await Task.Delay(_idleBackoff.NextDelayMs(sinceLastData), ct);
            return;
        }

        _lastDataAtUtc = DateTimeOffset.UtcNow;
        _idleBackoff.Reset();

        _metrics.ReadBatchDurationMs.Record(readMs);
        _metrics.MessagesRead.Add(batch.Count);
        lock (_sync) _messagesRead += batch.Count;

        var publishStarted = Stopwatch.GetTimestamp();
        await PublishAsync(batch, ct);
        var publishMs = Stopwatch.GetElapsedTime(publishStarted).TotalMilliseconds;
        _metrics.PublishBatchDurationMs.Record(publishMs);
        _metrics.PublishBatchSize.Record(batch.Count);
        lock (_sync)
        {
            _publishBatches++;
            _lastPublishMs = publishMs;
        }

        var last = batch[^1];
        var next = cursor.Advance(last.TransactionId, last.MessageId);
        if (!await _store.TryAdvanceAsync(next, ct))
        {
            throw new PollingStateConflictException(
                $"позиция ({last.TransactionId}, {last.MessageId}) не сохранена: " +
                "в public.outbox_polling_state уже лежит позиция не меньше предлагаемой");
        }

        _cursor = next;

        // Паузы после непустой пачки НЕТ намеренно: строки были, значит следующий
        // диапазон, скорее всего, тоже непустой — читаем сразу и не добавляем
        // к латентности фиксированный интервал.
    }

    private async Task PublishAsync(IReadOnlyList<PollingOutboxMessage> batch, CancellationToken ct)
    {
        var chunkSize = _options.Kafka.ClampBatchSize();
        for (var offset = 0; offset < batch.Count; offset += chunkSize)
        {
            var count = Math.Min(chunkSize, batch.Count - offset);
            var tasks = new Task[count];
            for (var i = 0; i < count; i++)
            {
                var message = batch[offset + i];
                var envelope = new OutboxEvent(
                    Id: message.MessageId.ToString(CultureInfo.InvariantCulture),
                    Topic: message.Topic,
                    BodyJson: message.BodyJson,
                    CreatedAtUtc: message.CreatedAtUtc,
                    CommitLsn: Lsn.Zero,
                    Xid: 0);
                tasks[i] = PublishOneAsync(envelope, message.CreatedAtUtc, ct);
            }

            await Task.WhenAll(tasks);
        }

        _logger.LogDebug(
            "arm table-polling: опубликовано {Count} сообщений, курсор ({TransactionId}, {MessageId})",
            batch.Count,
            batch[^1].TransactionId.ToString(CultureInfo.InvariantCulture),
            batch[^1].MessageId.ToString(CultureInfo.InvariantCulture));
    }

    private async Task PublishOneAsync(OutboxEvent envelope, DateTimeOffset createdAtUtc, CancellationToken ct)
    {
        await _publisher.ProduceAsync(envelope, ct);
        var e2eMs = (DateTimeOffset.UtcNow - createdAtUtc).TotalMilliseconds;
        _metrics.E2eLatencyMs.Record(e2eMs);
        _metrics.MessagesDelivered.Add(1);
        lock (_sync)
        {
            _messagesDelivered++;
            _e2eWindow.Enqueue(e2eMs);
            while (_e2eWindow.Count > E2eWindowSize)
                _e2eWindow.Dequeue();
        }
    }

    private async Task WaitOnTransientAsync(Exception exception, CancellationToken ct)
    {
        var delay = BackoffDelay(++_transientAttempts);
        string reason;
        if (exception is KafkaException)
        {
            reason = "kafka";
            _metrics.KafkaErrors.Add(1, new KeyValuePair<string, object?>("reason", "produce"));
            lock (_sync)
            {
                _kafkaErrors++;
                _lastKafkaError = exception.Message;
            }
            SetState("waiting_kafka", CdcTablePollingMetrics.StateWaitingKafka);
        }
        else
        {
            reason = "database";
            _metrics.ReadErrors.Add(1, new KeyValuePair<string, object?>("reason", "transient"));
            lock (_sync)
            {
                _readErrors++;
                _lastError = exception.Message;
                if (exception is NpgsqlException)
                    _reconnects++;
            }
            SetState("waiting_database", CdcTablePollingMetrics.StateWaitingDatabase);
        }

        _metrics.Retries.Add(1);
        lock (_sync) _retries++;

        _logger.LogError(exception,
            "arm table-polling: сбой ({Reason}), повтор через {DelayMs:F0} мс (попытка {Attempt})",
            reason, delay.TotalMilliseconds, _transientAttempts);

        try
        {
            await Task.Delay(delay, ct);
        }
        catch (OperationCanceledException)
        {
            // штатная остановка
        }
    }

    private TimeSpan BackoffDelay(int attempt)
    {
        var baseMs = Math.Max(50, _options.Retry.BaseDelayMs);
        var maxMs = Math.Max(baseMs, _options.Retry.MaxDelayMs);
        var ms = Math.Min(maxMs, baseMs * Math.Pow(2, Math.Min(attempt - 1, 10)));
        return TimeSpan.FromMilliseconds(ms);
    }

    private static bool IsSchemaMismatch(PostgresException exception) =>
        exception.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn;

    private void SetState(string state, int code)
    {
        lock (_sync)
        {
            if (_state == state)
                return;
            _state = state;
            _stateChangedAt = DateTimeOffset.UtcNow;
        }
        _metrics.ObserveState(code);
    }

    public CdcStateSnapshot GetSnapshot()
    {
        long messagesRead, messagesDelivered, readBatches, publishBatches, readErrors, kafkaErrors, retries, reconnects;
        double? lastReadMs, lastPublishMs;
        string state;
        DateTimeOffset stateChangedAt;
        string? lastError, lastKafkaError;
        ulong? lastTransactionId;
        long? lastMessageId;
        double[] e2e;

        lock (_sync)
        {
            messagesRead = _messagesRead;
            messagesDelivered = _messagesDelivered;
            readBatches = _readBatches;
            publishBatches = _publishBatches;
            readErrors = _readErrors;
            kafkaErrors = _kafkaErrors;
            retries = _retries;
            reconnects = _reconnects;
            lastReadMs = _lastReadMs;
            lastPublishMs = _lastPublishMs;
            state = _state;
            stateChangedAt = _stateChangedAt;
            lastError = _lastError;
            lastKafkaError = _lastKafkaError;
            lastTransactionId = _cursor?.LastProcessedTransactionId;
            lastMessageId = _cursor?.LastProcessedMessageId;
            e2e = _e2eWindow.ToArray();
        }

        var (p50, p95, p99) = Percentiles(e2e);
        return new CdcStateSnapshot
        {
            State = state,
            StartedAt = StartedAtUtc,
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
            MessagesRead = messagesRead,
            MessagesDelivered = messagesDelivered,
            ReadBatches = readBatches,
            PublishBatches = publishBatches,
            ReadErrors = readErrors,
            KafkaErrors = kafkaErrors,
            Retries = retries,
            Reconnects = reconnects,
            LastProcessedTransactionId = lastTransactionId,
            LastProcessedMessageId = lastMessageId,
            LastReadMs = lastReadMs,
            LastPublishMs = lastPublishMs,
            E2eP50Ms = p50,
            E2eP95Ms = p95,
            E2eP99Ms = p99,
            LastError = lastError,
            LastKafkaError = lastKafkaError,
        };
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
}
