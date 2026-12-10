using System.Diagnostics;
using System.Globalization;
using CdcCommon;
using CdcKafka;
using CdcTablePolling.Configuration;
using CdcTablePolling.Metrics;
using CdcTablePolling.State;
using CdcTablePolling.Telemetry;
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
///
/// Телеметрия (счётчики, e2e-окно, состояние, снимок для HTTP) вынесена в
/// <see cref="CdcTelemetry"/>: к логике чтения она отношения не имеет, а её данные
/// читаются из другого потока — вся синхронизация живёт там, на горячем пути локов нет.
/// </summary>
public sealed class CdcTablePollingEngine : BackgroundService
{
    private readonly CdcTablePollingOptions _options;
    private readonly PollingStateStore _store;
    private readonly OutboxPollReader _reader;
    private readonly OutboxKafkaPublisher _publisher;
    private readonly CdcTelemetry _telemetry;
    private readonly ILogger<CdcTablePollingEngine> _logger;

    private readonly IdleBackoff _idleBackoff = new();
    private DateTimeOffset _lastDataAtUtc = DateTimeOffset.MinValue;

    private OutboxPollingState? _cursor;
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
        _logger = logger;
        _telemetry = new CdcTelemetry(options, metrics);
    }

    public DateTimeOffset StartedAtUtc { get; } = DateTimeOffset.UtcNow;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await InitializeWithRetryAsync(stoppingToken);
        _telemetry.SetState("running", CdcTablePollingMetrics.StateRunning);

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
                _telemetry.SetState("failed", CdcTablePollingMetrics.StateFailed);
                throw;
            }
            catch (PostgresException ex) when (IsSchemaMismatch(ex))
            {
                _logger.LogCritical(ex,
                    "arm table-polling: схема outbox_messages_polling/outbox_polling_state не соответствует ожидаемой; останавливаю сервис");
                _telemetry.SetState("failed", CdcTablePollingMetrics.StateFailed);
                throw;
            }
            catch (Exception ex)
            {
                await WaitOnTransientAsync(ex, stoppingToken);
            }
        }

        _telemetry.SetState("stopped", CdcTablePollingMetrics.StateStopped);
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

        _telemetry.OnBatchRead(batch.Count, readMs);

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

        var publishStarted = Stopwatch.GetTimestamp();
        await PublishAsync(batch, ct);
        var publishMs = Stopwatch.GetElapsedTime(publishStarted).TotalMilliseconds;
        _telemetry.OnBatchPublished(batch.Count, publishMs);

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
        _telemetry.OnMessageDelivered(e2eMs);
    }

    private async Task WaitOnTransientAsync(Exception exception, CancellationToken ct)
    {
        var delay = BackoffDelay(++_transientAttempts);
        string reason;
        if (exception is KafkaException)
        {
            reason = "kafka";
            _telemetry.OnTransientError(exception, fromKafka: true);
            _telemetry.SetState("waiting_kafka", CdcTablePollingMetrics.StateWaitingKafka);
        }
        else
        {
            reason = "database";
            _telemetry.OnTransientError(exception, fromKafka: false);
            _telemetry.SetState("waiting_database", CdcTablePollingMetrics.StateWaitingDatabase);
        }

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

    public CdcStateSnapshot GetSnapshot() => _telemetry.BuildSnapshot(_cursor, StartedAtUtc);
}
