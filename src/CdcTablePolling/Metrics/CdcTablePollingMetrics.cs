using System.Diagnostics.Metrics;

namespace CdcTablePolling.Metrics;

/// <summary>
/// Метрики arm'ы table-polling, System.Diagnostics.Metrics → OTel → Prometheus (pull, /metrics).
/// Имена зеркалят cdc_competing.*/cdc_polling.* с префиксом arm'а cdc_table_polling.
/// LSN/WAL-метрик нет — arm работает с таблицей, а не со слотом.
/// Кардинальность фиксированная: message id не используется как label.
/// </summary>
public sealed class CdcTablePollingMetrics : IDisposable
{
    public const string MeterName = "StreamingPollingOutbox.CdcTablePolling";

    private readonly Meter _meter = new(MeterName);

    private int _stateCode = StateStarting;

    // Числовые коды состояний стабильны и совпадают с остальными arm'ами.
    public const int StateStarting = 0;
    public const int StateRunning = 1;
    public const int StateWaitingDatabase = 2;
    public const int StateWaitingKafka = 3;
    public const int StateErrorSlot = 4;   // не используется (слота нет) — код зарезервирован
    public const int StateStopped = 5;
    public const int StateFailed = 6;

    public Counter<long> MessagesRead { get; }
    public Counter<long> MessagesDelivered { get; }
    public Counter<long> ReadErrors { get; }
    public Counter<long> KafkaErrors { get; }
    public Counter<long> Retries { get; }
    public Counter<long> Reconnects { get; }
    public Histogram<double> ReadBatchDurationMs { get; }
    public Histogram<double> ReadBatchSize { get; }
    public Histogram<double> PublishBatchDurationMs { get; }
    public Histogram<double> PublishBatchSize { get; }
    public Histogram<double> E2eLatencyMs { get; }

    public CdcTablePollingMetrics()
    {
        MessagesRead = _meter.CreateCounter<long>(
            "cdc_table_polling.messages_read", description: "Сообщения, прочитанные SQL-запросом по курсору");
        MessagesDelivered = _meter.CreateCounter<long>(
            "cdc_table_polling.messages_delivered", description: "Сообщения с подтверждённой Kafka-доставкой (delivery report)");
        ReadErrors = _meter.CreateCounter<long>(
            "cdc_table_polling.read_errors", description: "Ошибки чтения/сохранения позиции: reason=transient|fatal");
        KafkaErrors = _meter.CreateCounter<long>(
            "cdc_table_polling.kafka_errors", description: "Ошибки публикации в Kafka: reason=timeout|produce|other");
        Retries = _meter.CreateCounter<long>(
            "cdc_table_polling.retries", description: "Повторные циклы после ошибок чтения/публикации");
        Reconnects = _meter.CreateCounter<long>(
            "cdc_table_polling.reconnects", description: "Повторные подключения к БД после транзиентных сбоев");
        ReadBatchDurationMs = _meter.CreateHistogram<double>(
            "cdc_table_polling.read_batch_duration", unit: "ms", description: "Длительность SQL-чтения пачки");
        ReadBatchSize = _meter.CreateHistogram<double>(
            "cdc_table_polling.read_batch_size", description: "Размер прочитанной пачки (строк)");
        PublishBatchDurationMs = _meter.CreateHistogram<double>(
            "cdc_table_polling.publish_batch_duration", unit: "ms", description: "Длительность публикации пачки в Kafka (до ack всей пачки)");
        PublishBatchSize = _meter.CreateHistogram<double>(
            "cdc_table_polling.publish_batch_size", description: "Размер опубликованной пачки (сообщений)");
        E2eLatencyMs = _meter.CreateHistogram<double>(
            "cdc_table_polling.e2e_latency", unit: "ms", description: "End-to-end latency: created_at → Kafka delivery report");

        _meter.CreateObservableGauge<int>(
            "cdc_table_polling.state",
            () => _stateCode,
            description: "Состояние сервиса: 0=starting 1=running 2=waiting_database 3=waiting_kafka 4=error_slot(не используется) 5=stopped 6=failed");
    }

    public void ObserveState(int code) => _stateCode = code;

    public void Dispose() => _meter.Dispose();
}
