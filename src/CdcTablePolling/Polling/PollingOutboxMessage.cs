namespace CdcTablePolling.Polling;

/// <summary>
/// Outbox-сообщение, прочитанное SQL-запросом arm'ы table-polling.
/// MessageId — bigint id строки (выдан БД при вставке); TransactionId — xid8
/// транзакции, вставившей строку (курсорная колонка).
/// </summary>
public sealed record PollingOutboxMessage(
    long MessageId,
    ulong TransactionId,
    string Topic,
    string BodyJson,
    DateTimeOffset CreatedAtUtc);
