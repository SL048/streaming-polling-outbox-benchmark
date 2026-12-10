namespace CdcCommon;

/// <summary>
/// Одно пользовательское сообщение outbox, извлечённое из Insert-записи pgoutput
/// (Delete-записи события не порождают — Writer делает INSERT+DELETE в одной
/// транзакции, CDC игнорирует Delete). CommitLsn — позиция Commit-записи
/// транзакции (строчный LSN из peek): до неё подтверждается слот после доставки.
/// Id — строковая идентичность: у слотовых arm это UUID (id строки uuid-таблицы),
/// у arm table-polling — десятичный bigint; конверт и валидатор работают с id
/// как со строкой, чтобы сравнивать арм'ы с разными типами идентификатора.
/// </summary>
public sealed record OutboxEvent(
    string Id,
    string Topic,
    string BodyJson,
    DateTimeOffset CreatedAtUtc,
    Lsn CommitLsn,
    uint Xid);
