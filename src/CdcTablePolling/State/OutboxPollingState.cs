namespace CdcTablePolling.State;

/// <summary>
/// Состояние читателя arm'ы table-polling: докуда очередь подтверждённо опубликована.
/// Ровно три поля курсора; updated_at — колонка таблицы состояния, а не поле модели
/// (её проставляет хранилище при каждом реальном продвижении).
/// </summary>
public sealed record OutboxPollingState(
    int PartitionId,
    ulong? LastProcessedTransactionId,
    long? LastProcessedMessageId)
{
    /// <summary>Начальное состояние: ничего не прочитано (курсор NULL).</summary>
    public static OutboxPollingState Initialize(int partitionId) =>
        new(partitionId, null, null);

    /// <summary>
    /// Продвинуть курсор. Валидация монотонности живёт здесь — отдельный метод
    /// Validate избыточен: непродвигающий курсор — ошибка вызывающего, а не
    /// состояние, которое нужно проверять на каждой операции.
    /// </summary>
    /// <exception cref="InvalidOperationException">Курсор не продвигается.</exception>
    public OutboxPollingState Advance(ulong transactionId, long messageId)
    {
        if (LastProcessedTransactionId is { } currentTransactionId)
        {
            var currentMessageId = LastProcessedMessageId ?? long.MinValue;
            if (transactionId < currentTransactionId
                || (transactionId == currentTransactionId && messageId <= currentMessageId))
            {
                throw new InvalidOperationException(
                    $"Курсор не продвигается: ({transactionId}, {messageId}) " +
                    $"не больше ({currentTransactionId}, {currentMessageId}).");
            }
        }

        return this with
        {
            LastProcessedTransactionId = transactionId,
            LastProcessedMessageId = messageId,
        };
    }
}
