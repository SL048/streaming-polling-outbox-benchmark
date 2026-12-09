namespace CdcTablePolling.State;

/// <summary>
/// Сохранение позиции не изменило ни одной строки: в БД уже лежит позиция не меньше
/// предлагаемой. При одном читателе это означает внешнее вмешательство в состояние —
/// арм'а останавливается (терминально), продолжение скрыло бы рассогласование.
/// </summary>
public sealed class PollingStateConflictException(string message) : Exception(message);
