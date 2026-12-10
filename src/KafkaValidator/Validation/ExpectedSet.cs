using System.Text.Json.Serialization;

namespace KafkaValidator.Validation;

/// <summary>
/// Ожидаемый набор id прогона: источник — Writer (GET /api/generation/results/ids)
/// или явные массивы в запросе (сохранённый на время теста набор, §15).
/// id — строка: у слотовых arm UUID, у table-polling десятичный bigint.
/// </summary>
public sealed record ExpectedSet(
    Guid RunId,
    IReadOnlySet<string> WrittenIds,
    IReadOnlySet<string> AmbiguousIds,
    IReadOnlySet<string> FailedIds,
    string Source)
{
    public const string SourceWriter = "writer";
    public const string SourceExplicit = "explicit";
}

/// <summary>Тело POST /api/validation/validate (camelCase из JSON).</summary>
public sealed class ValidateRequest
{
    /// <summary>Идентификатор прогона (body.runId записей Writer).</summary>
    public Guid? RunId { get; set; }

    /// <summary>
    /// true — ожидаемый набор взять у Writer (/api/generation/results/ids);
    /// действует только для ПОСЛЕДНЕГО завершённого прогона (при несовпадении
    /// runId — 409). Для старых прогонов передавайте сохранённые массивы явно.
    /// </summary>
    public bool FetchFromWriter { get; set; }

    public List<string>? WrittenIds { get; set; }

    public List<string>? AmbiguousIds { get; set; }

    public List<string>? FailedIds { get; set; }
}

/// <summary>Ответ Writer /api/generation/results/ids (RunIdsDto, camelCase).</summary>
public sealed record WriterRunIds(
    Guid RunId,
    int WrittenCount,
    int AmbiguousCount,
    int FailedCount,
    List<string> WrittenIds,
    List<string> AmbiguousIds,
    List<string> FailedIds);
