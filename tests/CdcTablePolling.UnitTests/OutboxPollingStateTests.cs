using System.Reflection;
using CdcTablePolling.Polling;
using CdcTablePolling.State;
using Shouldly;
using Xunit;
namespace CdcTablePolling.UnitTests;

/// <summary>
/// Контракт состояния arm'ы table-polling (docs/requirements-table-polling-arm.md):
/// ровно три поля, Initialize/Advance, валидация монотонности внутри Advance,
/// никаких приведений xid8 к тексту в SQL; курсор читается сравнением строк
/// с sentinel-парой (0, 0) для первого прохода.
/// </summary>
public sealed class OutboxPollingStateTests
{
    [Fact]
    public void Initialize_LeavesCursorEmpty()
    {
        var state = OutboxPollingState.Initialize(partitionId: 3);

        state.PartitionId.ShouldBe(3);
        state.LastProcessedTransactionId.ShouldBeNull();
        state.LastProcessedMessageId.ShouldBeNull();
    }

    [Fact]
    public void Advance_SetsBothCursorFields()
    {
        var state = OutboxPollingState.Initialize(0).Advance(transactionId: 10, messageId: 42);

        state.LastProcessedTransactionId.ShouldBe(10UL);
        state.LastProcessedMessageId.ShouldBe(42L);
        state.PartitionId.ShouldBe(0);
    }

    [Theory]
    [InlineData(10UL, 42L)]  // тот же xid, тот же id — курсор не двигается
    [InlineData(10UL, 41L)]  // тот же xid, меньший id
    [InlineData(9UL, 100L)]  // меньший xid
    public void Advance_RejectsNonAdvancingCursor(ulong transactionId, long messageId)
    {
        var state = OutboxPollingState.Initialize(0).Advance(transactionId: 10, messageId: 42);

        Should.Throw<InvalidOperationException>(() => state.Advance(transactionId, messageId));
    }

    [Fact]
    public void Advance_AllowsGreaterTransactionWithSmallerMessageId()
    {
        var state = OutboxPollingState.Initialize(0).Advance(transactionId: 10, messageId: 100);

        var advanced = state.Advance(transactionId: 11, messageId: 1);

        advanced.LastProcessedTransactionId.ShouldBe(11UL);
        advanced.LastProcessedMessageId.ShouldBe(1L);
    }

    [Fact]
    public void State_HasExactlyThreeCursorFields()
    {
        var fields = typeof(OutboxPollingState)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Select(p => p.Name)
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToArray();

        fields.ShouldBe(new[] { "LastProcessedMessageId", "LastProcessedTransactionId", "PartitionId" });
    }

    [Fact]
    public void BatchSql_UsesRowComparisonAndSnapshotXminCut()
    {
        var sql = ConstantOf(typeof(OutboxPollReader), "BatchSql");

        sql.ShouldContain("ORDER BY transaction_id, id");
        sql.ShouldContain("transaction_id < pg_snapshot_xmin(pg_current_snapshot())");
        // Курсор — сравнение строк: только оно попадает в Index Cond составного индекса.
        sql.ShouldContain("(transaction_id, id) > ($1, $2)");
        // Nullable-ветка (три ветви через OR) удалена: планировщик не сводил её к диапазону
        // и дрейп бэклога деградировал квадратично.
        sql.ShouldNotContain("IS NULL");
    }

    [Fact]
    public void Sql_DoesNotCastXid8ToText()
    {
        var batchSql = ConstantOf(typeof(OutboxPollReader), "BatchSql");
        var advanceSql = ConstantOf(typeof(PollingStateStore), "AdvanceSql");

        foreach (var sql in new[] { batchSql, advanceSql })
        {
            sql.ShouldNotContain("::text");
            sql.ShouldNotContain("::xid8");
        }
    }

    [Fact]
    public void IdleBackoff_ActiveStream_WaitsTenMsWithoutEscalation()
    {
        var backoff = new IdleBackoff();

        for (var i = 0; i < 5; i++)
            backoff.NextDelayMs(TimeSpan.FromMilliseconds(100)).ShouldBe(10);
    }

    [Fact]
    public void IdleBackoff_IdleStream_UsesLadderCappedAt200()
    {
        var backoff = new IdleBackoff();
        var idle = TimeSpan.FromSeconds(3);

        var delays = Enumerable.Range(0, 6).Select(_ => backoff.NextDelayMs(idle)).ToArray();

        delays.ShouldBe(new[] { 50, 100, 150, 200, 200, 200 });
    }

    [Fact]
    public void IdleBackoff_DataResetsLadderAndWindow()
    {
        var backoff = new IdleBackoff();
        var idle = TimeSpan.FromSeconds(3);
        backoff.NextDelayMs(idle); // 50
        backoff.NextDelayMs(idle); // 100

        backoff.Reset();
        backoff.NextDelayMs(TimeSpan.FromMilliseconds(10)).ShouldBe(10);
        backoff.NextDelayMs(idle).ShouldBe(50);
    }

    private static string ConstantOf(Type type, string name) =>
        (string)type.GetField(name, BindingFlags.NonPublic | BindingFlags.Static)!.GetRawConstantValue()!;
}
