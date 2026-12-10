using CdcTablePolling.Configuration;
using CdcTablePolling.Metrics;
using CdcTablePolling.State;
using CdcTablePolling.Telemetry;
using Shouldly;
using Xunit;

namespace CdcTablePolling.UnitTests;

/// <summary>
/// Телеметрия вынесена из движка: счётчики инкрементируются из параллельных продолжений
/// публикации, e2e-окно — кольцевой буфер последних сэмплов, снимок собирается для HTTP.
/// </summary>
public sealed class CdcTelemetryTests
{
    private static CdcTelemetry NewTelemetry() => new(new CdcTablePollingOptions());

    [Fact]
    public void Counters_AccumulateUnderParallelDeliveries()
    {
        var telemetry = NewTelemetry();

        Parallel.For(0, 10_000, _ => telemetry.OnMessageDelivered(1.0));

        telemetry.BuildSnapshot(cursor: null, DateTimeOffset.UtcNow)
            .MessagesDelivered.ShouldBe(10_000);
    }

    [Fact]
    public void E2eWindow_KeepsOnlyLastSamples()
    {
        var telemetry = NewTelemetry();
        for (var i = 0; i < 4_096; i++)
            telemetry.OnMessageDelivered(1.0);
        for (var i = 0; i < 512; i++)
            telemetry.OnMessageDelivered(100.0);

        var snapshot = telemetry.BuildSnapshot(null, DateTimeOffset.UtcNow);

        snapshot.E2eP50Ms.ShouldBe(1.0);
        snapshot.E2eP95Ms.ShouldBe(100.0);
    }

    [Fact]
    public void Snapshot_ReportsCursorAndDurations()
    {
        var telemetry = NewTelemetry();
        telemetry.OnBatchRead(count: 10, readMs: 1.5);
        telemetry.OnBatchPublished(count: 10, publishMs: 2.25);

        var snapshot = telemetry.BuildSnapshot(
            OutboxPollingState.Initialize(partitionId: 0).Advance(42UL, 7L),
            DateTimeOffset.UtcNow);

        snapshot.MessagesRead.ShouldBe(10);
        snapshot.ReadBatches.ShouldBe(1);
        snapshot.PublishBatches.ShouldBe(1);
        snapshot.LastReadMs.ShouldBe(1.5);
        snapshot.LastPublishMs.ShouldBe(2.25);
        snapshot.LastProcessedTransactionId.ShouldBe(42UL);
        snapshot.LastProcessedMessageId.ShouldBe(7L);
    }

    [Fact]
    public void TransientError_RecordsCountersAndLastError()
    {
        var telemetry = NewTelemetry();

        telemetry.OnTransientError(new Npgsql.NpgsqlException("db down"), fromKafka: false);

        var snapshot = telemetry.BuildSnapshot(null, DateTimeOffset.UtcNow);
        snapshot.Retries.ShouldBe(1);
        snapshot.ReadErrors.ShouldBe(1);
        snapshot.Reconnects.ShouldBe(1);
        snapshot.KafkaErrors.ShouldBe(0);
        snapshot.LastError.ShouldBe("db down");
    }

    [Fact]
    public void SetState_TracksLifecycle()
    {
        var telemetry = NewTelemetry();
        telemetry.SetState("running", CdcTablePollingMetrics.StateRunning);
        var running = telemetry.BuildSnapshot(null, DateTimeOffset.UtcNow);

        telemetry.SetState("stopped", CdcTablePollingMetrics.StateStopped);
        var stopped = telemetry.BuildSnapshot(null, DateTimeOffset.UtcNow);

        running.State.ShouldBe("running");
        stopped.State.ShouldBe("stopped");
        running.StateChangedAt.ShouldNotBeNull();
        stopped.StateChangedAt.ShouldNotBeNull();
        stopped.StateChangedAt!.Value.ShouldBeGreaterThanOrEqualTo(running.StateChangedAt!.Value);
    }

    [Fact]
    public void ConfigEcho_ExposesBackoffLadder()
    {
        var snapshot = NewTelemetry().BuildSnapshot(null, DateTimeOffset.UtcNow);

        snapshot.Config.IdleBackoffLadderMs.ShouldBe(new[] { 10, 50, 100, 150, 200 });
        snapshot.Config.IdleBackoffActiveWindowMs.ShouldBe(2_000);
    }
}
