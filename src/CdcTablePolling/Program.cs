using CdcKafka;
using CdcTablePolling.Configuration;
using CdcTablePolling.Metrics;
using CdcTablePolling.Polling;
using CdcTablePolling.State;
using Microsoft.Extensions.Options;
using OpenTelemetry.Metrics;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOptions<CdcTablePollingOptions>()
    .BindConfiguration(CdcTablePollingOptions.SectionName);
builder.Services.AddSingleton(sp => sp.GetRequiredService<IOptions<CdcTablePollingOptions>>().Value);

builder.Services.AddSingleton<CdcTablePollingMetrics>();
builder.Services.AddSingleton<PollingStateStore>();
builder.Services.AddSingleton<OutboxPollReader>();

// Публикация: чистый Confluent.Kafka (общий CdcKafka, как у остальных arm);
// topic НЕ создаётся автоматически (requirements.md 3.2: topic создаёт kafka-init)
builder.Services.AddSingleton(sp => sp.GetRequiredService<IOptions<CdcTablePollingOptions>>().Value.Kafka);
builder.Services.AddSingleton<OutboxKafkaPublisher>();

builder.Services.AddSingleton<CdcTablePollingEngine>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<CdcTablePollingEngine>());

builder.Services.AddOpenTelemetry()
    .WithMetrics(m => m
        .AddMeter(CdcTablePollingMetrics.MeterName)
        .AddRuntimeInstrumentation()
        .AddPrometheusExporter());

var app = builder.Build();

var cfg = app.Services.GetRequiredService<IOptions<CdcTablePollingOptions>>().Value;
app.Logger.LogInformation(
    "CDC table-polling запускается; режим подключения: {Mode}; brokers: {Brokers}; БД: {Db} user={User} passSet={PassSet}; batch={Batch} idleBackoffMs={Backoff} activeWindowMs={Window} partition={Partition}",
    cfg.Connection.Mode, cfg.Kafka.Brokers, cfg.Connection.Database.Name,
    cfg.Connection.Database.Username, !string.IsNullOrEmpty(cfg.Connection.Database.Password),
    cfg.Polling.ClampBatchSize(), string.Join('/', IdleBackoff.LadderMs),
    (int)IdleBackoff.ActiveWindow.TotalMilliseconds, cfg.Polling.PartitionId);

// ---------- Наблюдение ----------

app.MapGet("/api/cdc/state", (CdcTablePollingEngine engine) => Results.Ok(engine.GetSnapshot()));

app.MapGet("/health", () => Results.Ok(new { status = "Healthy" }));

// ready = процесс жив и БД отвечает (слота у arm нет — работает с таблицей)
app.MapGet("/ready", async (PollingStateStore store) =>
{
    try
    {
        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        await store.ProbeAsync(timeoutCts.Token);
        return Results.Ok(new { status = "Ready" });
    }
    catch (Exception ex)
    {
        return Results.Problem(title: "Not Ready", detail: ex.Message, statusCode: 503);
    }
});

app.MapPrometheusScrapingEndpoint(); // /metrics — pull для Prometheus

await app.RunAsync();
