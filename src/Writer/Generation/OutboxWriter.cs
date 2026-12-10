using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Text;
using Npgsql;
using NpgsqlTypes;
using Writer.Configuration;

namespace Writer.Generation;

public enum BatchOutcome
{
    /// <summary>Commit подтверждён в этой попытке.</summary>
    Committed,
    /// <summary>Unique violation по PK на повторной попытке — доказательство, что «неоднозначный» commit прошлой попытки прошёл.</summary>
    AlreadyCommitted,
    /// <summary>Остановка (stop/shutdown) во время ожидания ретрая — исход commit не определён (ambiguous).</summary>
    Cancelled,
    /// <summary>Нетранзиентная ошибка SQL — повтор бессмыслен.</summary>
    Fatal,
}

public sealed record BatchResult(
    BatchOutcome Outcome,
    int Attempts,
    double BatchDurationMs,
    double CommitDurationMs,
    string? FatalError = null,
    string? LastTransientError = null,
    IReadOnlyList<string>? ReturnedIds = null);

/// <summary>
/// Выполнение INSERT-батчей в public.outbox_messages от sys_writer.
/// Единственный источник Npgsql: напрямую через HAProxy на актуальный primary
/// (мимо PgBouncer — его default_pool_size=20 ограничивал writer при высоком parallelism).
/// </summary>
public sealed class OutboxWriter : IAsyncDisposable
{
    /// <summary>4 параметра на строку (id, topic, body, created_at); протокол допускает до 65535 — берём запас.</summary>
    public const int MaxBatchSize = 5000;

    private static readonly ConcurrentDictionary<int, string> SqlCache = new();

    private readonly NpgsqlDataSource _source;

    public OutboxWriter(WriterOptions options)
    {
        // Пул фиксированно широк (parallelism ≤ 64 + запас на замену битых соединений);
        // соединения открываются лениво.
        const int pool = 72;
        _source = BuildSource(options.Connection.Endpoint, options.Connection.Database, pool);
    }

    /// <summary>Единственный источник (HAProxy → primary); используется также /ready.</summary>
    public NpgsqlDataSource Source => _source;

    private static NpgsqlDataSource BuildSource(EndpointOptions ep, DatabaseOptions db, int maxPool)
    {
        var csb = new NpgsqlConnectionStringBuilder
        {
            Host = ep.Host,
            Port = ep.Port,
            Database = db.Name,
            Username = db.Username,
            Password = db.Password,
            MaxPoolSize = maxPool,
            MinPoolSize = 2,
            Timeout = 15,
            CommandTimeout = 60,
        };
        return NpgsqlDataSource.Create(csb);
    }

    /// <summary>
    /// Записывает батч одной транзакцией: multi-row INSERT → (holdRows=false) DELETE тех же
    /// строк → commit. По умолчанию таблица остаётся ПУСТОЙ (решение владельца): строка живёт
    /// только внутри транзакции, сообщение доставляется через WAL — logical decoding эмитит
    /// и Insert, и Delete, CDC читает изменения через слот и игнорирует Delete-записи.
    /// В режиме holdRows=true (writeMode=insertOnly, arm competing) DELETE пропускается:
    /// строки остаются в таблице, их забирает читатель cdc-competing через
    /// DELETE … FOR UPDATE SKIP LOCKED … RETURNING.
    /// Транзиентные сбои (failover/switchover, обрывы соединения) ретраятся теми же UUID
    /// с exponential backoff + jitter. Unique violation на ретрае означает, что прошлая
    /// попытка закоммитилась — это и есть разрешение неоднозначного commit (requirements.md 6.3):
    /// противоречие невозможно, дубликатов в outbox не возникает (в insertOnly ретрай
    /// дополнительно защищён персистентными строками: незачищенные успевшим drain'ом
    /// дубликаты валидатор допускает).
    /// hardCt прерывает попытки немедленно (остановка хоста); stopCt прерывает только
    /// ожидание между ретраями (мягкий stop) — начавшийся commit всегда доигрывается.
    /// </summary>
    public async Task<BatchResult> WriteBatchAsync(bool holdRows, OutboxMessage[] batch,
        CancellationToken hardCt, CancellationToken stopCt)
    {
        var sql = SqlCache.GetOrAdd(batch.Length, BuildInsertSql);
        var ids = new Guid[batch.Length];
        for (var i = 0; i < batch.Length; i++) ids[i] = batch[i].Id;
        var attempts = 0;
        string? lastTransient = null;
        var totalSw = System.Diagnostics.Stopwatch.StartNew();

        while (true)
        {
            attempts++;
            try
            {
                await using var conn = await _source.OpenConnectionAsync(hardCt);
                await using var tx = await conn.BeginTransactionAsync(hardCt);

                await using (var insert = new NpgsqlCommand(sql, conn, tx))
                {
                    AddParameters(insert, batch);
                    await insert.ExecuteNonQueryAsync(hardCt);
                }

                // удаляем те же строки в этой же транзакции: таблица не растёт,
                // DELETE по PK только что вставленных идентификаторов дёшев.
                // holdRows (writeMode=insertOnly): DELETE пропускаем — строки
                // остаются в таблице для arm competing, чистит их читатель.
                if (!holdRows)
                {
                    await using (var delete = new NpgsqlCommand(DeleteSql, conn, tx))
                    {
                        delete.Parameters.Add(new NpgsqlParameter<Guid[]>
                        {
                            NpgsqlDbType = NpgsqlDbType.Uuid | NpgsqlDbType.Array,
                            TypedValue = ids,
                        });
                        await delete.ExecuteNonQueryAsync(hardCt);
                    }
                }

                var commitSw = System.Diagnostics.Stopwatch.StartNew();
                await tx.CommitAsync(hardCt);
                return new BatchResult(BatchOutcome.Committed, attempts,
                    totalSw.Elapsed.TotalMilliseconds, commitSw.Elapsed.TotalMilliseconds);
            }
            catch (OperationCanceledException) when (hardCt.IsCancellationRequested)
            {
                return new BatchResult(BatchOutcome.Cancelled, attempts,
                    totalSw.Elapsed.TotalMilliseconds, 0, LastTransientError: lastTransient);
            }
            catch (PostgresException pe) when (pe.SqlState == PostgresErrorCodes.UniqueViolation && attempts > 1)
            {
                return new BatchResult(BatchOutcome.AlreadyCommitted, attempts,
                    totalSw.Elapsed.TotalMilliseconds, 0, LastTransientError: lastTransient);
            }
            catch (Exception ex) when (IsTransient(ex))
            {
                lastTransient = ex.Message;
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(stopCt, hardCt);
                try
                {
                    await Task.Delay(BackoffDelay(attempts), waitCts.Token);
                }
                catch (OperationCanceledException)
                {
                    return new BatchResult(BatchOutcome.Cancelled, attempts,
                        totalSw.Elapsed.TotalMilliseconds, 0, LastTransientError: lastTransient);
                }
            }
            catch (Exception ex)
            {
                var detail = ex is PostgresException pg ? $"{pg.SqlState}: {pg.MessageText}" : ex.Message;
                return new BatchResult(BatchOutcome.Fatal, attempts,
                    totalSw.Elapsed.TotalMilliseconds, 0, FatalError: detail, LastTransientError: lastTransient);
            }
        }
    }

    private const string DeleteSql = "DELETE FROM public.outbox_messages WHERE id = ANY($1)"; // holdRows=false
    private const string EmitFrameSql = "SELECT public.emit_outbox_frame($1)";

    /// <summary>
    /// Безтабличная запись упакованного WAL SuperFrame одной бинарной записью в WAL
    /// через pg_logical_emit_message(true, 'outbox.events', frame) (writeMode=walEmit).
    /// </summary>
    public async Task<BatchResult> WritePackedFrameAsync(byte[] walFrameBytes,
        CancellationToken hardCt, CancellationToken stopCt)
    {
        var attempts = 0;
        string? lastTransient = null;
        var totalSw = System.Diagnostics.Stopwatch.StartNew();

        while (true)
        {
            attempts++;
            try
            {
                await using var conn = await _source.OpenConnectionAsync(hardCt);
                await using var cmd = new NpgsqlCommand(EmitFrameSql, conn);
                cmd.Parameters.Add(new NpgsqlParameter<byte[]>
                {
                    NpgsqlDbType = NpgsqlDbType.Bytea,
                    TypedValue = walFrameBytes,
                });

                var commitSw = System.Diagnostics.Stopwatch.StartNew();
                await cmd.ExecuteScalarAsync(hardCt);
                return new BatchResult(BatchOutcome.Committed, attempts,
                    totalSw.Elapsed.TotalMilliseconds, commitSw.Elapsed.TotalMilliseconds);
            }
            catch (OperationCanceledException) when (hardCt.IsCancellationRequested)
            {
                return new BatchResult(BatchOutcome.Cancelled, attempts,
                    totalSw.Elapsed.TotalMilliseconds, 0, LastTransientError: lastTransient);
            }
            catch (Exception ex) when (IsTransient(ex))
            {
                lastTransient = ex.Message;
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(stopCt, hardCt);
                try
                {
                    await Task.Delay(BackoffDelay(attempts), waitCts.Token);
                }
                catch (OperationCanceledException)
                {
                    return new BatchResult(BatchOutcome.Cancelled, attempts,
                        totalSw.Elapsed.TotalMilliseconds, 0, LastTransientError: lastTransient);
                }
            }
            catch (Exception ex)
            {
                var detail = ex is PostgresException pg ? $"{pg.SqlState}: {pg.MessageText}" : ex.Message;
                return new BatchResult(BatchOutcome.Fatal, attempts,
                    totalSw.Elapsed.TotalMilliseconds, 0, FatalError: detail, LastTransientError: lastTransient);
            }
        }
    }

    private const string PollingTable = "public.outbox_messages_polling";

    private static readonly ConcurrentDictionary<int, string> PollingSqlCache = new();

    /// <summary>
    /// Батч в public.outbox_messages_polling для arm table-polling: id выдаёт БД
    /// (GENERATED ALWAYS AS IDENTITY), писатель id не передаёт и получает их из
    /// RETURNING уже после вставки. Ретраев нет: при обрыве после commit'а ids
    /// закоммиченных строк неизвестны (повтор вставит новые строки с новыми id),
    /// поэтому повтор создал бы необнаружимые дубликаты — прогон с таким сбоем
    /// перезапускается (BatchOutcome.Fatal).
    /// </summary>
    public async Task<BatchResult> WritePollingBatchAsync(OutboxMessage[] batch, CancellationToken hardCt)
    {
        var sql = PollingSqlCache.GetOrAdd(batch.Length, BuildPollingInsertSql);
        var totalSw = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await using var conn = await _source.OpenConnectionAsync(hardCt);
            await using var tx = await conn.BeginTransactionAsync(hardCt);

            var ids = new List<string>(batch.Length);
            await using (var insert = new NpgsqlCommand(sql, conn, tx))
            {
                AddPollingParameters(insert, batch);
                await using var reader = await insert.ExecuteReaderAsync(hardCt);
                while (await reader.ReadAsync(hardCt))
                    ids.Add(reader.GetInt64(0).ToString(System.Globalization.CultureInfo.InvariantCulture));
            }

            var commitSw = System.Diagnostics.Stopwatch.StartNew();
            await tx.CommitAsync(hardCt);
            return new BatchResult(BatchOutcome.Committed, 1,
                totalSw.Elapsed.TotalMilliseconds, commitSw.Elapsed.TotalMilliseconds, ReturnedIds: ids);
        }
        catch (OperationCanceledException) when (hardCt.IsCancellationRequested)
        {
            return new BatchResult(BatchOutcome.Cancelled, 1, totalSw.Elapsed.TotalMilliseconds, 0);
        }
        catch (Exception ex)
        {
            var detail = ex is PostgresException pg ? $"{pg.SqlState}: {pg.MessageText}" : ex.Message;
            return new BatchResult(BatchOutcome.Fatal, 1, totalSw.Elapsed.TotalMilliseconds, 0,
                FatalError: $"вставка в {PollingTable} не подтверждена, ids неизвестны (прогон перезапускается): {detail}");
        }
    }

    private static string BuildPollingInsertSql(int rows)
    {
        var sb = new StringBuilder(64 + rows * 24)
            .Append("INSERT INTO ").Append(PollingTable).Append(" (topic, body, created_at) VALUES ");
        for (var i = 0; i < rows; i++)
        {
            if (i > 0) sb.Append(',');
            var p = i * 3;
            sb.Append("($").Append(p + 1).Append(", $").Append(p + 2).Append("::jsonb, $").Append(p + 3).Append(')');
        }
        return sb.Append(" RETURNING id").ToString();
    }

    private static void AddPollingParameters(NpgsqlCommand cmd, OutboxMessage[] batch)
    {
        // 3 параметра на строку (topic, body, created_at); id не передаётся — его выдаёт БД.
        foreach (var m in batch)
        {
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = m.Topic });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Jsonb, TypedValue = m.BodyJson });
            cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = m.CreatedAt });
        }
    }

    private static string BuildInsertSql(int rows)    {
        var sb = new StringBuilder(96 + rows * 44)
            .Append("INSERT INTO public.outbox_messages (id, topic, body, created_at) VALUES ");
        for (var i = 0; i < rows; i++)
        {
            if (i > 0) sb.Append(',');
            var p = i * 4;
            sb.Append("($").Append(p + 1).Append(", $").Append(p + 2).Append(", $")
              .Append(p + 3).Append("::jsonb, $").Append(p + 4).Append(')');
        }
        return sb.ToString();
    }

    private static void AddParameters(NpgsqlCommand cmd, OutboxMessage[] batch)
    {
        // Позиционные параметры (без имён) — короткие тексты запроса, кэшируются по числу строк.
        foreach (var m in batch)
        {
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = m.Id });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = m.Topic });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Jsonb, TypedValue = m.BodyJson });
            cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = m.CreatedAt });
        }
    }

    /// <summary>
    /// Транзиентные для стенда сбои: обрывы TCP/таймауты (failover, рестарт HAProxy,
    /// kill walsender-независимых сессий) и классы ошибок PG 08xxx/шатдауны/перегрузка/локи.
    /// Ошибки прав/схемы/ограничений сюда НЕ входят — они фатальны.
    /// </summary>
    private static bool IsTransient(Exception ex) => ex switch
    {
        PostgresException pe => TransientSqlStates.Contains(pe.SqlState),
        NpgsqlException { InnerException: SocketException or IOException or TimeoutException } => true,
        NpgsqlException { InnerException: PostgresException pe2 } => TransientSqlStates.Contains(pe2.SqlState),
        _ => false,
    };

    private static readonly HashSet<string> TransientSqlStates = new()
    {
        "08000", "08003", "08006", "08001", "08004", "08007", // connection_exception
        "53300",                                               // too_many_connections
        "57P01", "57P02", "57P03",                             // admin/crash shutdown, cannot_connect_now (Patroni failover/switchover)
        "40001", "40P01",                                      // serialization_failure, deadlock_detected
        "55P03",                                               // lock_not_available
        "54000",                                               // out_of_memory / program limit
    };

    private static TimeSpan BackoffDelay(int attempt)
    {
        var cap = 5000.0;
        var ms = Math.Min(250.0 * (1L << Math.Min(attempt - 1, 14)), cap);
        var jittered = ms * (0.7 + 0.6 * Random.Shared.NextDouble()); // ±30%
        return TimeSpan.FromMilliseconds(Math.Clamp(jittered, 50, cap));
    }

    public async ValueTask DisposeAsync()
    {
        await _source.DisposeAsync();
    }
}
