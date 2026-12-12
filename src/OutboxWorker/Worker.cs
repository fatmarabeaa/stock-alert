using System.Text.Json;
using Dapper;
using Shared;

namespace OutboxWorker;

/// <summary>
/// 1. Warm-up (R3): load every active alert from SQL into Redis.
/// 2. Outbox relay (T1): move committed outbox rows into Redis. If Redis is down the transaction
///    rolls back and the batch is retried, so an alert reaches Redis as soon as Redis is back.
///    Redis writes are idempotent, so a crash after writing but before commit only causes a harmless replay.
/// </summary>
public class Worker(SqlDb sql, AlertCache cache, IConfiguration config, ILogger<Worker> logger) : BackgroundService
{
    private readonly int _batchSize = config.GetValue("Outbox:BatchSize", 500);
    private readonly int _idleDelayMs = config.GetValue("Outbox:IdleDelayMs", 100);
    private readonly int _warmupPageSize = config.GetValue("Outbox:WarmupPageSize", 10_000);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await Infra.RetryForeverAsync(() => WarmUpAsync(ct), logger, "Cache warm-up", ct);

        var backoffMs = 250;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var moved = await RelayBatchAsync(ct);
                backoffMs = 250;
                if (moved < _batchSize) await Task.Delay(_idleDelayMs, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                logger.LogWarning("Outbox relay failed ({Error}); retrying in {Delay} ms", ex.Message, backoffMs);
                await Task.Delay(backoffMs, ct);
                backoffMs = Math.Min(backoffMs * 2, 5000);
            }
        }
    }

    private async Task<int> RelayBatchAsync(CancellationToken ct)
    {
        await using var conn = await sql.OpenAsync(ct);
        await using var tx = conn.BeginTransaction();

        // SQL Server's FOR UPDATE SKIP LOCKED: lock the rows we take, skip rows another worker holds.
        var rows = (await conn.QueryAsync<(long Id, string Payload)>(
            """
            SELECT TOP (@n) id, payload
            FROM outbox WITH (UPDLOCK, READPAST, ROWLOCK)
            WHERE processed_at IS NULL
            ORDER BY id
            """, new { n = _batchSize }, tx)).ToList();
        if (rows.Count == 0) return 0;

        var alerts = rows.Select(r => JsonSerializer.Deserialize<CachedAlert>(r.Payload)!).ToList();
        await cache.AddAsync(alerts); // throws while Redis is down -> rollback, rows stay unprocessed

        await conn.ExecuteAsync("UPDATE outbox SET processed_at = SYSUTCDATETIME() WHERE id IN @ids",
            new { ids = rows.Select(r => r.Id) }, tx);
        await tx.CommitAsync(ct);

        logger.LogInformation("Relayed {Count} outbox rows to Redis (last alert {AlertId})", rows.Count, alerts[^1].Id);
        return rows.Count;
    }

    private async Task WarmUpAsync(CancellationToken ct)
    {
        await using var conn = await sql.OpenAsync(ct);
        long lastId = 0, total = 0;
        while (true)
        {
            var page = (await conn.QueryAsync<(long Id, string Symbol, decimal TargetPrice, string Direction)>(
                """
                SELECT TOP (@n) id, symbol, target_price, direction
                FROM alerts WHERE status = 'active' AND id > @lastId
                ORDER BY id
                """, new { n = _warmupPageSize, lastId })).ToList();
            if (page.Count == 0) break;
            await cache.AddAsync(page.Select(a => new CachedAlert(a.Id, a.Symbol, (double)a.TargetPrice, a.Direction)).ToList());
            lastId = page[^1].Id;
            total += page.Count;
        }
        logger.LogInformation("Warm-up loaded {Count} active alerts into Redis", total);
    }
}
