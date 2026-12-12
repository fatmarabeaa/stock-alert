using System.Text.Json;
using Dapper;
using Shared;
using StackExchange.Redis;

namespace Engine;

/// <summary>
/// Notification delivery (R5). Consumes `alerts.triggered` (at least once) and notifies the user.
///   Notifier:Idempotent = true  -> conditional UPDATE ... WHERE status='active'; only the event that flips
///                                  the row sends (T3 fix). Replaying an event 10x sends once.
///   Notifier:Idempotent = false -> unconditional update; every delivery of the event sends (T3 failure).
/// Sending = log line + Redis PUBLISH (picked up by the API WebSocket) + a per-alert sent counter.
/// </summary>
public sealed class NotifierWorker(SqlDb sql, IConnectionMultiplexer redis, IConfiguration config, ILogger<NotifierWorker> logger)
    : StreamConsumer(redis, config, logger)
{
    private readonly bool _idempotent = config.GetValue("Notifier:Idempotent", true);
    private readonly LatencyRecorder _latency = new();
    private long _events, _sent, _duplicates;

    protected override string Stream => Keys.TriggeredStream;
    protected override string Group => Keys.NotifierGroup;
    protected override string Component => "notifier";
    protected override int BatchSize => 200;

    private sealed class Claimed
    {
        public long UserId { get; set; }
        public string Symbol { get; set; } = "";
        public decimal TargetPrice { get; set; }
        public string Direction { get; set; } = "";
    }

    // One round trip: flip the alert only if still active, record the notification, then claim it for sending.
    // The claim (sent_at IS NULL -> now) also covers a redelivery after a crash between commit and claim.
    private const string IdempotentSql = """
        SET XACT_ABORT ON;
        BEGIN TRAN;
        DECLARE @flipped TABLE (user_id BIGINT);
        UPDATE alerts SET status = 'triggered', triggered_at = SYSUTCDATETIME()
            OUTPUT inserted.user_id INTO @flipped
            WHERE id = @id AND status = 'active';
        INSERT INTO notifications (alert_id, user_id, price, price_ts_ms)
            SELECT @id, user_id, @price, @ts FROM @flipped;
        COMMIT;
        UPDATE n SET sent_at = SYSUTCDATETIME(), latency_ms = @latency
            OUTPUT inserted.user_id, a.symbol, a.target_price, a.direction
            FROM notifications n JOIN alerts a ON a.id = n.alert_id
            WHERE n.alert_id = @id AND n.sent_at IS NULL;
        """;

    // Naive: no status check. Every redelivery sends again.
    private const string NaiveSql = """
        UPDATE alerts SET status = 'triggered', triggered_at = SYSUTCDATETIME()
            OUTPUT inserted.user_id, inserted.symbol, inserted.target_price, inserted.direction
            WHERE id = @id;
        """;

    protected override async Task HandleBatchAsync(StreamEntry[] entries, CancellationToken ct)
    {
        await using var conn = await sql.OpenAsync(ct);
        foreach (var entry in entries)
        {
            if (!StreamCodec.TryDecodeTrigger(entry, out var e)) continue;
            Interlocked.Increment(ref _events);
            var latency = Infra.NowMs() - e.PriceTsMs;
            var args = new { id = e.AlertId, price = (decimal)e.Price, ts = e.PriceTsMs, latency = (int)Math.Min(latency, int.MaxValue) };

            var claimed = await conn.QuerySingleOrDefaultAsync<Claimed>(_idempotent ? IdempotentSql : NaiveSql, args);
            if (claimed is null)
            {
                Interlocked.Increment(ref _duplicates);
                Logger.LogDebug("Duplicate trigger for alert {AlertId} ignored", e.AlertId);
                continue;
            }

            await SendAsync(e, claimed, latency);

            if (!_idempotent)
                await conn.ExecuteAsync("""
                    IF NOT EXISTS (SELECT 1 FROM notifications WHERE alert_id = @id)
                    INSERT INTO notifications (alert_id, user_id, price, price_ts_ms, sent_at, latency_ms)
                    VALUES (@id, @user, @price, @ts, SYSUTCDATETIME(), @latency)
                    """, new { args.id, user = claimed.UserId, args.price, args.ts, args.latency });
        }
    }

    private async Task SendAsync(TriggerEvent e, Claimed c, long latencyMs)
    {
        var message = JsonSerializer.Serialize(new
        {
            alert_id = e.AlertId,
            user_id = c.UserId,
            symbol = c.Symbol,
            direction = c.Direction,
            target_price = c.TargetPrice,
            price = e.Price,
            latency_ms = latencyMs,
        });
        var db = Redis.GetDatabase();
        await Task.WhenAll(
            db.PublishAsync(RedisChannel.Literal(Keys.UserChannel(c.UserId)), message),
            db.StringIncrementAsync(Keys.SentCounter(e.AlertId)));
        _latency.Record(latencyMs);
        Interlocked.Increment(ref _sent);
        Logger.LogInformation("NOTIFY user {UserId}: {Symbol} {Direction} {Target} hit at {Price} (alert {AlertId}, {Latency} ms)",
            c.UserId, c.Symbol, c.Direction, c.TargetPrice, PriceTick.Format(e.Price), e.AlertId, latencyMs);
    }

    protected override Dictionary<string, string> CollectMetrics(double seconds, double busyPercent)
    {
        var l = _latency.SnapshotAndReset();
        return new()
        {
            ["idempotent"] = _idempotent.ToString().ToLowerInvariant(),
            ["events"] = Interlocked.Exchange(ref _events, 0).ToString(),
            ["sent"] = Interlocked.Exchange(ref _sent, 0).ToString(),
            ["duplicates_ignored"] = Interlocked.Exchange(ref _duplicates, 0).ToString(),
            ["busy_pct"] = busyPercent.ToString("0"),
            ["latency_p50_ms"] = l.P50.ToString("0"),
            ["latency_p99_ms"] = l.P99.ToString("0"),
            ["latency_max_ms"] = l.Max.ToString("0"),
        };
    }
}
