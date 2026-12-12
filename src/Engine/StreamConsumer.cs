using System.Diagnostics;
using Shared;
using StackExchange.Redis;

namespace Engine;

/// <summary>
/// At-least-once Redis Stream consumer (consumer group). Entries are acknowledged only after
/// <see cref="HandleBatchAsync"/> succeeds. On failure the consumer re-reads its own pending entries.
/// Entries left pending by a dead instance are claimed after <c>ClaimIdleMs</c> (XAUTOCLAIM).
/// Also measures busy time and reports metrics every few seconds.
/// </summary>
public abstract class StreamConsumer(IConnectionMultiplexer redis, IConfiguration config, ILogger logger) : BackgroundService
{
    protected abstract string Stream { get; }
    protected abstract string Group { get; }
    protected abstract string Component { get; }
    protected virtual int BatchSize => 1000;

    protected readonly IConnectionMultiplexer Redis = redis;
    protected readonly ILogger Logger = logger;
    protected readonly string Consumer = config["Engine:Consumer"] ?? Environment.MachineName;

    private readonly int _reportSeconds = config.GetValue("Engine:ReportSeconds", 5);
    private readonly int _claimIdleMs = config.GetValue("Engine:ClaimIdleMs", 30_000);
    private long _busyTicks;

    protected abstract Task HandleBatchAsync(StreamEntry[] entries, CancellationToken ct);

    /// <summary>Metrics for the last window (called every report interval).</summary>
    protected abstract Dictionary<string, string> CollectMetrics(double windowSeconds, double busyPercent);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var db = Redis.GetDatabase();
        await Infra.RetryForeverAsync(() => StreamCodec.EnsureGroupAsync(db, Stream, Group), Logger, $"Create group {Group} on {Stream}", ct);
        Logger.LogInformation("{Component} consuming {Stream} as {Group}/{Consumer}", Component, Stream, Group, Consumer);

        var reportTask = ReportLoopAsync(db, ct);

        RedisValue position = "0"; // first drain our own pending entries (left over from a crash)
        var backoffMs = 100;
        var lastClaim = Stopwatch.StartNew();
        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (lastClaim.ElapsedMilliseconds > _claimIdleMs / 2)
                {
                    lastClaim.Restart();
                    var claimed = await db.StreamAutoClaimAsync(Stream, Group, Consumer, _claimIdleMs, "0-0", BatchSize);
                    if (claimed.ClaimedEntries.Length > 0)
                    {
                        Logger.LogWarning("Claimed {Count} stale entries from dead consumers", claimed.ClaimedEntries.Length);
                        position = "0";
                    }
                }

                var entries = await db.StreamReadGroupAsync(Stream, Group, Consumer, position, BatchSize);
                if (entries.Length == 0)
                {
                    if (position == "0") position = ">";
                    else await Task.Delay(2, ct);
                    continue;
                }

                var start = Stopwatch.GetTimestamp();
                await HandleBatchAsync(entries, ct);
                await db.StreamAcknowledgeAsync(Stream, Group, entries.Select(e => e.Id).ToArray());
                Interlocked.Add(ref _busyTicks, Stopwatch.GetTimestamp() - start);
                backoffMs = 100;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                Logger.LogWarning("{Component} batch failed ({Error}); retrying pending entries in {Delay} ms", Component, ex.Message, backoffMs);
                position = "0";
                await Task.Delay(backoffMs, ct);
                if (ex.Message.Contains("NOGROUP")) // stream was deleted (e.g. reset between load tests)
                    try { await StreamCodec.EnsureGroupAsync(db, Stream, Group); } catch (RedisException) { }
                backoffMs = Math.Min(backoffMs * 2, 5000);
            }
        }
        try { await reportTask; } catch (OperationCanceledException) { }
    }

    private async Task ReportLoopAsync(IDatabase db, CancellationToken ct)
    {
        var window = Stopwatch.StartNew();
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(_reportSeconds), ct);
            var seconds = window.Elapsed.TotalSeconds;
            window.Restart();
            var busy = Interlocked.Exchange(ref _busyTicks, 0) / (double)Stopwatch.Frequency / seconds * 100;
            var metrics = CollectMetrics(seconds, busy);
            try
            {
                var pending = await db.StreamPendingAsync(Stream, Group);
                metrics["pending"] = pending.PendingMessageCount.ToString();
                metrics["updated_at"] = DateTimeOffset.UtcNow.ToString("O");
                await db.HashSetAsync(Keys.Metrics(Component, Consumer), metrics.Select(kv => new HashEntry(kv.Key, kv.Value)).ToArray());
                await db.KeyExpireAsync(Keys.Metrics(Component, Consumer), TimeSpan.FromMinutes(10));
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException) { }
            Logger.LogInformation("{Component} {Metrics}", Component,
                string.Join(" ", metrics.Where(kv => kv.Key != "updated_at").Select(kv => $"{kv.Key}={kv.Value}")));
        }
    }
}
