using System.Text.Json;
using Shared;
using StackExchange.Redis;

namespace Engine;

/// <summary>
/// Matching engine (R4). Stateless: reads prices from the `prices` stream, finds alerts the price
/// crossed, publishes them to `alerts.triggered`, and removes them from the cache.
///   Engine:Matcher = hash -> naive: HGETALL the symbol's hash and compare every alert (T2 failure)
///   Engine:Matcher = zset -> ZRANGEBYSCORE on the symbol's sorted sets, only crossed alerts come back (T2 fix)
/// </summary>
public sealed class MatcherWorker(IConnectionMultiplexer redis, IConfiguration config, ILogger<MatcherWorker> logger)
    : StreamConsumer(redis, config, logger)
{
    private readonly bool _useHash = config.GetValue("Engine:Matcher", "zset")!.Equals("hash", StringComparison.OrdinalIgnoreCase);
    private readonly int _batchSize = config.GetValue("Engine:BatchSize", 1000);
    private readonly LatencyRecorder _lag = new();
    private long _prices, _comparisons, _triggers;

    protected override string Stream => Keys.PricesStream;
    protected override string Group => Keys.EngineGroup;
    protected override string Component => "engine";
    protected override int BatchSize => _batchSize;

    private readonly record struct Match(long AlertId, Direction Direction, PriceTick Tick);

    protected override async Task HandleBatchAsync(StreamEntry[] entries, CancellationToken ct)
    {
        var ticks = new List<PriceTick>(entries.Length);
        foreach (var e in entries)
            if (StreamCodec.TryDecodePrice(e, out var t)) ticks.Add(t);

        var matches = _useHash ? await MatchHashAsync(ticks) : await MatchZsetAsync(ticks);

        if (matches.Count > 0)
        {
            // Publish first, then remove from cache. If we crash in between, the alert is published
            // again later and the notifier's conditional update drops the duplicate (T3).
            var db = Redis.GetDatabase();
            var batch = db.CreateBatch();
            var tasks = new List<Task>(matches.Count * 3);
            foreach (var m in matches)
                tasks.Add(batch.StreamAddAsync(Keys.TriggeredStream,
                    StreamCodec.EncodeTrigger(new TriggerEvent(m.AlertId, m.Tick.Symbol, m.Tick.Price, m.Tick.TsMs)),
                    maxLength: Keys.PricesMaxLen, useApproximateMaxLength: true));
            foreach (var m in matches)
                tasks.AddRange(AlertCache.QueueRemove(batch, m.Tick.Symbol, m.Direction, m.AlertId));
            batch.Execute();
            await Task.WhenAll(tasks);
        }

        var now = Infra.NowMs();
        foreach (var t in ticks) _lag.Record(now - t.TsMs);
        Interlocked.Add(ref _prices, ticks.Count);
        Interlocked.Add(ref _triggers, matches.Count);
    }

    /// <summary>Fast path: two range queries per price, pipelined for the whole batch.</summary>
    private async Task<List<Match>> MatchZsetAsync(List<PriceTick> ticks)
    {
        var db = Redis.GetDatabase();
        var batch = db.CreateBatch();
        var queries = new List<(PriceTick Tick, Direction Dir, Task<RedisValue[]> Result)>(ticks.Count * 2);
        foreach (var t in ticks)
            foreach (var dir in (Direction[])[Direction.Above, Direction.Below])
            {
                var (min, max) = Matching.ZsetRange(dir, t.Price);
                queries.Add((t, dir, batch.SortedSetRangeByScoreAsync(Keys.AlertZset(t.Symbol, dir), min, max)));
            }
        batch.Execute();
        await Task.WhenAll(queries.Select(q => q.Result));

        var seen = new HashSet<long>();
        var matches = new List<Match>();
        foreach (var (tick, dir, result) in queries)
        {
            var members = result.Result;
            Interlocked.Add(ref _comparisons, members.Length);
            foreach (var m in members)
                if (seen.Add((long)m)) matches.Add(new Match((long)m, dir, tick)); // earliest crossing price wins
        }
        return matches;
    }

    /// <summary>Naive path: load and compare every alert of the symbol for every single price.</summary>
    private async Task<List<Match>> MatchHashAsync(List<PriceTick> ticks)
    {
        var db = Redis.GetDatabase();
        var seen = new HashSet<long>();
        var matches = new List<Match>();
        foreach (var t in ticks)
        {
            var all = await db.HashGetAllAsync(Keys.AlertHash(t.Symbol));
            Interlocked.Add(ref _comparisons, all.Length);
            foreach (var entry in all)
            {
                var v = JsonSerializer.Deserialize<HashAlertValue>((string)entry.Value!)!;
                var dir = DirectionExtensions.Parse(v.Direction);
                if (Matching.Crosses(dir, v.TargetPrice, t.Price) && seen.Add((long)entry.Name))
                    matches.Add(new Match((long)entry.Name, dir, t));
            }
        }
        return matches;
    }

    protected override Dictionary<string, string> CollectMetrics(double seconds, double busyPercent)
    {
        var lag = _lag.SnapshotAndReset();
        return new()
        {
            ["matcher"] = _useHash ? "hash" : "zset",
            ["prices_per_s"] = (Interlocked.Exchange(ref _prices, 0) / seconds).ToString("0"),
            ["comparisons_per_s"] = (Interlocked.Exchange(ref _comparisons, 0) / seconds).ToString("0"),
            ["triggers_per_s"] = (Interlocked.Exchange(ref _triggers, 0) / seconds).ToString("0.0"),
            ["busy_pct"] = busyPercent.ToString("0"),
            ["lag_p50_ms"] = lag.P50.ToString("0"),
            ["lag_p99_ms"] = lag.P99.ToString("0"),
            ["lag_max_ms"] = lag.Max.ToString("0"),
        };
    }
}
