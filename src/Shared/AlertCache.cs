using System.Text.Json;
using Microsoft.Extensions.Configuration;
using StackExchange.Redis;

namespace Shared;

/// <summary>
/// Writes active alerts into Redis. Both layouts are written by default so the engine can be
/// switched between the naive hash scan and the sorted-set lookup without reseeding.
/// All writes are idempotent (HSET / ZADD on the same member), so replays are harmless.
/// </summary>
public sealed class AlertCache(IConnectionMultiplexer redis, IConfiguration config)
{
    private readonly bool _writeHash = config.GetValue("Cache:WriteHash", true);
    private readonly bool _writeZset = config.GetValue("Cache:WriteZset", true);

    public async Task AddAsync(IReadOnlyCollection<CachedAlert> alerts)
    {
        if (alerts.Count == 0) return;
        var db = redis.GetDatabase();
        var batch = db.CreateBatch();
        var tasks = new List<Task>(alerts.Count * 2);
        foreach (var a in alerts)
        {
            if (_writeHash)
                tasks.Add(batch.HashSetAsync(Keys.AlertHash(a.Symbol), a.Id,
                    JsonSerializer.Serialize(new HashAlertValue(a.TargetPrice, a.DirectionWire))));
            if (_writeZset)
                tasks.Add(batch.SortedSetAddAsync(Keys.AlertZset(a.Symbol, a.Direction), a.Id, a.TargetPrice));
        }
        batch.Execute();
        await Task.WhenAll(tasks);
    }

    /// <summary>Queues removal of a triggered alert from both layouts.</summary>
    public static IEnumerable<Task> QueueRemove(IBatch batch, string symbol, Direction direction, long alertId) =>
    [
        batch.HashDeleteAsync(Keys.AlertHash(symbol), alertId),
        batch.SortedSetRemoveAsync(Keys.AlertZset(symbol, direction), alertId),
    ];
}
