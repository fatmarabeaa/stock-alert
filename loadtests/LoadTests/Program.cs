// Load-test / acceptance-test helper. Run from the repo root:
//   dotnet run --project loadtests/LoadTests -- <command> [options]
// Connection strings come from ConnectionStrings__Sql / ConnectionStrings__Redis, or default to localhost
// with MSSQL_SA_PASSWORD (the scripts source .env for you).
using System.Data;
using System.Diagnostics;
using System.Net.Http.Json;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Shared;
using StackExchange.Redis;

var config = new ConfigurationBuilder().AddEnvironmentVariables().Build();
Dapper.DefaultTypeMap.MatchNamesWithUnderscores = true;
var opts = Options.Parse(args.Skip(1));

return args.FirstOrDefault() switch
{
    "seed" => await Seed(),
    "post" => await Post(),
    "replay" => await Replay(),
    "report" => await Report(),
    "watch" => await Watch(),
    _ => Usage(),
};

int Usage()
{
    Console.WriteLine("""
        commands:
          seed   --symbol AAPL --count 100000 --near 1000 --price 100 --spread 0.3
                 Bulk-insert alerts (+ outbox rows) on one symbol. 'near' alerts sit within +/-spread of
                 price and trigger as the price walks; the rest are far away and never trigger.
          post   --url http://localhost:8080 --count 1000 --concurrency 32 [--symbol AAPL]
                 Create alerts through the API and report request latency.
          replay --times 10
                 Create one active alert, publish the same trigger event N times, count notifications sent (T3).
          watch  --seconds 60
                 Print engine/notifier metrics from Redis every 5 s.
          report [--since <unix-ms>]
                 Delivery latency percentiles + histogram (price ts -> notification sent), and current metrics.
        """);
    return 1;
}

async Task<int> Seed()
{
    var symbol = opts.Get("symbol", "AAPL").ToUpperInvariant();
    var count = opts.Get("count", 100_000);
    var near = Math.Min(opts.Get("near", 1000), count);
    var price = opts.Get("price", 100.0);
    var spread = opts.Get("spread", 0.3);
    var rng = new Random(42);

    var table = new DataTable();
    table.Columns.Add("user_id", typeof(long));
    table.Columns.Add("symbol", typeof(string));
    table.Columns.Add("target_price", typeof(decimal));
    table.Columns.Add("direction", typeof(string));
    for (var i = 0; i < count; i++)
    {
        var above = rng.Next(2) == 0;
        double target = i < near
            ? price * (1 + (above ? 1 : -1) * spread * rng.NextDouble())   // reachable
            : above ? price * (3 + 7 * rng.NextDouble())                   // far above
                    : price * (0.02 + 0.2 * rng.NextDouble());             // far below
        table.Rows.Add((long)rng.Next(1, 5_000_001), symbol, Math.Round((decimal)target, 4), above ? "above" : "below");
    }

    var sw = Stopwatch.StartNew();
    await using var conn = new SqlConnection(Infra.SqlConnectionString(config));
    await conn.OpenAsync();
    var before = await conn.ExecuteScalarAsync<long>("SELECT ISNULL(MAX(id), 0) FROM alerts");
    using (var bulk = new SqlBulkCopy(conn) { DestinationTableName = "alerts", BatchSize = 10_000, BulkCopyTimeout = 600 })
    {
        foreach (DataColumn c in table.Columns) bulk.ColumnMappings.Add(c.ColumnName, c.ColumnName);
        await bulk.WriteToServerAsync(table);
    }
    // Same path as the API: the outbox worker moves these into Redis.
    var outbox = await conn.ExecuteAsync("""
        INSERT INTO outbox (alert_id, payload)
        SELECT id, CONCAT('{"id":', id, ',"symbol":"', symbol, '","target_price":', CAST(target_price AS VARCHAR(40)), ',"direction":"', direction, '"}')
        FROM alerts WHERE id > @before
        """, new { before }, commandTimeout: 600);
    Console.WriteLine($"Seeded {count} alerts on {symbol} ({near} reachable) + {outbox} outbox rows in {sw.Elapsed.TotalSeconds:0.0}s");
    return 0;
}

async Task<int> Post()
{
    var url = opts.Get("url", "http://localhost:8080").TrimEnd('/');
    var count = opts.Get("count", 1000);
    var concurrency = opts.Get("concurrency", 32);
    var symbols = Symbols.Generate(5000);
    var fixedSymbol = opts.GetOrNull("symbol");
    using var http = new HttpClient { BaseAddress = new Uri(url), Timeout = TimeSpan.FromSeconds(30) };
    var latency = new LatencyRecorder();
    var statuses = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
    var sw = Stopwatch.StartNew();
    await Parallel.ForEachAsync(Enumerable.Range(0, count), new ParallelOptions { MaxDegreeOfParallelism = concurrency }, async (i, ct) =>
    {
        var body = new
        {
            user_id = Random.Shared.Next(1, 5_000_001),
            symbol = fixedSymbol ?? symbols[Random.Shared.Next(symbols.Length)],
            target_price = Math.Round(50 + Random.Shared.NextDouble() * 200, 2),
            direction = Random.Shared.Next(2) == 0 ? "above" : "below",
        };
        var req = new HttpRequestMessage(HttpMethod.Post, "/api/alerts") { Content = JsonContent.Create(body) };
        req.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString("N"));
        var t = Stopwatch.GetTimestamp();
        int code;
        try { using var res = await http.SendAsync(req, ct); code = (int)res.StatusCode; }
        catch (Exception) { code = 0; }
        latency.Record(Stopwatch.GetElapsedTime(t).TotalMilliseconds);
        statuses.AddOrUpdate(code, 1, (_, n) => n + 1);
    });
    var s = latency.SnapshotAndReset();
    Console.WriteLine($"{count} requests in {sw.Elapsed.TotalSeconds:0.0}s = {count / sw.Elapsed.TotalSeconds:0}/s  {s}");
    Console.WriteLine("status codes: " + string.Join(", ", statuses.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}")));
    return statuses.Keys.All(k => k == 201) ? 0 : 1;
}

async Task<int> Replay()
{
    var times = opts.Get("times", 10);
    await using var conn = new SqlConnection(Infra.SqlConnectionString(config));
    var alertId = await conn.ExecuteScalarAsync<long>(
        "INSERT INTO alerts(user_id, symbol, target_price, direction) OUTPUT inserted.id VALUES (424242, 'REPLAY', 190, 'above')");
    var redis = await ConnectionMultiplexer.ConnectAsync(Infra.RedisConnectionString(config));
    var db = redis.GetDatabase();

    var evt = new TriggerEvent(alertId, "REPLAY", 191, Infra.NowMs());
    for (var i = 0; i < times; i++)
        await db.StreamAddAsync(Keys.TriggeredStream, StreamCodec.EncodeTrigger(evt));
    Console.WriteLine($"Published the same trigger for alert {alertId} {times} times; waiting for the notifier...");

    long sent = 0;
    for (var i = 0; i < 20; i++)
    {
        await Task.Delay(500);
        sent = (long)await db.StringGetAsync(Keys.SentCounter(alertId));
        var pending = (await db.StreamPendingAsync(Keys.TriggeredStream, Keys.NotifierGroup)).PendingMessageCount;
        if (i >= 4 && pending == 0) break;
    }
    var rows = await conn.ExecuteScalarAsync<int>("SELECT COUNT(*) FROM notifications WHERE alert_id = @alertId", new { alertId });
    Console.WriteLine($"notifications sent: {sent}, notification rows: {rows} -> {(sent == 1 ? "PASS (exactly once)" : "FAIL (expected 1)")}");
    return sent == 1 ? 0 : 1;
}

async Task<int> Watch()
{
    var seconds = opts.Get("seconds", 60);
    var redis = await ConnectionMultiplexer.ConnectAsync(Infra.RedisConnectionString(config));
    var sw = Stopwatch.StartNew();
    while (sw.Elapsed.TotalSeconds < seconds)
    {
        await PrintMetrics(redis, $"t={sw.Elapsed.TotalSeconds:0}s ");
        await Task.Delay(5000);
    }
    return 0;
}

async Task<int> Report()
{
    var since = opts.Get("since", 0L);
    await using var conn = new SqlConnection(Infra.SqlConnectionString(config));
    var latencies = (await conn.QueryAsync<double>(
        "SELECT CAST(latency_ms AS FLOAT) FROM notifications WHERE latency_ms IS NOT NULL AND price_ts_ms >= @since", new { since })).ToList();
    var s = LatencySnapshot.From(latencies, latencies.Count);
    Console.WriteLine($"Delivery latency (price ts -> notification sent): {s}");
    Console.WriteLine(s.Histogram());
    var redis = await ConnectionMultiplexer.ConnectAsync(Infra.RedisConnectionString(config));
    await PrintMetrics(redis, "");
    return 0;
}

async Task PrintMetrics(ConnectionMultiplexer redis, string prefix)
{
    var server = redis.GetServers().First();
    var db = redis.GetDatabase();
    await foreach (var key in server.KeysAsync(pattern: "metrics:*"))
    {
        var fields = await db.HashGetAllAsync(key);
        Console.WriteLine($"{prefix}{key}: " + string.Join(" ", fields.Where(f => f.Name != "updated_at").Select(f => $"{f.Name}={f.Value}")));
    }
}

sealed class Options(Dictionary<string, string> values)
{
    public static Options Parse(IEnumerable<string> args)
    {
        var d = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        string? key = null;
        foreach (var a in args)
        {
            if (a.StartsWith("--")) { key = a[2..]; d[key] = "true"; }
            else if (key is not null) { d[key] = a; key = null; }
        }
        return new Options(d);
    }

    public string? GetOrNull(string key) => values.GetValueOrDefault(key);
    public string Get(string key, string def) => values.GetValueOrDefault(key) ?? def;
    public int Get(string key, int def) => values.TryGetValue(key, out var v) ? int.Parse(v) : def;
    public long Get(string key, long def) => values.TryGetValue(key, out var v) ? long.Parse(v) : def;
    public double Get(string key, double def) =>
        values.TryGetValue(key, out var v) ? double.Parse(v, System.Globalization.CultureInfo.InvariantCulture) : def;
}
