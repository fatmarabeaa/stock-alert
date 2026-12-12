using System.Diagnostics;
using Shared;
using StackExchange.Redis;

namespace Simulator;

/// <summary>
/// Emits random-walk prices to the Redis stream `prices` at a fixed rate across N symbols.
/// Optional hot symbol: a share of all updates goes to one symbol (used by the T2 load test).
/// </summary>
public class Worker(IConnectionMultiplexer redis, IConfiguration config, ILogger<Worker> logger) : BackgroundService
{
    private readonly int _rate = config.GetValue("Simulator:RatePerSecond", 2000);
    private readonly int _symbolCount = config.GetValue("Simulator:SymbolCount", 5000);
    private readonly string? _hotSymbol = config["Simulator:HotSymbol"];
    private readonly double _hotShare = config.GetValue("Simulator:HotShare", 0.5);
    private readonly double _volatility = config.GetValue("Simulator:Volatility", 0.001); // stdev of each step, relative
    private readonly double _startPrice = config.GetValue("Simulator:StartPrice", 100.0);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var symbols = Symbols.Generate(_symbolCount);
        var hotIndex = string.IsNullOrWhiteSpace(_hotSymbol) ? -1 : Array.IndexOf(symbols, _hotSymbol.Trim().ToUpperInvariant());
        if (!string.IsNullOrWhiteSpace(_hotSymbol) && hotIndex < 0)
        {
            symbols = [.. symbols, _hotSymbol.Trim().ToUpperInvariant()];
            hotIndex = symbols.Length - 1;
        }
        var rng = new Random();
        var prices = symbols.Select(_ => _startPrice * (0.5 + rng.NextDouble())).ToArray();
        if (hotIndex >= 0) prices[hotIndex] = _startPrice;

        logger.LogInformation("Simulating {Rate}/s across {Count} symbols{Hot}", _rate, symbols.Length,
            hotIndex >= 0 ? $", hot symbol {symbols[hotIndex]} gets {_hotShare:P0}" : "");

        var db = redis.GetDatabase();
        var clock = Stopwatch.StartNew();
        long emitted = 0, reportedAt = 0, emittedAtReport = 0;

        while (!ct.IsCancellationRequested)
        {
            // Emit whatever the target rate says we owe since start (smooth even if a tick runs late).
            var due = (long)(clock.Elapsed.TotalSeconds * _rate) - emitted;
            if (due > 0)
            {
                if (due > _rate) { emitted += due - _rate; due = _rate; } // fell behind > 1 s: drop the backlog, don't burst
                var batch = db.CreateBatch();
                var tasks = new Task[due];
                var ts = Infra.NowMs();
                for (var i = 0; i < due; i++)
                {
                    var s = hotIndex >= 0 && rng.NextDouble() < _hotShare ? hotIndex : rng.Next(symbols.Length);
                    prices[s] = Math.Max(0.01, prices[s] * (1 + _volatility * NextGaussian(rng)));
                    tasks[i] = batch.StreamAddAsync(Keys.PricesStream, StreamCodec.EncodePrice(symbols[s], prices[s], ts),
                        maxLength: Keys.PricesMaxLen, useApproximateMaxLength: true);
                }
                batch.Execute();
                try { await Task.WhenAll(tasks); }
                catch (Exception ex) when (ex is RedisException or TimeoutException)
                {
                    logger.LogWarning("Publishing prices failed: {Error}", ex.Message);
                    await Task.Delay(1000, ct);
                }
                emitted += due;
            }

            var sec = (long)clock.Elapsed.TotalSeconds;
            if (sec - reportedAt >= 10)
            {
                logger.LogInformation("Published {Rate:0}/s ({Total} total){Hot}", (emitted - emittedAtReport) / (double)(sec - reportedAt), emitted,
                    hotIndex >= 0 ? $", {symbols[hotIndex]}={prices[hotIndex]:0.00}" : "");
                reportedAt = sec;
                emittedAtReport = emitted;
            }
            await Task.Delay(10, ct);
        }
    }

    private static double NextGaussian(Random rng)
    {
        var u1 = 1.0 - rng.NextDouble();
        var u2 = rng.NextDouble();
        return Math.Sqrt(-2.0 * Math.Log(u1)) * Math.Cos(2 * Math.PI * u2);
    }
}
