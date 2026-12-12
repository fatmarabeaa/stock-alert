using System.Globalization;
using StackExchange.Redis;

namespace Shared;

/// <summary>Encodes / decodes stream entries. Field names follow CONTRACTS.md.</summary>
public static class StreamCodec
{
    public static NameValueEntry[] EncodePrice(string symbol, double price, long tsMs) =>
    [
        new("symbol", symbol),
        new("price", PriceTick.Format(price)),
        new("ts", tsMs),
    ];

    public static bool TryDecodePrice(StreamEntry entry, out PriceTick tick)
    {
        tick = default;
        string? symbol = entry["symbol"];
        if (symbol is null
            || !double.TryParse((string?)entry["price"], NumberStyles.Float, CultureInfo.InvariantCulture, out var price)
            || !long.TryParse((string?)entry["ts"], out var ts))
            return false;
        tick = new PriceTick(symbol, price, ts);
        return true;
    }

    public static NameValueEntry[] EncodeTrigger(TriggerEvent e) =>
    [
        new("alert_id", e.AlertId),
        new("symbol", e.Symbol),
        new("price", PriceTick.Format(e.Price)),
        new("price_ts", e.PriceTsMs),
    ];

    public static bool TryDecodeTrigger(StreamEntry entry, out TriggerEvent e)
    {
        e = default;
        string? symbol = entry["symbol"];
        if (symbol is null
            || !long.TryParse((string?)entry["alert_id"], out var id)
            || !double.TryParse((string?)entry["price"], NumberStyles.Float, CultureInfo.InvariantCulture, out var price)
            || !long.TryParse((string?)entry["price_ts"], out var ts))
            return false;
        e = new TriggerEvent(id, symbol, price, ts);
        return true;
    }

    /// <summary>Creates a consumer group at the end of the stream (MKSTREAM). Ignores "already exists".</summary>
    public static async Task EnsureGroupAsync(IDatabase db, string stream, string group)
    {
        try { await db.StreamCreateConsumerGroupAsync(stream, group, StreamPosition.NewMessages, createStream: true); }
        catch (RedisServerException ex) when (ex.Message.Contains("BUSYGROUP")) { }
    }
}

public static class Symbols
{
    private static readonly string[] Real =
        ["AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "META", "TSLA", "AMD", "NFLX", "INTC"];

    /// <summary>Real tickers first, then synthetic S0010, S0011, ...</summary>
    public static string[] Generate(int count) =>
        Enumerable.Range(0, count).Select(i => i < Real.Length ? Real[i] : $"S{i:0000}").ToArray();
}
