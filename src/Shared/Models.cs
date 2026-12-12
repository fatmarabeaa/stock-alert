using System.Globalization;
using System.Text.Json.Serialization;

namespace Shared;

public enum Direction { Above, Below }

public static class DirectionExtensions
{
    public static string ToWire(this Direction d) => d == Direction.Above ? "above" : "below";

    public static bool TryParse(string? value, out Direction direction)
    {
        switch (value?.Trim().ToLowerInvariant())
        {
            case "above": direction = Direction.Above; return true;
            case "below": direction = Direction.Below; return true;
            default: direction = default; return false;
        }
    }

    public static Direction Parse(string value) =>
        TryParse(value, out var d) ? d : throw new FormatException($"Unknown direction '{value}'");
}

/// <summary>The minimum the cache needs to know about an alert. Also the outbox payload.</summary>
public sealed record CachedAlert(
    [property: JsonPropertyName("id")] long Id,
    [property: JsonPropertyName("symbol")] string Symbol,
    [property: JsonPropertyName("target_price")] double TargetPrice,
    [property: JsonPropertyName("direction")] string DirectionWire)
{
    [JsonIgnore] public Direction Direction => DirectionExtensions.Parse(DirectionWire);
}

/// <summary>Value stored in the naive hash: {"target_price":190,"direction":"above"}.</summary>
public sealed record HashAlertValue(
    [property: JsonPropertyName("target_price")] double TargetPrice,
    [property: JsonPropertyName("direction")] string Direction);

/// <summary>A price update from the stream.</summary>
public readonly record struct PriceTick(string Symbol, double Price, long TsMs)
{
    public static string Format(double price) => price.ToString("0.####", CultureInfo.InvariantCulture);
}

/// <summary>Event on the alerts.triggered stream. Delivered at least once.</summary>
public readonly record struct TriggerEvent(long AlertId, string Symbol, double Price, long PriceTsMs);
