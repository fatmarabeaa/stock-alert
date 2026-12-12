namespace Shared;

/// <summary>Redis key / stream names. See CONTRACTS.md.</summary>
public static class Keys
{
    public const string PricesStream = "prices";
    public const string EngineGroup = "engine";
    public const int PricesMaxLen = 1_000_000;

    public const string TriggeredStream = "alerts.triggered";
    public const string NotifierGroup = "notifier";

    /// <summary>Phase 1 (naive): one hash per symbol, field = alert id.</summary>
    public static string AlertHash(string symbol) => $"alerts:hash:{symbol}";

    /// <summary>Phase 3: one sorted set per symbol and direction, score = target price.</summary>
    public static string AlertZset(string symbol, Direction direction) => $"alerts:{symbol}:{direction.ToWire()}";

    /// <summary>Pub/Sub channel the API WebSocket listens on.</summary>
    public static string UserChannel(long userId) => $"notifications:{userId}";

    /// <summary>Counts every notification actually sent for an alert (used by the T3 test).</summary>
    public static string SentCounter(long alertId) => $"notif:sent:{alertId}";

    public static string Metrics(string component, string instance) => $"metrics:{component}:{instance}";
}
