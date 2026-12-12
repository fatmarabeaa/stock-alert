namespace Shared;

public static class Matching
{
    /// <summary>True when <paramref name="price"/> has reached the alert's target.</summary>
    public static bool Crosses(Direction direction, double target, double price) =>
        direction == Direction.Above ? price >= target : price <= target;

    /// <summary>
    /// Score range of the sorted set that holds exactly the alerts triggered by <paramref name="price"/>.
    /// above: target &lt;= price  -> [-inf, price];  below: target &gt;= price -> [price, +inf].
    /// </summary>
    public static (double Min, double Max) ZsetRange(Direction direction, double price) =>
        direction == Direction.Above ? (double.NegativeInfinity, price) : (price, double.PositiveInfinity);
}
