using System.Text.Json;
using Shared;
using StackExchange.Redis;

namespace Shared.Tests;

public class MatchingTests
{
    [Theory]
    [InlineData(Direction.Above, 190, 189.99, false)]
    [InlineData(Direction.Above, 190, 190, true)]
    [InlineData(Direction.Above, 190, 191, true)]
    [InlineData(Direction.Below, 190, 190.01, false)]
    [InlineData(Direction.Below, 190, 190, true)]
    [InlineData(Direction.Below, 190, 150, true)]
    public void Crosses(Direction dir, double target, double price, bool expected) =>
        Assert.Equal(expected, Matching.Crosses(dir, target, price));

    [Fact]
    public void ZsetRange_matches_Crosses_for_every_target()
    {
        // The sorted-set range must return exactly the alerts the naive scan would trigger.
        const double price = 190;
        foreach (var dir in new[] { Direction.Above, Direction.Below })
        {
            var (min, max) = Matching.ZsetRange(dir, price);
            for (var target = 150.0; target <= 230; target += 0.5)
                Assert.Equal(Matching.Crosses(dir, target, price), target >= min && target <= max);
        }
    }

    [Theory]
    [InlineData("above", Direction.Above)]
    [InlineData(" BELOW ", Direction.Below)]
    public void Direction_parses(string wire, Direction expected)
    {
        Assert.True(DirectionExtensions.TryParse(wire, out var d));
        Assert.Equal(expected, d);
    }

    [Fact]
    public void Direction_rejects_unknown() => Assert.False(DirectionExtensions.TryParse("sideways", out _));

    [Fact]
    public void Keys_follow_contract()
    {
        Assert.Equal("alerts:hash:AAPL", Keys.AlertHash("AAPL"));
        Assert.Equal("alerts:AAPL:above", Keys.AlertZset("AAPL", Direction.Above));
        Assert.Equal("alerts:AAPL:below", Keys.AlertZset("AAPL", Direction.Below));
    }

    [Fact]
    public void Hash_value_matches_contract_json() =>
        Assert.Equal("""{"target_price":190,"direction":"above"}""", JsonSerializer.Serialize(new HashAlertValue(190, "above")));

    [Fact]
    public void Outbox_payload_round_trips()
    {
        var alert = new CachedAlert(42, "AAPL", 190.5, "below");
        var back = JsonSerializer.Deserialize<CachedAlert>(JsonSerializer.Serialize(alert))!;
        Assert.Equal(alert, back);
        Assert.Equal(Direction.Below, back.Direction);
    }

    [Fact]
    public void Price_stream_entry_round_trips()
    {
        var fields = StreamCodec.EncodePrice("AAPL", 190.1234, 1_700_000_000_123);
        Assert.True(StreamCodec.TryDecodePrice(new StreamEntry("1-0", fields), out var tick));
        Assert.Equal(new PriceTick("AAPL", 190.1234, 1_700_000_000_123), tick);
    }

    [Fact]
    public void Trigger_stream_entry_round_trips()
    {
        var e = new TriggerEvent(7, "MSFT", 410.5, 1_700_000_000_999);
        Assert.True(StreamCodec.TryDecodeTrigger(new StreamEntry("1-0", StreamCodec.EncodeTrigger(e)), out var back));
        Assert.Equal(e, back);
    }

    [Fact]
    public void Symbols_start_with_real_tickers_and_are_unique()
    {
        var s = Symbols.Generate(5000);
        Assert.Equal("AAPL", s[0]);
        Assert.Equal(5000, s.Distinct().Count());
    }
}

public class LatencyRecorderTests
{
    [Fact]
    public void Percentiles_are_exact_below_cap()
    {
        var r = new LatencyRecorder();
        for (var i = 1; i <= 100; i++) r.Record(i);
        var s = r.SnapshotAndReset();
        Assert.Equal(100, s.Count);
        Assert.Equal(50, s.P50);
        Assert.Equal(99, s.P99);
        Assert.Equal(100, s.Max);
        Assert.Equal(100, s.Buckets.Sum());
    }

    [Fact]
    public void Reset_starts_a_new_window()
    {
        var r = new LatencyRecorder();
        r.Record(5);
        r.SnapshotAndReset();
        Assert.Equal(0, r.SnapshotAndReset().Count);
    }

    [Fact]
    public void Reservoir_keeps_count_when_capped()
    {
        var r = new LatencyRecorder(maxSamples: 10);
        for (var i = 0; i < 1000; i++) r.Record(i);
        var s = r.SnapshotAndReset();
        Assert.Equal(1000, s.Count);
        Assert.Equal(10, s.Buckets.Sum());
    }
}
