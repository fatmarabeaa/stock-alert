using System.Text;

namespace Shared;

/// <summary>
/// Thread-safe latency recorder. Keeps raw samples for the current window (capped) so
/// percentiles are exact, plus a fixed bucket histogram for printing.
/// </summary>
public sealed class LatencyRecorder(int maxSamples = 200_000)
{
    public static readonly double[] BucketBoundsMs = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 30000];

    private readonly object _lock = new();
    private List<double> _samples = new();
    private long _count;

    public void Record(double ms)
    {
        lock (_lock)
        {
            _count++;
            if (_samples.Count < maxSamples) _samples.Add(ms);
            else
            {
                // reservoir sampling keeps the window representative once the cap is hit
                var i = Random.Shared.NextInt64(_count);
                if (i < maxSamples) _samples[(int)i] = ms;
            }
        }
    }

    /// <summary>Returns stats for the window since the last call and starts a new window.</summary>
    public LatencySnapshot SnapshotAndReset()
    {
        List<double> samples;
        long count;
        lock (_lock)
        {
            samples = _samples;
            count = _count;
            _samples = new List<double>(Math.Min(samples.Count, maxSamples));
            _count = 0;
        }
        return LatencySnapshot.From(samples, count);
    }
}

public sealed record LatencySnapshot(long Count, double P50, double P95, double P99, double Max, long[] Buckets)
{
    public static LatencySnapshot From(List<double> samples, long count)
    {
        var buckets = new long[LatencyRecorder.BucketBoundsMs.Length + 1];
        if (samples.Count == 0) return new LatencySnapshot(count, 0, 0, 0, 0, buckets);
        samples.Sort();
        foreach (var s in samples)
        {
            var i = Array.FindIndex(LatencyRecorder.BucketBoundsMs, b => s <= b);
            buckets[i < 0 ? buckets.Length - 1 : i]++;
        }
        return new LatencySnapshot(count, Percentile(samples, 50), Percentile(samples, 95), Percentile(samples, 99), samples[^1], buckets);
    }

    public static double Percentile(List<double> sorted, double p)
    {
        if (sorted.Count == 0) return 0;
        var rank = (int)Math.Ceiling(p / 100.0 * sorted.Count) - 1;
        return sorted[Math.Clamp(rank, 0, sorted.Count - 1)];
    }

    public override string ToString() => $"n={Count} p50={P50:0.0}ms p95={P95:0.0}ms p99={P99:0.0}ms max={Max:0.0}ms";

    public string Histogram()
    {
        var sb = new StringBuilder();
        var total = Math.Max(1, Buckets.Sum());
        for (var i = 0; i < Buckets.Length; i++)
        {
            var label = i < LatencyRecorder.BucketBoundsMs.Length ? $"<= {LatencyRecorder.BucketBoundsMs[i],6} ms" : $" > {LatencyRecorder.BucketBoundsMs[^1],6} ms";
            var bar = new string('#', (int)Math.Round(40.0 * Buckets[i] / total));
            sb.AppendLine($"{label} | {Buckets[i],8} | {bar}");
        }
        return sb.ToString();
    }
}
