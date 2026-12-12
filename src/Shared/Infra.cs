using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Shared;

/// <summary>Opens SQL Server connections.</summary>
public sealed class SqlDb(string connectionString)
{
    public string ConnectionString { get; } = connectionString;

    public async Task<SqlConnection> OpenAsync(CancellationToken ct = default)
    {
        var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        return conn;
    }
}

public static class Infra
{
    public static string SqlConnectionString(IConfiguration config) =>
        config.GetConnectionString("Sql")
        ?? $"Server=localhost;Database=StockAlert;User Id=sa;Password={Environment.GetEnvironmentVariable("MSSQL_SA_PASSWORD")};TrustServerCertificate=True";

    public static string RedisConnectionString(IConfiguration config) =>
        config.GetConnectionString("Redis") ?? "localhost:6379,abortConnect=false";

    /// <summary>Registers Redis, SQL Server and the alert cache.</summary>
    public static IServiceCollection AddStockAlertInfra(this IServiceCollection services, IConfiguration config)
    {
        Dapper.DefaultTypeMap.MatchNamesWithUnderscores = true; // user_id -> UserId
        // abortConnect=false: the process starts even when Redis is down and reconnects on its own.
        services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(RedisConnectionString(config)));
        services.AddSingleton(new SqlDb(SqlConnectionString(config)));
        services.AddSingleton<AlertCache>();
        return services;
    }

    /// <summary>Runs <paramref name="action"/> until it succeeds, backing off up to 5 s between tries.</summary>
    public static async Task RetryForeverAsync(Func<Task> action, ILogger logger, string what, CancellationToken ct)
    {
        var delay = TimeSpan.FromMilliseconds(250);
        while (true)
        {
            try { await action(); return; }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning("{What} failed ({Error}); retrying in {Delay} ms", what, ex.Message, delay.TotalMilliseconds);
                await Task.Delay(delay, ct);
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 5000));
            }
        }
    }

    public static long NowMs() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
}
