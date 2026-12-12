using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Dapper;
using Microsoft.Data.SqlClient;
using Shared;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddOpenApi();
builder.Services.AddStockAlertInfra(builder.Configuration);
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower);

// naive  = write SQL, then write Redis in the request (T1 failure: Redis down -> 500 after the alert is committed)
// outbox = alert + outbox row in one SQL transaction; the OutboxWorker writes Redis (T1 fix)
var mode = builder.Configuration.GetValue("Api:Mode", "outbox")!.Trim().ToLowerInvariant();

var app = builder.Build();
app.MapOpenApi();
app.UseWebSockets();
app.Logger.LogInformation("API running in {Mode} mode", mode);

const string AlertColumns = "id, user_id, symbol, target_price, direction, status, created_at, triggered_at";

app.MapGet("/health", async (SqlDb sql, IConnectionMultiplexer redis) =>
{
    var sqlStatus = await Probe(async () => { await using var c = await sql.OpenAsync(); await c.ExecuteScalarAsync("SELECT 1"); });
    var redisStatus = await Probe(() => redis.GetDatabase().PingAsync());
    // In outbox mode the API does not need Redis to accept alerts, so only SQL decides health.
    var healthy = sqlStatus == "ok" && (mode == "outbox" || redisStatus == "ok");
    var body = new { status = healthy ? "ok" : "degraded", mode, sql = sqlStatus, redis = redisStatus };
    return healthy ? Results.Ok(body) : Results.Json(body, statusCode: StatusCodes.Status503ServiceUnavailable);
});

app.MapPost("/api/alerts", async (CreateAlertRequest req, HttpRequest http, SqlDb sql, AlertCache cache) =>
{
    var errors = req.Validate();
    if (errors.Count > 0) return Results.ValidationProblem(errors);

    var symbol = req.Symbol!.Trim().ToUpperInvariant();
    var direction = DirectionExtensions.Parse(req.Direction!);
    string? key = http.Headers["Idempotency-Key"].FirstOrDefault()?.Trim();
    if (string.IsNullOrEmpty(key)) key = null;
    else if (key.Length > 100) return Results.BadRequest(new { error = "Idempotency-Key longer than 100 chars" });

    await using var conn = await sql.OpenAsync();
    var args = new { user_id = req.UserId, symbol, target_price = req.TargetPrice, direction = direction.ToWire(), key };

    if (mode == "naive")
    {
        // Naive: no transaction spanning both stores, and the key is ignored on purpose.
        var alert = await conn.QuerySingleAsync<AlertRow>(
            $"INSERT INTO alerts(user_id, symbol, target_price, direction) OUTPUT {Inserted(AlertColumns)} VALUES (@user_id, @symbol, @target_price, @direction)", args);
        await cache.AddAsync([alert.ToCached()]); // Redis down -> exception -> 500, but the row is already committed
        return Results.Created($"/api/alerts/{alert.Id}", alert);
    }

    await using var tx = conn.BeginTransaction();
    try
    {
        var alert = await conn.QuerySingleAsync<AlertRow>(
            $"INSERT INTO alerts(user_id, symbol, target_price, direction, idempotency_key) OUTPUT {Inserted(AlertColumns)} VALUES (@user_id, @symbol, @target_price, @direction, @key)",
            args, tx);
        await conn.ExecuteAsync("INSERT INTO outbox(alert_id, payload) VALUES (@id, @payload)",
            new { id = alert.Id, payload = JsonSerializer.Serialize(alert.ToCached()) }, tx);
        await tx.CommitAsync();
        return Results.Created($"/api/alerts/{alert.Id}", alert);
    }
    catch (SqlException ex) when (key is not null && ex.Number is 2601 or 2627)
    {
        // Same Idempotency-Key seen before: return the original alert instead of creating a duplicate.
        await tx.RollbackAsync();
        var existing = await conn.QuerySingleAsync<AlertRow>($"SELECT {AlertColumns} FROM alerts WHERE idempotency_key = @key", new { key });
        http.HttpContext.Response.Headers["Idempotent-Replayed"] = "true";
        return Results.Created($"/api/alerts/{existing.Id}", existing);
    }
});

app.MapGet("/api/alerts/{id:long}", async (long id, SqlDb sql) =>
{
    await using var conn = await sql.OpenAsync();
    var alert = await conn.QuerySingleOrDefaultAsync<AlertRow>($"SELECT {AlertColumns} FROM alerts WHERE id = @id", new { id });
    return alert is null ? Results.NotFound() : Results.Ok(alert);
});

// Live notifications for one user: ws://host:8080/ws?user_id=7
app.Map("/ws", async (HttpContext ctx, IConnectionMultiplexer redis) =>
{
    if (!ctx.WebSockets.IsWebSocketRequest || !long.TryParse(ctx.Request.Query["user_id"], out var userId))
    {
        ctx.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }
    using var ws = await ctx.WebSockets.AcceptWebSocketAsync();
    var queue = await redis.GetSubscriber().SubscribeAsync(RedisChannel.Literal(Keys.UserChannel(userId)));
    queue.OnMessage(async msg =>
    {
        if (ws.State != WebSocketState.Open) return;
        var bytes = Encoding.UTF8.GetBytes(msg.Message.ToString());
        await ws.SendAsync(bytes, WebSocketMessageType.Text, true, ctx.RequestAborted);
    });
    try
    {
        var buffer = new byte[1024];
        while (ws.State == WebSocketState.Open)
        {
            var r = await ws.ReceiveAsync(buffer, ctx.RequestAborted);
            if (r.MessageType == WebSocketMessageType.Close)
                await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);
        }
    }
    catch (OperationCanceledException) { }
    catch (WebSocketException) { }
    finally { await queue.UnsubscribeAsync(); }
});

app.Run();

static string Inserted(string columns) => string.Join(", ", columns.Split(", ").Select(c => "inserted." + c));

static async Task<string> Probe(Func<Task> check)
{
    try { await check(); return "ok"; }
    catch (Exception ex) { return ex.GetType().Name + ": " + ex.Message; }
}

record CreateAlertRequest(long UserId, string? Symbol, decimal TargetPrice, string? Direction)
{
    public Dictionary<string, string[]> Validate()
    {
        var e = new Dictionary<string, string[]>();
        if (UserId <= 0) e["user_id"] = ["must be a positive integer"];
        if (string.IsNullOrWhiteSpace(Symbol) || Symbol.Trim().Length > 16 || !Symbol.Trim().All(char.IsLetterOrDigit))
            e["symbol"] = ["1-16 letters or digits"];
        if (TargetPrice <= 0) e["target_price"] = ["must be greater than 0"];
        if (!DirectionExtensions.TryParse(Direction, out _)) e["direction"] = ["must be 'above' or 'below'"];
        return e;
    }
}

sealed class AlertRow
{
    public long Id { get; set; }
    public long UserId { get; set; }
    public string Symbol { get; set; } = "";
    public decimal TargetPrice { get; set; }
    public string Direction { get; set; } = "";
    public string Status { get; set; } = "";
    public DateTime CreatedAt { get; set; }
    public DateTime? TriggeredAt { get; set; }

    public CachedAlert ToCached() => new(Id, Symbol, (double)TargetPrice, Direction);
}
