using Engine;
using Shared;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddStockAlertInfra(builder.Configuration);

// Both roles run in one process by default; set Engine:Roles to "matcher" or "notifier" to split them.
var roles = (builder.Configuration["Engine:Roles"] ?? "matcher,notifier").ToLowerInvariant();
if (roles.Contains("matcher")) builder.Services.AddHostedService<MatcherWorker>();
if (roles.Contains("notifier")) builder.Services.AddHostedService<NotifierWorker>();

var host = builder.Build();
host.Run();
