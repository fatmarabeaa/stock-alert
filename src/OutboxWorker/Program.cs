using OutboxWorker;
using Shared;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddStockAlertInfra(builder.Configuration);
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
