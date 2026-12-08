using TicketRush.Core;
using TicketRush.Core.Messaging;
using TicketRush.Core.Options;
using TicketRush.Core.Processing;
using TicketRush.Worker;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.ConfigureKestrel(o => o.AddServerHeader = false);

builder.Services.AddTicketRushCore(builder.Configuration, clientName: $"ticketrush-worker-{Environment.MachineName}");
builder.Services.AddOptions<WorkerOptions>()
    .Bind(builder.Configuration.GetSection(WorkerOptions.Section))
    .ValidateDataAnnotations()
    .ValidateOnStart();
builder.Services.AddSingleton<DeliveryRepublisher>();
builder.Services.AddSingleton<ReservationBatchProcessor>();
builder.Services.AddHostedService<ReservationConsumer>();

var app = builder.Build();

// The worker only exposes health endpoints (for Docker / Kubernetes probes).
app.MapHealthChecks("/health/live", new() { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new() { Predicate = c => c.Tags.Contains("ready") });

await app.RunAsync();
