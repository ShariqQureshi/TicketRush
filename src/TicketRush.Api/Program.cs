using System.Text.Json.Serialization;
using Microsoft.Extensions.Options;
using TicketRush.Api;
using TicketRush.Core;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Data;
using TicketRush.Core.Messaging;
using TicketRush.Core.Options;

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.ConfigureKestrel(o =>
{
    o.AddServerHeader = false;
    o.Limits.MaxRequestBodySize = 8 * 1024; // reservation bodies are tiny; refuse anything big
    o.Limits.MaxRequestHeadersTotalSize = 16 * 1024;
});

builder.Services.AddTicketRushCore(builder.Configuration, clientName: $"ticketrush-api-{Environment.MachineName}");
builder.Services.AddOptions<IngestionOptions>().Bind(builder.Configuration.GetSection(IngestionOptions.Section)).ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddOptions<SecurityOptions>().Bind(builder.Configuration.GetSection(SecurityOptions.Section)).ValidateDataAnnotations().ValidateOnStart();

// Write path: HTTP -> in-memory buffer -> RabbitMQ (group commit with publisher confirms).
builder.Services.AddSingleton<IBatchPublisher, RabbitBatchPublisher>();
builder.Services.AddSingleton<QueueDepthMonitor>();
builder.Services.AddSingleton<ILoadShedder>(sp => sp.GetRequiredService<QueueDepthMonitor>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<QueueDepthMonitor>());
builder.Services.AddSingleton<IngestionBuffer>();
builder.Services.AddSingleton<IReservationIngestion>(sp => sp.GetRequiredService<IngestionBuffer>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<IngestionBuffer>());

var security = builder.Configuration.GetSection(SecurityOptions.Section).Get<SecurityOptions>() ?? new SecurityOptions();
builder.Services.AddTicketRushRateLimits(security);
builder.Services.AddProblemDetails();
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));

var app = builder.Build();

app.UseExceptionHandler(); // RFC 7807 problem details, never stack traces
app.UseStatusCodePages();
app.Use(async (context, next) =>
{
    context.Response.Headers.XContentTypeOptions = "nosniff";
    context.Response.Headers["Referrer-Policy"] = "no-referrer";
    await next(context);
});
app.UseRateLimiter();

if (app.Services.GetRequiredService<IOptions<SqlOptions>>().Value.InitializeDatabase)
    await app.Services.GetRequiredService<DatabaseInitializer>().InitializeAsync(app.Lifetime.ApplicationStopping);

app.MapTicketRushEndpoints();
app.MapHealthChecks("/health/live", new() { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new() { Predicate = c => c.Tags.Contains("ready") });

await app.RunAsync();

/// <summary>Exposed for integration tests.</summary>
public partial class Program;
