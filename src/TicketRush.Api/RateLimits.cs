using System.Threading.RateLimiting;
using Microsoft.AspNetCore.RateLimiting;
using TicketRush.Core.Options;

namespace TicketRush.Api;

public static class RateLimits
{
    public const string PerClient = "per-client";

    /// <summary>Fixed window per API key (or per IP for anonymous calls). Excess requests get 429 at once.</summary>
    public static IServiceCollection AddTicketRushRateLimits(this IServiceCollection services, SecurityOptions security)
    {
        services.AddRateLimiter(options =>
        {
            options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
            options.OnRejected = (context, _) =>
            {
                context.HttpContext.Response.Headers.RetryAfter = "1";
                return ValueTask.CompletedTask;
            };
            options.AddPolicy(PerClient, http =>
            {
                var key = http.Request.Headers[ApiKeyFilter.Header].ToString();
                var partition = key.Length is > 0 and <= 256
                    ? "key:" + ApiKeyFilter.Fingerprint(key)
                    : "ip:" + (http.Connection.RemoteIpAddress?.ToString() ?? "unknown");
                return RateLimitPartition.GetFixedWindowLimiter(partition, _ => new FixedWindowRateLimiterOptions
                {
                    PermitLimit = security.RequestsPerSecondPerClient,
                    Window = TimeSpan.FromSeconds(1),
                    QueueLimit = 0,
                });
            });
        });
        return services;
    }
}
