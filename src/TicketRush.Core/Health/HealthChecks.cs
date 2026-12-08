using Microsoft.Extensions.Diagnostics.HealthChecks;
using StackExchange.Redis;
using TicketRush.Core.Data;
using TicketRush.Core.Messaging;

namespace TicketRush.Core.Health;

/// <summary>Redis down = Degraded, not Unhealthy: reads fall back to SQL Server.</summary>
public sealed class RedisHealthCheck(IConnectionMultiplexer redis) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(redis.IsConnected
            ? HealthCheckResult.Healthy("Redis connected")
            : HealthCheckResult.Degraded("Redis unavailable - serving from SQL Server"));
}

public sealed class SqlHealthCheck(SqlConnectionFactory factory) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var connection = await factory.OpenAsync(cancellationToken);
            await using var command = factory.Command(connection, "SELECT 1");
            await command.ExecuteScalarAsync(cancellationToken);
            return HealthCheckResult.Healthy("SQL Server reachable");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("SQL Server unreachable", ex);
        }
    }
}

public sealed class RabbitHealthCheck(RabbitConnectionProvider connections) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            return Task.FromResult(connections.Get().IsOpen
                ? HealthCheckResult.Healthy("RabbitMQ connected")
                : HealthCheckResult.Unhealthy("RabbitMQ connection closed"));
        }
        catch (Exception ex)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("RabbitMQ unreachable", ex));
        }
    }
}
