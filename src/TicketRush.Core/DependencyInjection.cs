using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Caching;
using TicketRush.Core.Data;
using TicketRush.Core.Health;
using TicketRush.Core.Messaging;
using TicketRush.Core.Options;

namespace TicketRush.Core;

public static class DependencyInjection
{
    /// <summary>Registrations shared by the API and the worker.</summary>
    public static IServiceCollection AddTicketRushCore(this IServiceCollection services, IConfiguration configuration, string clientName)
    {
        services.AddOptions<SqlOptions>().Bind(configuration.GetSection(SqlOptions.Section)).ValidateDataAnnotations().ValidateOnStart();
        services.AddOptions<RedisOptions>().Bind(configuration.GetSection(RedisOptions.Section)).ValidateDataAnnotations().ValidateOnStart();
        services.AddOptions<CacheOptions>().Bind(configuration.GetSection(CacheOptions.Section)).ValidateDataAnnotations().ValidateOnStart();
        services.AddOptions<RabbitOptions>().Bind(configuration.GetSection(RabbitOptions.Section)).ValidateDataAnnotations().ValidateOnStart();

        services.AddSingleton(TimeProvider.System);

        // Redis: AbortOnConnectFail=false -> the app starts (and serves from SQL) even if Redis is down.
        services.AddSingleton<IConnectionMultiplexer>(sp =>
        {
            var options = ConfigurationOptions.Parse(sp.GetRequiredService<IOptions<RedisOptions>>().Value.Configuration);
            options.AbortOnConnectFail = false;
            options.ConnectTimeout = 3_000;
            options.SyncTimeout = 1_000;
            options.AsyncTimeout = 1_000;
            options.ClientName = clientName;
            return ConnectionMultiplexer.Connect(options);
        });
        services.AddSingleton<ICacheStore, RedisCacheStore>();
        services.AddSingleton<IRequestStatusStore, RedisRequestStatusStore>();
        services.AddSingleton(sp =>
        {
            var o = sp.GetRequiredService<IOptions<CacheOptions>>().Value;
            return new CircuitBreaker(o.FailuresBeforeBreak, TimeSpan.FromSeconds(o.BreakSeconds), sp.GetRequiredService<TimeProvider>());
        });

        services.AddSingleton<SqlConnectionFactory>();
        services.AddSingleton<DatabaseInitializer>();
        services.AddSingleton<IShowRepository, SqlShowRepository>();
        services.AddSingleton<IReservationRepository, SqlReservationRepository>();
        services.AddSingleton<ShowCache>();

        services.AddSingleton(sp => new RabbitConnectionProvider(sp.GetRequiredService<IOptions<RabbitOptions>>(), clientName));

        services.AddHealthChecks()
            .AddCheck<SqlHealthCheck>("sqlserver", tags: ["ready"])
            .AddCheck<RedisHealthCheck>("redis", tags: ["ready"])
            .AddCheck<RabbitHealthCheck>("rabbitmq", tags: ["ready"]);

        return services;
    }
}
