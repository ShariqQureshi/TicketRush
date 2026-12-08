using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Domain;
using TicketRush.Core.Options;

namespace TicketRush.Core.Caching;

/// <summary>
/// Read path:  Redis  ->  (miss, or Redis down)  ->  SQL Server  ->  write back to Redis.
/// Write path: after every committed change the NEW row is pushed into Redis straight away
/// (write-through), so readers never wait for a TTL to see fresh seat counts.
///
/// * TTL is at most 10 minutes; unchanged shows simply stay cached until then.
/// * Versioned writes (SQL rowversion + Lua compare) - older data can never overwrite newer data.
/// * Single-flight: thousands of concurrent misses for one show cause ONE SQL query per instance.
/// * Negative caching: unknown ids are cached briefly so they can't be used to hammer SQL Server.
/// * Circuit breaker: while Redis is down we stop paying its timeout on every request.
/// </summary>
public sealed class ShowCache
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly ICacheStore _cache;
    private readonly IShowRepository _repository;
    private readonly CircuitBreaker _breaker;
    private readonly CacheOptions _options;
    private readonly ILogger<ShowCache> _logger;
    private readonly ConcurrentDictionary<int, Lazy<Task<Show?>>> _inFlight = new();

    public ShowCache(
        ICacheStore cache,
        IShowRepository repository,
        CircuitBreaker breaker,
        IOptions<CacheOptions> options,
        ILogger<ShowCache> logger)
    {
        _cache = cache;
        _repository = repository;
        _breaker = breaker;
        _options = options.Value;
        _logger = logger;
    }

    internal static string Key(int showId) => $"show:{showId}";

    public async Task<(Show? Show, DataSource Source)> GetAsync(int id, CancellationToken ct)
    {
        if (_breaker.AllowRequest())
        {
            try
            {
                var cached = await _cache.GetAsync(Key(id), ct).ConfigureAwait(false);
                _breaker.RecordSuccess();
                if (cached is not null)
                {
                    var entry = JsonSerializer.Deserialize<CacheEntry>(cached, Json);
                    if (entry is not null)
                        return (entry.Data, DataSource.Cache);
                }
            }
            catch (CacheUnavailableException ex)
            {
                _breaker.RecordFailure();
                _logger.LogWarning(ex, "Redis unavailable, reading show {ShowId} from SQL Server", id);
            }
            catch (JsonException ex)
            {
                _logger.LogWarning(ex, "Ignoring corrupt cache entry for show {ShowId}", id);
            }
        }

        var show = await LoadOnceAsync(id, ct).ConfigureAwait(false);
        if (show is null)
            await TryWriteAsync(id, version: 0, null, _options.NegativeTtlSeconds, ct).ConfigureAwait(false);
        else
            await TryWriteAsync(id, show.Version, show, _options.ShowTtlSeconds, ct).ConfigureAwait(false);
        return (show, DataSource.Database);
    }

    /// <summary>Write-through: push freshly committed rows into Redis immediately.</summary>
    public async Task RefreshAsync(IEnumerable<Show> changedShows, CancellationToken ct)
    {
        foreach (var show in changedShows)
            await TryWriteAsync(show.Id, show.Version, show, _options.ShowTtlSeconds, ct).ConfigureAwait(false);
    }

    public async Task<Show?> AddSeatsAsync(int id, int seats, CancellationToken ct)
    {
        var updated = await _repository.AddSeatsAsync(id, seats, ct).ConfigureAwait(false);
        if (updated is not null)
            await RefreshAsync([updated], ct).ConfigureAwait(false);
        return updated;
    }

    private Task<Show?> LoadOnceAsync(int id, CancellationToken ct)
    {
        // The shared load isn't tied to the first caller's token: one cancelled request
        // must not fail everybody else waiting for the same row.
        var lazy = _inFlight.GetOrAdd(
            id,
            key => new Lazy<Task<Show?>>(() => LoadAndForgetAsync(key), LazyThreadSafetyMode.ExecutionAndPublication));
        return lazy.Value.WaitAsync(ct);
    }

    private async Task<Show?> LoadAndForgetAsync(int id)
    {
        try
        {
            return await _repository.GetAsync(id, CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _inFlight.TryRemove(id, out _);
        }
    }

    private async Task TryWriteAsync(int id, long version, Show? show, int ttlSeconds, CancellationToken ct)
    {
        if (!_breaker.AllowRequest())
            return;
        try
        {
            var json = JsonSerializer.Serialize(new CacheEntry(version, show), Json);
            await _cache.SetIfNewerAsync(Key(id), version, json, Jitter(ttlSeconds), ct).ConfigureAwait(false);
            _breaker.RecordSuccess();
        }
        catch (CacheUnavailableException ex)
        {
            _breaker.RecordFailure();
            _logger.LogWarning(ex, "Could not write show {ShowId} to Redis; readers fall back to SQL Server", id);
        }
    }

    /// <summary>Spread TTLs by +/- jitter, never above the configured maximum (10 minutes).</summary>
    private TimeSpan Jitter(int seconds)
    {
        var factor = 1 - (RandomNumberGenerator.GetInt32(0, 1001) / 1000.0 * _options.TtlJitter);
        return TimeSpan.FromSeconds(Math.Max(1, seconds * factor));
    }

    internal sealed record CacheEntry(long V, Show? Data);
}
