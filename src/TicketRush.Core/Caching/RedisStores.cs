using System.Globalization;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Domain;
using TicketRush.Core.Options;

namespace TicketRush.Core.Caching;

public sealed class RedisCacheStore : ICacheStore
{
    // Compare-and-set on the "v" field of the cached JSON. Runs atomically inside Redis.
    private const string SetIfNewerScript = """
        local current = redis.call('GET', KEYS[1])
        if current then
          local ok, entry = pcall(cjson.decode, current)
          if ok and type(entry) == 'table' and tonumber(entry['v']) and tonumber(entry['v']) >= tonumber(ARGV[1]) then
            return 0
          end
        end
        redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
        return 1
        """;

    private readonly IConnectionMultiplexer _redis;
    private readonly string _prefix;

    public RedisCacheStore(IConnectionMultiplexer redis, IOptions<RedisOptions> options)
    {
        _redis = redis;
        _prefix = options.Value.KeyPrefix + ":";
    }

    private IDatabase Db => _redis.GetDatabase();

    public async Task<string?> GetAsync(string key, CancellationToken ct)
    {
        try
        {
            var value = await Db.StringGetAsync(_prefix + key).WaitAsync(ct).ConfigureAwait(false);
            return value.HasValue ? value.ToString() : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            throw new CacheUnavailableException("Redis GET failed", ex);
        }
    }

    public async Task<bool> SetIfNewerAsync(string key, long version, string value, TimeSpan ttl, CancellationToken ct)
    {
        try
        {
            var result = await Db.ScriptEvaluateAsync(
                    SetIfNewerScript,
                    [(RedisKey)(_prefix + key)],
                    [version, value, (long)ttl.TotalMilliseconds])
                .WaitAsync(ct)
                .ConfigureAwait(false);
            return (int)result == 1;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            throw new CacheUnavailableException("Redis SET failed", ex);
        }
    }
}

/// <summary>Reservation status in a Redis hash per request: rush:req:{id} -> state, reason, ...</summary>
public sealed class RedisRequestStatusStore : IRequestStatusStore
{
    private static readonly TimeSpan StatusTtl = TimeSpan.FromHours(24);
    private readonly IConnectionMultiplexer _redis;
    private readonly string _prefix;

    public RedisRequestStatusStore(IConnectionMultiplexer redis, IOptions<RedisOptions> options)
    {
        _redis = redis;
        _prefix = options.Value.KeyPrefix + ":";
    }

    private IDatabase Db => _redis.GetDatabase();

    private string StatusKey(Guid id) => $"{_prefix}req:{id:N}";

    private static string Iso(DateTime value) => value.ToString("O", CultureInfo.InvariantCulture);

    public async Task MarkQueuedAsync(IReadOnlyCollection<ReservationMessage> requests, CancellationToken ct)
    {
        var batch = Db.CreateBatch();
        var tasks = new List<Task>(requests.Count * 3);
        foreach (var r in requests)
        {
            var key = StatusKey(r.RequestId);
            // HSETNX: never overwrite a final state written by a fast worker.
            tasks.Add(batch.HashSetAsync(key, "state", nameof(ReservationState.Queued), When.NotExists));
            tasks.Add(batch.HashSetAsync(key, "updatedAt", Iso(DateTime.UtcNow), When.NotExists));
            tasks.Add(batch.KeyExpireAsync(key, StatusTtl));
        }

        batch.Execute();
        await Task.WhenAll(tasks).WaitAsync(ct).ConfigureAwait(false);
    }

    public async Task SaveFinalAsync(IReadOnlyCollection<ReservationStatus> statuses, CancellationToken ct)
    {
        var batch = Db.CreateBatch();
        var tasks = new List<Task>(statuses.Count * 2);
        foreach (var s in statuses)
        {
            var key = StatusKey(s.RequestId);
            var fields = new List<HashEntry>
            {
                new("state", s.State.ToString()),
                new("updatedAt", Iso(s.UpdatedAtUtc)),
                new("reason", s.Reason ?? ""),
            };
            if (s.ShowId is { } showId)
                fields.Add(new("showId", showId));
            if (s.Seats is { } seats)
                fields.Add(new("seats", seats));
            tasks.Add(batch.HashSetAsync(key, fields.ToArray()));
            tasks.Add(batch.KeyExpireAsync(key, StatusTtl));
        }

        batch.Execute();
        await Task.WhenAll(tasks).WaitAsync(ct).ConfigureAwait(false);
    }

    public async Task<ReservationStatus?> GetAsync(Guid requestId, CancellationToken ct)
    {
        var entries = await Db.HashGetAllAsync(StatusKey(requestId)).WaitAsync(ct).ConfigureAwait(false);
        if (entries.Length == 0)
            return null;
        var map = entries.ToDictionary(e => e.Name.ToString(), e => e.Value.ToString());
        if (!Enum.TryParse<ReservationState>(map.GetValueOrDefault("state"), out var state))
            return null;
        _ = DateTime.TryParse(map.GetValueOrDefault("updatedAt"), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var updated);
        int? showId = int.TryParse(map.GetValueOrDefault("showId"), out var sid) ? sid : null;
        int? seats = int.TryParse(map.GetValueOrDefault("seats"), out var st) ? st : null;
        var reason = map.GetValueOrDefault("reason");
        return new ReservationStatus(requestId, state, updated, string.IsNullOrEmpty(reason) ? null : reason, showId, seats);
    }

    public async Task<Guid?> TryClaimIdempotencyKeyAsync(string key, Guid requestId, TimeSpan ttl, CancellationToken ct)
    {
        var redisKey = $"{_prefix}idem:{key}";
        var claimed = await Db.StringSetAsync(redisKey, requestId.ToString("N"), ttl, When.NotExists).WaitAsync(ct).ConfigureAwait(false);
        if (claimed)
            return null;
        var existing = await Db.StringGetAsync(redisKey).WaitAsync(ct).ConfigureAwait(false);
        return Guid.TryParse(existing.ToString(), out var id) ? id : null;
    }

    public async Task ReleaseIdempotencyKeyAsync(string key, Guid requestId, CancellationToken ct)
    {
        // Delete only if the key is still ours (compare-and-delete).
        const string script = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end";
        await Db.ScriptEvaluateAsync(script, [(RedisKey)$"{_prefix}idem:{key}"], [requestId.ToString("N")])
            .WaitAsync(ct)
            .ConfigureAwait(false);
    }
}
