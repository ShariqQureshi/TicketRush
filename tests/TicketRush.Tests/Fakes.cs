using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Caching;
using TicketRush.Core.Domain;
using TicketRush.Core.Options;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace TicketRush.Tests;

public sealed class ManualTime : TimeProvider
{
    public DateTimeOffset Now { get; set; } = new(2026, 12, 1, 12, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => Now;
}

/// <summary>In-memory Redis stand-in that mimics the versioned compare-and-set.</summary>
public sealed class FakeCache : ICacheStore
{
    public ConcurrentDictionary<string, (long Version, string Value, TimeSpan Ttl)> Data { get; } = new();

    public bool Down { get; set; }

    public int Gets;

    public Task<string?> GetAsync(string key, CancellationToken ct)
    {
        Interlocked.Increment(ref Gets);
        if (Down)
            throw new CacheUnavailableException("down", new TimeoutException());
        return Task.FromResult(Data.TryGetValue(key, out var v) ? v.Value : null);
    }

    public Task<bool> SetIfNewerAsync(string key, long version, string value, TimeSpan ttl, CancellationToken ct)
    {
        if (Down)
            throw new CacheUnavailableException("down", new TimeoutException());
        lock (Data)
        {
            if (Data.TryGetValue(key, out var current) && current.Version >= version)
                return Task.FromResult(false);
            Data[key] = (version, value, ttl);
            return Task.FromResult(true);
        }
    }
}

public sealed class FakeShows : IShowRepository
{
    public Dictionary<int, Show> Rows { get; } = [];

    public int Reads;

    public TimeSpan Delay { get; set; }

    public async Task<Show?> GetAsync(int id, CancellationToken ct)
    {
        Interlocked.Increment(ref Reads);
        if (Delay > TimeSpan.Zero)
            await Task.Delay(Delay, ct);
        lock (Rows)
            return Rows.GetValueOrDefault(id);
    }

    public Task<Show?> AddSeatsAsync(int id, int seats, CancellationToken ct)
    {
        lock (Rows)
        {
            if (!Rows.TryGetValue(id, out var s))
                return Task.FromResult<Show?>(null);
            var updated = s with { Capacity = s.Capacity + seats, AvailableSeats = s.AvailableSeats + seats, Version = s.Version + 1 };
            Rows[id] = updated;
            return Task.FromResult<Show?>(updated);
        }
    }
}

public sealed class FakeStatuses : IRequestStatusStore
{
    public ConcurrentDictionary<Guid, ReservationStatus> Saved { get; } = new();

    public ConcurrentDictionary<string, Guid> Keys { get; } = new();

    public bool Down { get; set; }

    public Task MarkQueuedAsync(IReadOnlyCollection<ReservationMessage> requests, CancellationToken ct)
    {
        Throw();
        foreach (var r in requests)
            Saved.TryAdd(r.RequestId, new ReservationStatus(r.RequestId, ReservationState.Queued, DateTime.UtcNow));
        return Task.CompletedTask;
    }

    public Task SaveFinalAsync(IReadOnlyCollection<ReservationStatus> statuses, CancellationToken ct)
    {
        Throw();
        foreach (var s in statuses)
            Saved[s.RequestId] = s;
        return Task.CompletedTask;
    }

    public Task<ReservationStatus?> GetAsync(Guid requestId, CancellationToken ct)
    {
        Throw();
        return Task.FromResult(Saved.TryGetValue(requestId, out var s) ? s : null);
    }

    public Task<Guid?> TryClaimIdempotencyKeyAsync(string key, Guid requestId, TimeSpan ttl, CancellationToken ct)
    {
        Throw();
        return Task.FromResult(Keys.TryAdd(key, requestId) ? (Guid?)null : Keys[key]);
    }

    public Task ReleaseIdempotencyKeyAsync(string key, Guid requestId, CancellationToken ct)
    {
        Throw();
        if (Keys.TryGetValue(key, out var id) && id == requestId)
            Keys.TryRemove(key, out _);
        return Task.CompletedTask;
    }

    private void Throw()
    {
        if (Down)
            throw new InvalidOperationException("redis down");
    }
}

/// <summary>Runs the real <see cref="TicketAllocator"/> against in-memory "tables".</summary>
public sealed class FakeReservations : IReservationRepository
{
    private readonly ManualTime _time;

    public FakeReservations(ManualTime time) => _time = time;

    public Dictionary<int, Show> Shows { get; } = [];

    public Dictionary<Guid, ReservationStatus> Stored { get; } = [];

    public Dictionary<Guid, (string Fan, int Show, int Seats)> Confirmed { get; } = [];

    /// <summary>Throw for any call containing more than one message (simulates a failed batch).</summary>
    public bool FailBatches { get; set; }

    /// <summary>Request ids that always fail (simulates a poison row / persistent error).</summary>
    public HashSet<Guid> AlwaysFail { get; } = [];

    public int Calls;

    public Task<BatchOutcome> ProcessBatchAsync(IReadOnlyList<ReservationMessage> requests, CancellationToken ct)
    {
        Calls++;
        if (FailBatches && requests.Count > 1)
            throw new InvalidOperationException("deadlock victim");
        if (requests.Any(r => AlwaysFail.Contains(r.RequestId)))
            throw new InvalidOperationException("persistent failure");

        var dup = requests.Where(r => Stored.ContainsKey(r.RequestId)).Select(r => Stored[r.RequestId]).ToList();
        var fresh = requests.Where(r => !Stored.ContainsKey(r.RequestId)).ToList();
        var inventory = Shows.Values.ToDictionary(s => s.Id, s => new ShowInventory(s.Id, s.AvailableSeats, s.MaxSeatsPerFan, s.StartsAtUtc));
        var held = Confirmed.Values.GroupBy(c => (c.Fan, c.Show)).ToDictionary(g => g.Key, g => g.Sum(c => c.Seats));
        var (decisions, taken) = TicketAllocator.Allocate(fresh, inventory, held, _time.GetUtcNow().UtcDateTime);

        var changed = new List<Show>();
        foreach (var (showId, seats) in taken)
        {
            var s = Shows[showId];
            Shows[showId] = s with { AvailableSeats = s.AvailableSeats - seats, Version = s.Version + 1 };
            changed.Add(Shows[showId]);
        }

        var statuses = new List<ReservationStatus>(dup);
        foreach (var d in decisions)
        {
            var status = new ReservationStatus(d.Request.RequestId, d.State, DateTime.UtcNow, d.Reason, d.Request.ShowId, d.Request.Seats);
            Stored[d.Request.RequestId] = status;
            if (d.State == ReservationState.Confirmed)
                Confirmed[d.Request.RequestId] = (d.Request.FanId, d.Request.ShowId, d.Request.Seats);
            statuses.Add(status);
        }

        return Task.FromResult(new BatchOutcome(statuses, changed));
    }

    public Task<ReservationStatus?> GetStatusAsync(Guid requestId, CancellationToken ct) =>
        Task.FromResult(Stored.TryGetValue(requestId, out var s) ? s : null);
}

public static class Make
{
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static Show Show(int id = 1, int seats = 100, int maxPerFan = 4, int daysAhead = 30, long version = 1) =>
        new(id, "The Midnight Owls", "Harbor Arena", "Karachi", new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc).AddDays(daysAhead), seats, seats, maxPerFan, DateTime.UtcNow, version);

    public static ReservationMessage Request(string fan = "fan-1", int show = 1, int seats = 2, int secondsAfterNoon = 0, Guid? id = null) =>
        new(1, id ?? Guid.NewGuid(), fan, show, seats, new DateTime(2026, 12, 1, 12, 0, secondsAfterNoon, DateTimeKind.Utc));

    public static ShowCache ShowCache(FakeCache cache, FakeShows shows, ManualTime? time = null, int failures = 2) =>
        new(cache, shows, new CircuitBreaker(failures, TimeSpan.FromSeconds(30), time ?? new ManualTime()),
            MsOptions.Create(new CacheOptions { ShowTtlSeconds = 600, NegativeTtlSeconds = 30, TtlJitter = 0.1 }),
            NullLogger<ShowCache>.Instance);

    public static RabbitOptions Rabbit(int maxRetries = 3) => new() { MaxRetries = maxRetries };
}
