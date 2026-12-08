using System.Text.Json;
using TicketRush.Core.Caching;
using TicketRush.Core.Domain;

namespace TicketRush.Tests;

public class CircuitBreakerTests
{
    [Fact]
    public void Opens_after_failures_then_half_opens_after_break()
    {
        var time = new ManualTime();
        var breaker = new CircuitBreaker(2, TimeSpan.FromSeconds(30), time);
        breaker.RecordFailure();
        Assert.True(breaker.AllowRequest());
        breaker.RecordFailure();
        Assert.True(breaker.IsOpen);
        Assert.False(breaker.AllowRequest());

        time.Now = time.Now.AddSeconds(31);
        Assert.True(breaker.AllowRequest());  // one probe
        Assert.False(breaker.AllowRequest()); // only one
        breaker.RecordSuccess();
        Assert.True(breaker.AllowRequest());
    }
}

public class ShowCacheTests
{
    [Fact]
    public async Task Miss_reads_sql_then_serves_from_redis_with_ttl_at_most_10_minutes()
    {
        var cache = new FakeCache();
        var shows = new FakeShows();
        shows.Rows[1] = Make.Show();
        var sut = Make.ShowCache(cache, shows);

        var (first, source1) = await sut.GetAsync(1, default);
        var (second, source2) = await sut.GetAsync(1, default);

        Assert.Equal(DataSource.Database, source1);
        Assert.Equal(DataSource.Cache, source2);
        Assert.Equal(first, second);
        Assert.Equal(1, shows.Reads);
        var ttl = cache.Data[ShowCache.Key(1)].Ttl;
        Assert.True(ttl <= TimeSpan.FromMinutes(10) && ttl >= TimeSpan.FromMinutes(9), $"ttl {ttl}");
    }

    [Fact]
    public async Task Redis_down_falls_back_to_sql_and_breaker_stops_calling_redis()
    {
        var cache = new FakeCache { Down = true };
        var shows = new FakeShows();
        shows.Rows[1] = Make.Show();
        var sut = Make.ShowCache(cache, shows, failures: 2);

        for (var i = 0; i < 10; i++)
        {
            var (show, source) = await sut.GetAsync(1, default);
            Assert.NotNull(show);
            Assert.Equal(DataSource.Database, source);
        }

        Assert.True(cache.Gets <= 2, $"Redis was called {cache.Gets} times after the breaker opened");
    }

    [Fact]
    public async Task Thousand_concurrent_misses_cause_one_sql_query()
    {
        var shows = new FakeShows { Delay = TimeSpan.FromMilliseconds(200) };
        shows.Rows[1] = Make.Show();
        var sut = Make.ShowCache(new FakeCache(), shows);

        var results = await Task.WhenAll(Enumerable.Range(0, 1_000).Select(_ => sut.GetAsync(1, default)));

        Assert.True(results.All(r => r.Show is not null));
        Assert.Equal(1, shows.Reads);
    }

    [Fact]
    public async Task Unknown_show_is_negative_cached()
    {
        var shows = new FakeShows();
        var cache = new FakeCache();
        var sut = Make.ShowCache(cache, shows);
        await sut.GetAsync(404, default);
        var (show, source) = await sut.GetAsync(404, default);
        Assert.Null(show);
        Assert.Equal(DataSource.Cache, source);
        Assert.Equal(1, shows.Reads);
        Assert.True(cache.Data[ShowCache.Key(404)].Ttl <= TimeSpan.FromSeconds(30), "negative entries must expire quickly");
    }

    [Fact]
    public async Task Updates_are_pushed_to_redis_immediately_and_old_versions_never_win()
    {
        var cache = new FakeCache();
        var shows = new FakeShows();
        shows.Rows[1] = Make.Show(seats: 100, version: 5);
        var sut = Make.ShowCache(cache, shows);
        await sut.GetAsync(1, default); // cached v5

        // Admin releases 50 seats -> SQL updated -> Redis refreshed at once (no waiting for TTL).
        var updated = await sut.AddSeatsAsync(1, 50, default);
        var (fromCache, source) = await sut.GetAsync(1, default);
        Assert.Equal(DataSource.Cache, source);
        Assert.Equal(150, fromCache!.AvailableSeats);

        // A slow writer arrives late with the OLD row: it must not overwrite the new one.
        await sut.RefreshAsync([Make.Show(seats: 100, version: 5)], default);
        var (afterStale, _) = await sut.GetAsync(1, default);
        Assert.Equal(updated!.Version, afterStale!.Version);
        Assert.Equal(150, afterStale.AvailableSeats);
    }

    [Fact]
    public async Task Corrupt_cache_entry_is_ignored()
    {
        var cache = new FakeCache();
        cache.Data[ShowCache.Key(1)] = (0, "{not json", TimeSpan.FromMinutes(1));
        var shows = new FakeShows();
        shows.Rows[1] = Make.Show();
        var (show, source) = await Make.ShowCache(cache, shows).GetAsync(1, default);
        Assert.NotNull(show);
        Assert.Equal(DataSource.Database, source);
        Assert.NotNull(JsonSerializer.Deserialize<ShowCache.CacheEntry>(cache.Data[ShowCache.Key(1)].Value, Make.Json));
    }
}
