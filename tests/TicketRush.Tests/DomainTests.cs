using TicketRush.Api;
using TicketRush.Core.Domain;
using TicketRush.Core.Messaging;

namespace TicketRush.Tests;

public class AllocatorTests
{
    private static readonly DateTime Now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static Dictionary<int, ShowInventory> Inventory(int seats, int maxPerFan = 4, int daysAhead = 30) =>
        new() { [1] = new ShowInventory(1, seats, maxPerFan, Now.AddDays(daysAhead)) };

    [Fact]
    public void First_come_first_served_until_sold_out()
    {
        var late = Make.Request("late", seats: 2, secondsAfterNoon: 9);
        var early = Make.Request("early", seats: 2, secondsAfterNoon: 1);
        var middle = Make.Request("middle", seats: 2, secondsAfterNoon: 5);

        var (decisions, taken) = TicketAllocator.Allocate([late, early, middle], Inventory(4), new Dictionary<(string, int), int>(), Now);

        Assert.Equal(ReservationState.Confirmed, decisions.Single(d => d.Request == early).State);
        Assert.Equal(ReservationState.Confirmed, decisions.Single(d => d.Request == middle).State);
        var rejected = decisions.Single(d => d.Request == late);
        Assert.Equal(ReservationState.Rejected, rejected.State);
        Assert.Equal(RejectReason.SoldOut, rejected.Reason);
        Assert.Equal(4, taken[1]);
    }

    [Fact]
    public void Big_request_that_does_not_fit_does_not_block_a_smaller_one()
    {
        var big = Make.Request("a", seats: 4, secondsAfterNoon: 1);
        var small = Make.Request("b", seats: 1, secondsAfterNoon: 2);
        var (decisions, _) = TicketAllocator.Allocate([big, small], Inventory(3), new Dictionary<(string, int), int>(), Now);
        Assert.Equal(RejectReason.NotEnoughSeats, decisions[0].Reason);
        Assert.Equal(ReservationState.Confirmed, decisions[1].State);
    }

    [Fact]
    public void Per_fan_limit_counts_earlier_bookings_and_ignores_letter_case()
    {
        var held = new Dictionary<(string, int), int> { [("ALI", 1)] = 3 };
        var r1 = Make.Request("ali", seats: 1, secondsAfterNoon: 1);
        var r2 = Make.Request("Ali", seats: 1, secondsAfterNoon: 2); // trying to dodge the limit with another spelling
        var (decisions, _) = TicketAllocator.Allocate([r1, r2], Inventory(100, maxPerFan: 4), held, Now);
        Assert.Equal(ReservationState.Confirmed, decisions[0].State);
        Assert.Equal(RejectReason.FanLimitExceeded, decisions[1].Reason);
    }

    [Fact]
    public void Unknown_and_started_shows_are_rejected()
    {
        var (d1, _) = TicketAllocator.Allocate([Make.Request(show: 99)], Inventory(10), new Dictionary<(string, int), int>(), Now);
        Assert.Equal(RejectReason.ShowNotFound, d1[0].Reason);
        var (d2, taken) = TicketAllocator.Allocate([Make.Request()], Inventory(10, daysAhead: -1), new Dictionary<(string, int), int>(), Now);
        Assert.Equal(RejectReason.ShowStarted, d2[0].Reason);
        Assert.Empty(taken);
    }

    [Fact]
    public void Never_oversells_under_random_load()
    {
        var random = new Random(42);
        var requests = Enumerable.Range(0, 5_000)
            .Select(i => Make.Request($"fan-{random.Next(800)}", seats: random.Next(1, 7), secondsAfterNoon: random.Next(0, 59)))
            .ToList();
        var (decisions, taken) = TicketAllocator.Allocate(requests, Inventory(1_000), new Dictionary<(string, int), int>(), Now);
        var confirmed = decisions.Where(d => d.State == ReservationState.Confirmed).ToList();
        Assert.Equal(1_000, confirmed.Sum(d => d.Request.Seats));
        Assert.Equal(1_000, taken[1]);
        Assert.True(confirmed.GroupBy(d => d.Request.FanId).All(g => g.Sum(d => d.Request.Seats) <= 4), "fan limit violated");
    }
}

public class ValidationTests
{
    [Theory]
    [InlineData("fan_01", 2, true)]
    [InlineData("", 2, false)]
    [InlineData("fan 01", 2, false)]
    [InlineData("fan'; DROP TABLE Shows;--", 2, false)]
    [InlineData("fan-1", 0, false)]
    [InlineData("fan-1", 7, false)]
    public void Validates_reservation_requests(string fan, int seats, bool valid) =>
        Assert.Equal(valid, ReservationValidator.Validate(1, new ReserveSeatsRequest(fan, seats)).Count == 0);

    [Fact]
    public void Worker_side_validation_rejects_bad_messages()
    {
        Assert.True(ReservationValidator.IsValid(Make.Request()));
        Assert.False(ReservationValidator.IsValid(Make.Request() with { RequestId = Guid.Empty }));
        Assert.False(ReservationValidator.IsValid(Make.Request() with { Version = 99 }));
        Assert.False(ReservationValidator.IsValid(Make.Request(seats: 500)));
    }
}

public class RetryHeaderTests
{
    [Fact]
    public void Reads_valid_counts_and_distrusts_tampered_values()
    {
        Assert.Equal(0, RetryHeader.Read(null, 3));
        Assert.Equal(2, RetryHeader.Read(new Dictionary<string, object> { ["x-retry-count"] = 2 }, 3));
        Assert.Equal(1, RetryHeader.Read(new Dictionary<string, object> { ["x-retry-count"] = 1L }, 3));
        Assert.Equal(2, RetryHeader.Read(new Dictionary<string, object> { ["x-retry-count"] = "2"u8.ToArray() }, 3));
        Assert.Equal(3, RetryHeader.Read(new Dictionary<string, object> { ["x-retry-count"] = -999 }, 3));
        Assert.Equal(3, RetryHeader.Read(new Dictionary<string, object> { ["x-retry-count"] = 1_000_000 }, 3));
        Assert.Equal(3, RetryHeader.Read(new Dictionary<string, object> { ["x-retry-count"] = "abc"u8.ToArray() }, 3));
    }
}

public class ApiKeyTests
{
    [Fact]
    public void Accepts_only_configured_keys()
    {
        string[] keys = ["key-one-0123456789", "key-two-0123456789"];
        Assert.True(ApiKeyFilter.IsValid("key-two-0123456789", keys));
        Assert.False(ApiKeyFilter.IsValid("key-two-012345678", keys));
        Assert.False(ApiKeyFilter.IsValid("", keys));
        Assert.False(ApiKeyFilter.IsValid(new string('x', 1000), keys));
    }
}
