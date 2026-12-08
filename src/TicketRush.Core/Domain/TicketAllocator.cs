namespace TicketRush.Core.Domain;

public sealed record ShowInventory(int ShowId, int AvailableSeats, int MaxSeatsPerFan, DateTime StartsAtUtc);

public sealed record AllocationDecision(ReservationMessage Request, ReservationState State, string? Reason);

/// <summary>
/// Pure, deterministic seat allocation for one batch, so the business rules can be unit tested
/// without a database. The repository runs it inside a transaction that holds an update lock on
/// the affected shows, which makes the result safe across many workers.
///
/// Rules:
/// 1. First come, first served: requests are handled in the order the API received them.
/// 2. A request gets all of its seats or none.
/// 3. A request that doesn't fit is rejected, but a later, smaller request may still fit.
/// 4. A fan can never hold more than the show's MaxSeatsPerFan (anti-scalping), counting
///    seats confirmed earlier and seats confirmed earlier in the same batch.
/// </summary>
public static class TicketAllocator
{
    /// <summary>
    /// SQL Server compares FanId case-insensitively; C# dictionaries don't. Normalising keys stops
    /// a fan from dodging the per-fan limit with "Ali", "ALI", "ali"...
    /// </summary>
    public static string NormalizeFan(string fanId) => fanId.Trim().ToUpperInvariant();

    public static (List<AllocationDecision> Decisions, Dictionary<int, int> SeatsTaken) Allocate(
        IEnumerable<ReservationMessage> requests,
        IReadOnlyDictionary<int, ShowInventory> shows,
        IReadOnlyDictionary<(string FanId, int ShowId), int> seatsAlreadyHeld,
        DateTime nowUtc)
    {
        var remaining = shows.ToDictionary(s => s.Key, s => s.Value.AvailableSeats);
        var held = new Dictionary<(string, int), int>();
        foreach (var ((fan, showId), seats) in seatsAlreadyHeld)
        {
            var k = (NormalizeFan(fan), showId);
            held[k] = held.GetValueOrDefault(k) + seats;
        }

        var taken = new Dictionary<int, int>();
        var decisions = new List<AllocationDecision>();

        foreach (var r in requests.OrderBy(r => r.ReceivedAtUtc).ThenBy(r => r.RequestId))
        {
            if (!shows.TryGetValue(r.ShowId, out var show))
            {
                decisions.Add(new(r, ReservationState.Rejected, RejectReason.ShowNotFound));
                continue;
            }

            if (show.StartsAtUtc <= nowUtc)
            {
                decisions.Add(new(r, ReservationState.Rejected, RejectReason.ShowStarted));
                continue;
            }

            var left = remaining[r.ShowId];
            if (left == 0)
            {
                decisions.Add(new(r, ReservationState.Rejected, RejectReason.SoldOut));
                continue;
            }

            if (r.Seats > left)
            {
                decisions.Add(new(r, ReservationState.Rejected, RejectReason.NotEnoughSeats));
                continue;
            }

            var fanKey = (NormalizeFan(r.FanId), r.ShowId);
            var alreadyHeld = held.GetValueOrDefault(fanKey);
            if (alreadyHeld + r.Seats > show.MaxSeatsPerFan)
            {
                decisions.Add(new(r, ReservationState.Rejected, RejectReason.FanLimitExceeded));
                continue;
            }

            remaining[r.ShowId] = left - r.Seats;
            held[fanKey] = alreadyHeld + r.Seats;
            taken[r.ShowId] = taken.GetValueOrDefault(r.ShowId) + r.Seats;
            decisions.Add(new(r, ReservationState.Confirmed, null));
        }

        return (decisions, taken);
    }
}
