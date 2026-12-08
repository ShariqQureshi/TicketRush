namespace TicketRush.Core.Domain;

/// <summary>A concert / show with a fixed number of seats. <see cref="Version"/> is SQL Server rowversion: it grows on every change.</summary>
public sealed record Show(
    int Id,
    string Artist,
    string Venue,
    string City,
    DateTime StartsAtUtc,
    int Capacity,
    int AvailableSeats,
    int MaxSeatsPerFan,
    DateTime UpdatedAtUtc,
    long Version);

public enum DataSource
{
    Cache,
    Database,
}

/// <summary>Body of POST /api/shows/{showId}/reservations.</summary>
public sealed record ReserveSeatsRequest(string? FanId, int Seats);

/// <summary>Contract that travels through RabbitMQ. Versioned so it can evolve safely.</summary>
public sealed record ReservationMessage(
    int Version,
    Guid RequestId,
    string FanId,
    int ShowId,
    int Seats,
    DateTime ReceivedAtUtc)
{
    public const int CurrentVersion = 1;
}

public enum ReservationState
{
    Queued,
    Confirmed,
    Rejected,
    Failed,
}

public static class RejectReason
{
    public const string ShowNotFound = "ShowNotFound";
    public const string ShowStarted = "ShowStarted";
    public const string SoldOut = "SoldOut";
    public const string NotEnoughSeats = "NotEnoughSeats";
    public const string FanLimitExceeded = "FanLimitExceeded";
}

public sealed record ReservationStatus(
    Guid RequestId,
    ReservationState State,
    DateTime UpdatedAtUtc,
    string? Reason = null,
    int? ShowId = null,
    int? Seats = null);
