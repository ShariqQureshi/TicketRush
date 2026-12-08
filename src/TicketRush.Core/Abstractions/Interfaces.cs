using TicketRush.Core.Domain;

namespace TicketRush.Core.Abstractions;

/// <summary>Thrown by cache implementations when the cache server itself can't be reached.</summary>
public sealed class CacheUnavailableException : Exception
{
    public CacheUnavailableException(string message, Exception inner)
        : base(message, inner)
    {
    }
}

/// <summary>Thrown when the broker did not confirm a publish (nack, timeout, unroutable).</summary>
public sealed class PublishFailedException : Exception
{
    public PublishFailedException(string message, bool maybeStored = false)
        : base(message) => MaybeStored = maybeStored;

    /// <summary>True when we can't tell whether the broker kept the message (timeout, connection lost).</summary>
    public bool MaybeStored { get; }
}

public interface ICacheStore
{
    /// <returns><c>null</c> when the key does not exist.</returns>
    Task<string?> GetAsync(string key, CancellationToken ct);

    /// <summary>
    /// Atomically stores <paramref name="value"/> only if the cached entry is missing or has a LOWER
    /// version, so a slow writer can never replace newer data with older data.
    /// </summary>
    /// <returns><c>true</c> if the value was written.</returns>
    Task<bool> SetIfNewerAsync(string key, long version, string value, TimeSpan ttl, CancellationToken ct);
}

public interface IShowRepository
{
    Task<Show?> GetAsync(int id, CancellationToken ct);

    /// <summary>Releases extra seats (e.g. a new block opens). Returns the updated show, or null if not found.</summary>
    Task<Show?> AddSeatsAsync(int id, int seats, CancellationToken ct);
}

/// <param name="ChangedShows">Shows whose seat count changed, read back inside the same transaction.</param>
public sealed record BatchOutcome(IReadOnlyList<ReservationStatus> Statuses, IReadOnlyList<Show> ChangedShows);

public interface IReservationRepository
{
    /// <summary>
    /// Allocates seats for a batch in ONE transaction. Requests already stored (redelivered
    /// messages) are not applied twice; their stored status is returned instead.
    /// Throws on infrastructure errors (the caller retries).
    /// </summary>
    Task<BatchOutcome> ProcessBatchAsync(IReadOnlyList<ReservationMessage> requests, CancellationToken ct);

    Task<ReservationStatus?> GetStatusAsync(Guid requestId, CancellationToken ct);
}

public interface IRequestStatusStore
{
    /// <summary>Sets Queued only where no status exists yet (a fast worker may already have finished).</summary>
    Task MarkQueuedAsync(IReadOnlyCollection<ReservationMessage> requests, CancellationToken ct);

    Task SaveFinalAsync(IReadOnlyCollection<ReservationStatus> statuses, CancellationToken ct);

    Task<ReservationStatus?> GetAsync(Guid requestId, CancellationToken ct);

    /// <summary>Atomically binds an Idempotency-Key to a request. Returns the earlier RequestId if the key was used before.</summary>
    Task<Guid?> TryClaimIdempotencyKeyAsync(string key, Guid requestId, TimeSpan ttl, CancellationToken ct);

    /// <summary>Frees a key we claimed when the request could not be queued, so the client can retry.</summary>
    Task ReleaseIdempotencyKeyAsync(string key, Guid requestId, CancellationToken ct);
}

/// <summary>Publishes messages and returns only after the broker confirmed all of them.</summary>
public interface IBatchPublisher
{
    void PublishBatch(IReadOnlyList<ReservationMessage> messages);
}

public enum IngestResult
{
    /// <summary>The broker durably stored the message.</summary>
    Accepted,

    /// <summary>Rejected before publishing (buffer full or load shedding). Nothing was stored.</summary>
    Overloaded,

    /// <summary>The broker refused the message. Nothing was stored.</summary>
    Failed,

    /// <summary>Timed out or lost the connection: the message MAY have been stored.</summary>
    Unknown,
}

public interface IReservationIngestion
{
    Task<IngestResult> EnqueueAsync(ReservationMessage message, CancellationToken ct);
}

public interface ILoadShedder
{
    bool ShouldShed { get; }
}
