using System.Text.RegularExpressions;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Caching;
using TicketRush.Core.Domain;

namespace TicketRush.Api;

public static partial class Endpoints
{
    private static readonly TimeSpan IdempotencyTtl = TimeSpan.FromHours(24);

    [GeneratedRegex("^[A-Za-z0-9_-]{8,64}$")]
    private static partial Regex IdempotencyKeyPattern();

    public sealed record ReservationAccepted(Guid RequestId, string Status, string StatusUrl);

    public sealed record AddSeatsRequest(int Seats);

    public static void MapTicketRushEndpoints(this IEndpointRouteBuilder app)
    {
        var api = app.MapGroup("/api").RequireRateLimiting(RateLimits.PerClient);

        // Public read path: Redis first, SQL Server fallback.
        api.MapGet("/shows/{showId:int}", GetShowAsync);

        var client = api.MapGroup("").AddEndpointFilter(new ApiKeyFilter(KeyScope.Client));
        client.MapPost("/shows/{showId:int}/reservations", ReserveAsync);
        client.MapGet("/reservations/{requestId:guid}", GetReservationAsync);

        var admin = api.MapGroup("/admin").AddEndpointFilter(new ApiKeyFilter(KeyScope.Admin));
        admin.MapPost("/shows/{showId:int}/seats", AddSeatsAsync);
    }

    internal static async Task<IResult> GetShowAsync(int showId, ShowCache shows, HttpContext http, CancellationToken ct)
    {
        if (showId <= 0)
            return Results.NotFound();
        var (show, source) = await shows.GetAsync(showId, ct);
        http.Response.Headers["X-Data-Source"] = source.ToString(); // learning aid: see where the data came from
        return show is null ? Results.NotFound() : Results.Ok(show);
    }

    internal static async Task<IResult> ReserveAsync(
        int showId,
        ReserveSeatsRequest? body,
        HttpContext http,
        ShowCache shows,
        IReservationIngestion ingestion,
        IRequestStatusStore statuses,
        TimeProvider time,
        ILoggerFactory loggers,
        CancellationToken ct)
    {
        var logger = loggers.CreateLogger("Reservations");

        var errors = ReservationValidator.Validate(showId, body);
        var idempotencyKey = http.Request.Headers["Idempotency-Key"].ToString();
        if (idempotencyKey.Length > 0 && !IdempotencyKeyPattern().IsMatch(idempotencyKey))
            errors["Idempotency-Key"] = ["8-64 characters: letters, digits, '_' or '-'."];
        if (errors.Count > 0)
            return Results.ValidationProblem(errors);

        // Cheap pre-checks from the cache. The worker re-checks everything inside a SQL transaction;
        // these only stop hopeless requests from ever reaching the queue (e.g. after a sell-out).
        var (show, _) = await shows.GetAsync(showId, ct);
        var now = time.GetUtcNow().UtcDateTime;
        if (show is null)
            return Results.Problem("Show not found.", statusCode: StatusCodes.Status404NotFound);
        if (show.StartsAtUtc <= now)
            return Results.Problem("This show has already started.", statusCode: StatusCodes.Status409Conflict, title: RejectReason.ShowStarted);
        if (show.AvailableSeats == 0)
            return Results.Problem("Sold out.", statusCode: StatusCodes.Status409Conflict, title: RejectReason.SoldOut);
        if (body!.Seats > show.MaxSeatsPerFan)
            return Results.ValidationProblem(new Dictionary<string, string[]> { ["seats"] = [$"At most {show.MaxSeatsPerFan} seats per fan for this show."] });

        var requestId = Guid.NewGuid();
        if (idempotencyKey.Length > 0)
        {
            Guid? existing;
            try
            {
                existing = await statuses.TryClaimIdempotencyKeyAsync(idempotencyKey, requestId, IdempotencyTtl, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Without Redis we can't guarantee "same key = same booking", so refuse rather than risk duplicates.
                logger.LogWarning(ex, "Idempotency store unavailable");
                return Unavailable(http, "Idempotency store unavailable, please retry.");
            }

            if (existing is { } previous)
            {
                http.Response.Headers["Idempotent-Replayed"] = "true";
                return Accepted(previous);
            }
        }

        var message = new ReservationMessage(
            ReservationMessage.CurrentVersion,
            requestId,
            body.FanId!.ToLowerInvariant(), // one canonical form, so "Ali" and "ali" are the same fan
            showId,
            body.Seats,
            now);

        var result = await ingestion.EnqueueAsync(message, ct);
        switch (result)
        {
            case IngestResult.Accepted:
                try
                {
                    await statuses.MarkQueuedAsync([message], ct);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger.LogWarning(ex, "Could not store Queued status for {RequestId}", requestId);
                }

                return Accepted(requestId);

            case IngestResult.Unknown:
                // The message may be in the queue: keep the idempotency key so a retry with the same key
                // returns this RequestId instead of booking twice.
                return Results.Json(
                    new { requestId, status = "Unknown", detail = "The request may have been queued. Retry with the same Idempotency-Key or check the status URL.", statusUrl = StatusUrl(requestId) },
                    statusCode: StatusCodes.Status503ServiceUnavailable);

            default:
                if (idempotencyKey.Length > 0)
                    await TryReleaseAsync(statuses, idempotencyKey, requestId, logger);
                return Unavailable(http, "Too many requests right now, please retry shortly.");
        }
    }

    internal static async Task<IResult> GetReservationAsync(
        Guid requestId,
        IRequestStatusStore statuses,
        IReservationRepository reservations,
        HttpContext http,
        ILoggerFactory loggers,
        CancellationToken ct)
    {
        http.Response.Headers.CacheControl = "no-store";
        ReservationStatus? status = null;
        try
        {
            status = await statuses.GetAsync(requestId, ct);
            if (status is not null)
                http.Response.Headers["X-Data-Source"] = nameof(DataSource.Cache);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            loggers.CreateLogger("Reservations").LogWarning(ex, "Redis unavailable, reading status from SQL Server");
        }

        if (status is null)
        {
            status = await reservations.GetStatusAsync(requestId, ct);
            http.Response.Headers["X-Data-Source"] = nameof(DataSource.Database);
        }

        return status is null
            ? Results.Problem("Unknown request id (or not processed yet).", statusCode: StatusCodes.Status404NotFound)
            : Results.Ok(status);
    }

    internal static async Task<IResult> AddSeatsAsync(int showId, AddSeatsRequest? body, ShowCache shows, CancellationToken ct)
    {
        if (body is null || body.Seats is < 1 or > 100_000)
            return Results.ValidationProblem(new Dictionary<string, string[]> { ["seats"] = ["Must be between 1 and 100000."] });
        var updated = await shows.AddSeatsAsync(showId, body.Seats, ct); // updates SQL, then pushes the new row to Redis
        return updated is null ? Results.NotFound() : Results.Ok(updated);
    }

    private static string StatusUrl(Guid id) => $"/api/reservations/{id}";

    private static IResult Accepted(Guid requestId) =>
        Results.Accepted(StatusUrl(requestId), new ReservationAccepted(requestId, nameof(ReservationState.Queued), StatusUrl(requestId)));

    private static IResult Unavailable(HttpContext http, string detail)
    {
        http.Response.Headers.RetryAfter = "5";
        return Results.Problem(detail, statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    private static async Task TryReleaseAsync(IRequestStatusStore statuses, string key, Guid requestId, ILogger logger)
    {
        try
        {
            await statuses.ReleaseIdempotencyKeyAsync(key, requestId, CancellationToken.None);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Could not release idempotency key");
        }
    }
}
