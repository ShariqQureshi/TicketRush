using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Caching;
using TicketRush.Core.Domain;
using TicketRush.Core.Messaging;
using TicketRush.Core.Options;

namespace TicketRush.Core.Processing;

public sealed record ProcessingResult(
    IReadOnlyList<ReservationStatus> Completed,
    IReadOnlyList<RetryItem> Retry,
    IReadOnlyList<DeadLetterItem> DeadLetter);

/// <summary>
/// Turns a batch of RabbitMQ deliveries into reservations. Pure orchestration (no RabbitMQ
/// calls) so every failure path is unit tested:
///
/// * Undecodable / invalid message      -> dead-letter queue straight away (retrying can't fix it).
/// * Whole batch fails (e.g. deadlock)  -> retry each message on its own, so one bad message
///                                         can't block the 499 good ones next to it.
/// * Single message keeps failing       -> retry queue with back-off, then dead-letter after MaxRetries.
/// * Success                            -> status to Redis + new seat counts pushed to the cache.
///                                         Redis problems never fail the batch: SQL is the source of truth.
/// </summary>
public sealed class ReservationBatchProcessor
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly IReservationRepository _repository;
    private readonly IRequestStatusStore _statusStore;
    private readonly ShowCache _showCache;
    private readonly RabbitOptions _options;
    private readonly ILogger<ReservationBatchProcessor> _logger;

    public ReservationBatchProcessor(
        IReservationRepository repository,
        IRequestStatusStore statusStore,
        ShowCache showCache,
        IOptions<RabbitOptions> options,
        ILogger<ReservationBatchProcessor> logger)
    {
        _repository = repository;
        _statusStore = statusStore;
        _showCache = showCache;
        _options = options.Value;
        _logger = logger;
    }

    public async Task<ProcessingResult> ProcessAsync(IReadOnlyList<IncomingDelivery> deliveries, CancellationToken ct)
    {
        var completed = new List<ReservationStatus>();
        var retry = new List<RetryItem>();
        var deadLetter = new List<DeadLetterItem>();
        var changedShows = new List<Show>();
        var valid = new List<(IncomingDelivery Delivery, ReservationMessage Message)>();

        foreach (var d in deliveries)
        {
            var message = TryDecode(d.Body);
            if (message is null || !ReservationValidator.IsValid(message))
                deadLetter.Add(new DeadLetterItem(d, "Invalid message"));
            else
                valid.Add((d, message));
        }

        if (valid.Count > 0)
        {
            try
            {
                var outcome = await _repository.ProcessBatchAsync(valid.Select(v => v.Message).ToList(), ct).ConfigureAwait(false);
                completed.AddRange(outcome.Statuses);
                changedShows.AddRange(outcome.ChangedShows);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "Batch of {Count} failed; retrying messages one by one", valid.Count);
                foreach (var (delivery, message) in valid)
                {
                    try
                    {
                        var outcome = await _repository.ProcessBatchAsync([message], ct).ConfigureAwait(false);
                        completed.AddRange(outcome.Statuses);
                        changedShows.AddRange(outcome.ChangedShows);
                    }
                    catch (Exception itemEx) when (itemEx is not OperationCanceledException || !ct.IsCancellationRequested)
                    {
                        if (delivery.RetryCount >= _options.MaxRetries)
                        {
                            _logger.LogError(itemEx, "Request {RequestId} failed after {Max} retries -> DLQ", message.RequestId, _options.MaxRetries);
                            deadLetter.Add(new DeadLetterItem(delivery, $"Max retries exceeded: {itemEx.GetType().Name}"));
                            completed.Add(new ReservationStatus(message.RequestId, ReservationState.Failed, DateTime.UtcNow, "ProcessingFailed", message.ShowId, message.Seats));
                        }
                        else
                        {
                            retry.Add(new RetryItem(delivery, delivery.RetryCount + 1));
                        }
                    }
                }
            }
        }

        await PublishSideEffectsAsync(completed, changedShows, ct).ConfigureAwait(false);
        return new ProcessingResult(completed, retry, deadLetter);
    }

    private async Task PublishSideEffectsAsync(List<ReservationStatus> completed, List<Show> changedShows, CancellationToken ct)
    {
        if (completed.Count > 0)
        {
            try
            {
                await _statusStore.SaveFinalAsync(completed, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Clients fall back to SQL Server for status; never fail a committed batch over this.
                _logger.LogWarning(ex, "Could not write {Count} statuses to Redis", completed.Count);
            }
        }

        if (changedShows.Count > 0)
        {
            // Keep only the newest version per show; ShowCache itself never overwrites newer data.
            var latest = changedShows.GroupBy(s => s.Id).Select(g => g.MaxBy(s => s.Version)!).ToList();
            await _showCache.RefreshAsync(latest, ct).ConfigureAwait(false);
        }
    }

    private static ReservationMessage? TryDecode(byte[] body)
    {
        if (body.Length is 0 or > 16 * 1024)
            return null;
        try
        {
            return JsonSerializer.Deserialize<ReservationMessage>(body, Json);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
