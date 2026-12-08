using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Domain;
using TicketRush.Core.Options;

namespace TicketRush.Core.Messaging;

/// <summary>
/// "Group commit" between HTTP requests and RabbitMQ:
///
///   request 1 \                                  publish 500 msgs
///   request 2  >-- bounded in-memory channel --> wait for ONE broker confirm --> complete all 500 requests
///   request N /       (full? -> 503 at once)
///
/// Every 202 Accepted means the broker has durably stored the message, yet we pay one
/// confirm round-trip per batch instead of per request. That is what lets one API
/// instance absorb tens of thousands of requests per second during a ticket drop.
/// </summary>
public sealed class IngestionBuffer : BackgroundService, IReservationIngestion
{
    private readonly Channel<Pending> _queue;
    private readonly IBatchPublisher _publisher;
    private readonly ILoadShedder _shedder;
    private readonly IngestionOptions _options;
    private readonly ILogger<IngestionBuffer> _logger;

    public IngestionBuffer(IBatchPublisher publisher, ILoadShedder shedder, IOptions<IngestionOptions> options, ILogger<IngestionBuffer> logger)
    {
        _publisher = publisher;
        _shedder = shedder;
        _options = options.Value;
        _logger = logger;
        _queue = Channel.CreateBounded<Pending>(new BoundedChannelOptions(_options.BufferCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait, // we only use TryWrite, so "full" = immediate rejection
            SingleReader = true,
        });
    }

    public async Task<IngestResult> EnqueueAsync(ReservationMessage message, CancellationToken ct)
    {
        if (_shedder.ShouldShed)
            return IngestResult.Overloaded;

        var pending = new Pending(message, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        if (!_queue.Writer.TryWrite(pending))
            return IngestResult.Overloaded;

        try
        {
            await pending.Done.Task.WaitAsync(TimeSpan.FromSeconds(_options.AcceptTimeoutSeconds), ct).ConfigureAwait(false);
            return IngestResult.Accepted;
        }
        catch (TimeoutException)
        {
            return IngestResult.Unknown;
        }
        catch (PublishFailedException ex)
        {
            return ex.MaybeStored ? IngestResult.Unknown : IngestResult.Failed;
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<Pending>(_options.PublishBatchSize);
        try
        {
            while (await _queue.Reader.WaitToReadAsync(stoppingToken).ConfigureAwait(false))
            {
                batch.Clear();
                while (batch.Count < _options.PublishBatchSize && _queue.Reader.TryRead(out var item))
                    batch.Add(item);

                try
                {
                    _publisher.PublishBatch(batch.Select(p => p.Message).ToList());
                    foreach (var p in batch)
                        p.Done.TrySetResult();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Publishing {Count} reservations failed", batch.Count);
                    var failure = ex as PublishFailedException ?? new PublishFailedException("Message broker unavailable", maybeStored: true);
                    foreach (var p in batch)
                        p.Done.TrySetException(failure);
                    await Task.Delay(TimeSpan.FromMilliseconds(250), stoppingToken).ConfigureAwait(false); // don't spin while the broker is down
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            _queue.Writer.TryComplete();
            foreach (var p in batch)
                p.Done.TrySetException(new PublishFailedException("Shutting down"));
            while (_queue.Reader.TryRead(out var left))
                left.Done.TrySetException(new PublishFailedException("Shutting down"));
        }
    }

    private sealed record Pending(ReservationMessage Message, TaskCompletionSource Done);
}
