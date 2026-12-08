using System.Threading.Channels;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using TicketRush.Core.Messaging;
using TicketRush.Core.Options;
using TicketRush.Core.Processing;

namespace TicketRush.Worker;

/// <summary>
/// Consumes reservation requests in batches.
///
///  RabbitMQ --(prefetch N)--> in-memory channel --> batch (size or time window) --> SQL transaction
///                                                                              --> retry/DLQ republish (confirmed)
///                                                                              --> ONE multiple-ack for the batch
///
/// Messages are acknowledged only after their outcome is safely stored. If the worker dies
/// at any point, RabbitMQ redelivers; the UNIQUE(RequestId) constraint makes that harmless.
/// Run several worker containers to scale out: RabbitMQ spreads messages between them.
/// </summary>
public sealed class ReservationConsumer : BackgroundService
{
    private readonly RabbitConnectionProvider _connections;
    private readonly ReservationBatchProcessor _processor;
    private readonly DeliveryRepublisher _republisher;
    private readonly RabbitOptions _rabbit;
    private readonly WorkerOptions _worker;
    private readonly ILogger<ReservationConsumer> _logger;

    public ReservationConsumer(
        RabbitConnectionProvider connections,
        ReservationBatchProcessor processor,
        DeliveryRepublisher republisher,
        IOptions<RabbitOptions> rabbit,
        IOptions<WorkerOptions> worker,
        ILogger<ReservationConsumer> logger)
    {
        _connections = connections;
        _processor = processor;
        _republisher = republisher;
        _rabbit = rabbit.Value;
        _worker = worker.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // Unacked messages go back to the queue when the channel closes; nothing is lost.
                _logger.LogError(ex, "Consumer stopped; reconnecting in 5 seconds");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task ConsumeAsync(CancellationToken stoppingToken)
    {
        using var channel = _connections.Get().CreateModel();
        RabbitTopology.Declare(channel, _rabbit);
        channel.BasicQos(prefetchSize: 0, prefetchCount: _worker.Prefetch, global: false);

        // Bounded by prefetch in practice: RabbitMQ never sends more unacked messages than that.
        var inbox = Channel.CreateUnbounded<IncomingDelivery>(new UnboundedChannelOptions { SingleReader = true });
        channel.ModelShutdown += (_, args) =>
        {
            _logger.LogWarning("Channel closed: {Reason}", args.ReplyText);
            inbox.Writer.TryComplete();
        };

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.Received += (_, ea) =>
        {
            // ea.Body is a pooled buffer that is reused after this handler returns: copy it.
            inbox.Writer.TryWrite(new IncomingDelivery(
                ea.DeliveryTag,
                ea.Body.ToArray(),
                RetryHeader.Read(ea.BasicProperties?.Headers, _rabbit.MaxRetries),
                ea.BasicProperties?.MessageId));
            return Task.CompletedTask;
        };
        channel.BasicConsume(queue: _rabbit.ReservationsQueue, autoAck: false, consumer: consumer);
        _logger.LogInformation("Consuming {Queue} (prefetch {Prefetch}, batch {Batch})", _rabbit.ReservationsQueue, _worker.Prefetch, _worker.BatchSize);

        var batch = new List<IncomingDelivery>(_worker.BatchSize);
        while (await inbox.Reader.WaitToReadAsync(stoppingToken))
        {
            batch.Clear();
            await FillBatchAsync(inbox.Reader, batch, stoppingToken);
            if (batch.Count == 0)
                continue;

            var result = await _processor.ProcessAsync(batch, stoppingToken);

            // Must be confirmed by the broker BEFORE we ack the originals, or a crash could lose them.
            _republisher.Republish(result.Retry, result.DeadLetter);

            // Deliveries arrive in tag order and are processed in order, so one multiple-ack
            // acknowledges exactly this batch.
            channel.BasicAck(deliveryTag: batch[^1].DeliveryTag, multiple: true);

            _logger.LogInformation(
                "Batch {Count}: {Completed} completed, {Retry} retry, {Dead} dead-lettered",
                batch.Count, result.Completed.Count, result.Retry.Count, result.DeadLetter.Count);
        }
    }

    /// <summary>Collect up to BatchSize messages, but don't wait longer than BatchWindowMs for a full batch.</summary>
    private async Task FillBatchAsync(ChannelReader<IncomingDelivery> reader, List<IncomingDelivery> batch, CancellationToken stoppingToken)
    {
        using var window = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        window.CancelAfter(_worker.BatchWindowMs);
        while (batch.Count < _worker.BatchSize)
        {
            if (reader.TryRead(out var delivery))
            {
                batch.Add(delivery);
                continue;
            }

            try
            {
                if (!await reader.WaitToReadAsync(window.Token))
                    return;
            }
            catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
            {
                return; // window elapsed: process what we have
            }
        }
    }
}
