using System.Text.Json;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Domain;
using TicketRush.Core.Options;

namespace TicketRush.Core.Messaging;

/// <summary>
/// Publishes with publisher confirms + mandatory flag + persistent messages.
/// A channel is NOT thread-safe: each instance must be used by a single thread
/// (the ingestion loop in the API, the consumer loop in the worker).
/// </summary>
public abstract class ConfirmingPublisherBase : IDisposable
{
    private readonly RabbitConnectionProvider _connections;
    private IModel? _channel;
    private volatile bool _returned;

    protected ConfirmingPublisherBase(RabbitConnectionProvider connections, IOptions<RabbitOptions> options)
    {
        _connections = connections;
        Options = options.Value;
    }

    protected RabbitOptions Options { get; }

    protected IModel Channel
    {
        get
        {
            if (_channel is { IsOpen: true })
                return _channel;
            _channel?.Dispose();
            var channel = _connections.Get().CreateModel();
            channel.ConfirmSelect();
            channel.BasicReturn += (_, _) => _returned = true;
            RabbitTopology.Declare(channel, Options);
            _channel = channel;
            return channel;
        }
    }

    protected void BeginBatch() => _returned = false;

    protected void WaitForConfirms(IModel channel)
    {
        var acked = channel.WaitForConfirms(TimeSpan.FromSeconds(Options.ConfirmTimeoutSeconds), out var timedOut);
        if (timedOut)
            throw new PublishFailedException("Broker did not confirm in time", maybeStored: true);
        if (!acked)
            throw new PublishFailedException("Broker rejected (nacked) the batch");
        if (_returned)
            throw new PublishFailedException("Message was unroutable");
    }

    public void Dispose()
    {
        _channel?.Dispose();
        GC.SuppressFinalize(this);
    }
}

/// <summary>API side: publishes reservation requests.</summary>
public sealed class RabbitBatchPublisher : ConfirmingPublisherBase, IBatchPublisher
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public RabbitBatchPublisher(RabbitConnectionProvider connections, IOptions<RabbitOptions> options)
        : base(connections, options)
    {
    }

    public void PublishBatch(IReadOnlyList<ReservationMessage> messages)
    {
        var channel = Channel;
        BeginBatch();
        foreach (var message in messages)
        {
            var props = channel.CreateBasicProperties();
            props.Persistent = true;
            props.ContentType = "application/json";
            props.Type = "reservation.requested.v1";
            props.MessageId = message.RequestId.ToString("N");
            props.Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
            channel.BasicPublish(
                exchange: "",
                routingKey: Options.ReservationsQueue,
                mandatory: true,
                basicProperties: props,
                body: JsonSerializer.SerializeToUtf8Bytes(message, Json));
        }

        WaitForConfirms(channel);
    }
}

public sealed record RetryItem(IncomingDelivery Delivery, int NextRetryCount);

public sealed record DeadLetterItem(IncomingDelivery Delivery, string Reason);

/// <summary>Worker side: moves failed deliveries to the retry queue or the DLQ (confirmed before we ack).</summary>
public sealed class DeliveryRepublisher : ConfirmingPublisherBase
{
    public DeliveryRepublisher(RabbitConnectionProvider connections, IOptions<RabbitOptions> options)
        : base(connections, options)
    {
    }

    public void Republish(IReadOnlyCollection<RetryItem> retries, IReadOnlyCollection<DeadLetterItem> deadLetters)
    {
        if (retries.Count == 0 && deadLetters.Count == 0)
            return;
        var channel = Channel;
        BeginBatch();
        foreach (var r in retries)
            Publish(channel, Options.RetryQueue, r.Delivery, new Dictionary<string, object> { [RetryHeader.RetryCount] = r.NextRetryCount });
        foreach (var d in deadLetters)
        {
            var reason = d.Reason.Length > 200 ? d.Reason[..200] : d.Reason;
            Publish(channel, Options.DeadLetterQueue, d.Delivery, new Dictionary<string, object>
            {
                [RetryHeader.RetryCount] = d.Delivery.RetryCount,
                [RetryHeader.DeadLetterReason] = reason,
            });
        }

        WaitForConfirms(channel);
    }

    private static void Publish(IModel channel, string queue, IncomingDelivery delivery, Dictionary<string, object> headers)
    {
        var props = channel.CreateBasicProperties();
        props.Persistent = true;
        props.ContentType = "application/json";
        props.MessageId = delivery.MessageId;
        props.Headers = headers;
        channel.BasicPublish(exchange: "", routingKey: queue, mandatory: true, basicProperties: props, body: delivery.Body);
    }
}
