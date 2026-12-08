using RabbitMQ.Client;
using TicketRush.Core.Options;

namespace TicketRush.Core.Messaging;

/// <summary>
///   API --publish--> [rush.reservations] --worker fails--> [rush.reservations.retry] (TTL)
///                          ^                                         |
///                          +----------- expires, dead-lettered ------+
///   max retries / invalid message  -->  [rush.reservations.dlq]
/// Declarations are idempotent; API and worker both call this on startup.
/// </summary>
public static class RabbitTopology
{
    public static void Declare(IModel channel, RabbitOptions options)
    {
        channel.QueueDeclare(
            queue: options.ReservationsQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object>
            {
                ["x-dead-letter-exchange"] = "",
                ["x-dead-letter-routing-key"] = options.DeadLetterQueue,
            });

        channel.QueueDeclare(
            queue: options.RetryQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object>
            {
                ["x-message-ttl"] = options.RetryDelayMs,
                ["x-dead-letter-exchange"] = "",
                ["x-dead-letter-routing-key"] = options.ReservationsQueue,
            });

        channel.QueueDeclare(options.DeadLetterQueue, durable: true, exclusive: false, autoDelete: false, arguments: null);
    }
}
