namespace TicketRush.Core.Messaging;

/// <summary>A message received from RabbitMQ, copied out of the client's reusable buffer.</summary>
public sealed record IncomingDelivery(ulong DeliveryTag, byte[] Body, int RetryCount, string? MessageId);
