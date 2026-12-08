using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using TicketRush.Core.Options;

namespace TicketRush.Core.Messaging;

/// <summary>One long-lived connection per process (connections are expensive, channels are cheap).</summary>
public sealed class RabbitConnectionProvider : IDisposable
{
    private readonly ConnectionFactory _factory;
    private readonly object _gate = new();
    private IConnection? _connection;

    public RabbitConnectionProvider(IOptions<RabbitOptions> options, string clientName)
    {
        _factory = new ConnectionFactory
        {
            Uri = new Uri(options.Value.Uri),
            ClientProvidedName = clientName,
            DispatchConsumersAsync = true,
            RequestedHeartbeat = TimeSpan.FromSeconds(30),
            // We rebuild channels ourselves (see callers), which keeps the failure handling explicit.
            AutomaticRecoveryEnabled = false,
        };
    }

    public bool IsConnected => _connection is { IsOpen: true };

    public IConnection Get()
    {
        lock (_gate)
        {
            if (_connection is { IsOpen: true })
                return _connection;
            _connection?.Dispose();
            _connection = _factory.CreateConnection();
            return _connection;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _connection?.Dispose();
            _connection = null;
        }
    }
}
