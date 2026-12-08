using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Options;

namespace TicketRush.Core.Messaging;

/// <summary>
/// Load shedding. If workers fall far behind, accepting more requests only makes fans wait
/// longer for an answer. Above MaxQueueDepth the API answers 503 + Retry-After immediately.
/// </summary>
public sealed class QueueDepthMonitor : BackgroundService, ILoadShedder
{
    private readonly RabbitConnectionProvider _connections;
    private readonly RabbitOptions _rabbit;
    private readonly IngestionOptions _ingestion;
    private readonly ILogger<QueueDepthMonitor> _logger;
    private volatile bool _shed;

    public QueueDepthMonitor(
        RabbitConnectionProvider connections,
        IOptions<RabbitOptions> rabbit,
        IOptions<IngestionOptions> ingestion,
        ILogger<QueueDepthMonitor> logger)
    {
        _connections = connections;
        _rabbit = rabbit.Value;
        _ingestion = ingestion.Value;
        _logger = logger;
    }

    public bool ShouldShed => _shed;

    public long LastDepth { get; private set; }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        IModel? channel = null;
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (channel is not { IsOpen: true })
                    {
                        channel?.Dispose();
                        channel = _connections.Get().CreateModel();
                        RabbitTopology.Declare(channel, _rabbit);
                    }

                    LastDepth = channel.MessageCount(_rabbit.ReservationsQueue);
                    var shed = LastDepth > _ingestion.MaxQueueDepth;
                    if (shed != _shed)
                        _logger.LogWarning("Load shedding {State}: queue depth {Depth}", shed ? "ON" : "OFF", LastDepth);
                    _shed = shed;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogWarning(ex, "Could not read queue depth");
                }

                await Task.Delay(TimeSpan.FromSeconds(_ingestion.QueueDepthPollSeconds), stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            channel?.Dispose();
        }
    }
}
