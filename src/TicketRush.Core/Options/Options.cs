using System.ComponentModel.DataAnnotations;

namespace TicketRush.Core.Options;

public sealed class SqlOptions
{
    public const string Section = "Sql";

    /// <summary>Comes from configuration / environment (Sql__ConnectionString), never from code.</summary>
    [Required]
    public string ConnectionString { get; set; } = "";

    [Range(1, 600)]
    public int CommandTimeoutSeconds { get; set; } = 30;

    /// <summary>Create the database, tables and demo shows on startup (API only).</summary>
    public bool InitializeDatabase { get; set; }
}

public sealed class RedisOptions
{
    public const string Section = "Redis";

    /// <summary>StackExchange.Redis configuration string, e.g. "localhost:6379,password=...".</summary>
    [Required]
    public string Configuration { get; set; } = "localhost:6379";

    [Required, RegularExpression("^[a-z0-9-]{1,20}$")]
    public string KeyPrefix { get; set; } = "rush";
}

public sealed class CacheOptions
{
    public const string Section = "Cache";

    /// <summary>
    /// Max 10 minutes. Changes don't wait for the TTL: every write (worker booking seats, admin adding
    /// seats) pushes the new version into Redis immediately. Unchanged data simply stays cached.
    /// </summary>
    [Range(1, 600)]
    public int ShowTtlSeconds { get; set; } = 600;

    /// <summary>"Show not found" answers are cached briefly so random ids can't hammer SQL Server.</summary>
    [Range(1, 600)]
    public int NegativeTtlSeconds { get; set; } = 30;

    /// <summary>Random +/- spread so keys written together don't expire together.</summary>
    [Range(0.0, 0.5)]
    public double TtlJitter { get; set; } = 0.1;

    [Range(1, 1_000)]
    public int FailuresBeforeBreak { get; set; } = 5;

    [Range(1, 3_600)]
    public int BreakSeconds { get; set; } = 30;
}

public sealed class RabbitOptions
{
    public const string Section = "RabbitMq";

    /// <summary>amqp://user:pass@host:5672/vhost (amqps:// for TLS). From environment only.</summary>
    [Required]
    public string Uri { get; set; } = "amqp://localhost:5672/";

    [Required, RegularExpression("^[a-z0-9.-]{1,100}$")]
    public string ReservationsQueue { get; set; } = "rush.reservations";

    [Range(100, 3_600_000)]
    public int RetryDelayMs { get; set; } = 5_000;

    [Range(1, 20)]
    public int MaxRetries { get; set; } = 3;

    [Range(1, 300)]
    public int ConfirmTimeoutSeconds { get; set; } = 10;

    public string RetryQueue => ReservationsQueue + ".retry";

    public string DeadLetterQueue => ReservationsQueue + ".dlq";
}

public sealed class IngestionOptions
{
    public const string Section = "Ingestion";

    /// <summary>Requests waiting in memory for the RabbitMQ publisher. When full the API answers 503.</summary>
    [Range(100, 1_000_000)]
    public int BufferCapacity { get; set; } = 50_000;

    /// <summary>Messages published per confirm round-trip ("group commit").</summary>
    [Range(1, 10_000)]
    public int PublishBatchSize { get; set; } = 500;

    /// <summary>How long one HTTP request waits for its broker confirm.</summary>
    [Range(1, 120)]
    public int AcceptTimeoutSeconds { get; set; } = 10;

    /// <summary>Load shedding: refuse new work while the queue holds more than this many messages.</summary>
    [Range(1, 100_000_000)]
    public long MaxQueueDepth { get; set; } = 2_000_000;

    [Range(1, 60)]
    public int QueueDepthPollSeconds { get; set; } = 2;
}

public sealed class WorkerOptions
{
    public const string Section = "Worker";

    /// <summary>Max unacknowledged messages RabbitMQ pushes to this worker.</summary>
    [Range(1, 10_000)]
    public ushort Prefetch { get; set; } = 1_000;

    [Range(1, 10_000)]
    public int BatchSize { get; set; } = 500;

    /// <summary>Flush a partial batch after this long, so latency stays low when traffic is light.</summary>
    [Range(1, 60_000)]
    public int BatchWindowMs { get; set; } = 200;
}

public sealed class SecurityOptions
{
    public const string Section = "Security";

    /// <summary>Comma separated client API keys (Security__ApiKeys). No keys = protected routes refuse to work.</summary>
    public string ApiKeys { get; set; } = "";

    /// <summary>Separate keys for admin routes (Security__AdminApiKeys), so a leaked client key can't change shows.</summary>
    public string AdminApiKeys { get; set; } = "";

    [Range(1, 1_000_000)]
    public int RequestsPerSecondPerClient { get; set; } = 2_000;

    public IReadOnlyList<string> ClientKeys => Split(ApiKeys);

    public IReadOnlyList<string> AdminKeys => Split(AdminApiKeys);

    private static string[] Split(string value) =>
        value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
}
