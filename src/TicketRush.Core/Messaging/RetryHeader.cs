using System.Globalization;
using System.Text;

namespace TicketRush.Core.Messaging;

public static class RetryHeader
{
    public const string RetryCount = "x-retry-count";
    public const string DeadLetterReason = "x-dlq-reason";

    /// <summary>
    /// Reads the retry counter. Headers are untrusted input: anything that is not a sane
    /// number (negative, huge, garbage) is treated as "retries exhausted", so a tampered
    /// message ends up in the DLQ instead of looping forever.
    /// </summary>
    public static int Read(IDictionary<string, object>? headers, int maxRetries)
    {
        if (headers is null || !headers.TryGetValue(RetryCount, out var raw) || raw is null)
            return 0;

        long? value = raw switch
        {
            int i => i,
            long l => l,
            short s => s,
            byte b => b,
            byte[] bytes when bytes.Length <= 10 && long.TryParse(Encoding.ASCII.GetString(bytes), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) => parsed,
            string str when long.TryParse(str, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) => parsed,
            _ => null,
        };

        return value is { } v && v >= 0 && v <= maxRetries ? (int)v : maxRetries;
    }
}
