using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Options;
using TicketRush.Core.Options;

namespace TicketRush.Api;

public enum KeyScope
{
    Client,
    Admin,
}

/// <summary>
/// X-Api-Key check. Keys are compared as SHA-256 hashes with a constant-time comparison,
/// so response timing reveals nothing about a key. Fails closed when no keys are configured.
/// </summary>
public sealed class ApiKeyFilter(KeyScope scope) : IEndpointFilter
{
    public const string Header = "X-Api-Key";

    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var options = context.HttpContext.RequestServices.GetRequiredService<IOptions<SecurityOptions>>().Value;
        var keys = scope == KeyScope.Admin ? options.AdminKeys : options.ClientKeys;
        if (keys.Count == 0)
            return Results.Problem("API keys are not configured on this server.", statusCode: StatusCodes.Status503ServiceUnavailable);

        var supplied = context.HttpContext.Request.Headers[Header].ToString();
        return IsValid(supplied, keys)
            ? await next(context)
            : Results.Problem("Missing or invalid API key.", statusCode: StatusCodes.Status401Unauthorized);
    }

    internal static bool IsValid(string supplied, IReadOnlyList<string> keys)
    {
        if (string.IsNullOrEmpty(supplied) || supplied.Length > 256)
            return false;
        var suppliedHash = SHA256.HashData(Encoding.UTF8.GetBytes(supplied));
        var match = false;
        foreach (var key in keys) // check every key: no early exit
            match |= CryptographicOperations.FixedTimeEquals(suppliedHash, SHA256.HashData(Encoding.UTF8.GetBytes(key)));
        return match;
    }

    /// <summary>Stable, non-reversible id for rate-limit partitions (never keep raw keys around).</summary>
    internal static string Fingerprint(string key) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(key)))[..16];
}
