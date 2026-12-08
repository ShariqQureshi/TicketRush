using System.Text.RegularExpressions;

namespace TicketRush.Core.Domain;

public static partial class ReservationValidator
{
    public const int MaxSeatsPerRequest = 6;

    [GeneratedRegex("^[A-Za-z0-9_-]{1,64}$", RegexOptions.CultureInvariant)]
    private static partial Regex FanIdPattern();

    /// <summary>Field -> errors. Empty means valid. Used by the API and again by the worker (defence in depth).</summary>
    public static Dictionary<string, string[]> Validate(int showId, ReserveSeatsRequest? request)
    {
        var errors = new Dictionary<string, string[]>();
        if (showId <= 0)
            errors["showId"] = ["Must be a positive id."];
        if (request is null)
        {
            errors["body"] = ["Request body is required."];
            return errors;
        }

        if (string.IsNullOrWhiteSpace(request.FanId) || !FanIdPattern().IsMatch(request.FanId))
            errors["fanId"] = ["1-64 characters: letters, digits, '_' or '-'."];
        if (request.Seats is < 1 or > MaxSeatsPerRequest)
            errors["seats"] = [$"Must be between 1 and {MaxSeatsPerRequest}."];
        return errors;
    }

    public static bool IsValid(ReservationMessage m) =>
        m.Version == ReservationMessage.CurrentVersion
        && m.RequestId != Guid.Empty
        && Validate(m.ShowId, new ReserveSeatsRequest(m.FanId, m.Seats)).Count == 0;
}
