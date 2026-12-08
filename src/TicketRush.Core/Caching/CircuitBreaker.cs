namespace TicketRush.Core.Caching;

/// <summary>
/// Minimal circuit breaker. When Redis is down every call would otherwise wait for a timeout
/// before falling back to SQL Server. After <c>threshold</c> consecutive failures the breaker
/// opens and callers go straight to the database for <c>breakDuration</c>; then exactly one
/// trial call is allowed (half-open). Success closes the breaker again.
/// </summary>
public sealed class CircuitBreaker
{
    private readonly object _gate = new();
    private readonly int _threshold;
    private readonly TimeSpan _breakDuration;
    private readonly TimeProvider _time;
    private int _failures;
    private DateTimeOffset _openUntil = DateTimeOffset.MinValue;
    private bool _trialInFlight;

    public CircuitBreaker(int threshold, TimeSpan breakDuration, TimeProvider time)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(threshold, 1);
        _threshold = threshold;
        _breakDuration = breakDuration;
        _time = time;
    }

    public bool IsOpen
    {
        get
        {
            lock (_gate)
                return _failures >= _threshold && _time.GetUtcNow() < _openUntil;
        }
    }

    public bool AllowRequest()
    {
        lock (_gate)
        {
            if (_failures < _threshold)
                return true;
            if (_time.GetUtcNow() < _openUntil || _trialInFlight)
                return false;
            _trialInFlight = true;
            return true;
        }
    }

    public void RecordSuccess()
    {
        lock (_gate)
        {
            _failures = 0;
            _trialInFlight = false;
        }
    }

    public void RecordFailure()
    {
        lock (_gate)
        {
            _failures++;
            _trialInFlight = false;
            if (_failures >= _threshold)
                _openUntil = _time.GetUtcNow() + _breakDuration;
        }
    }
}
