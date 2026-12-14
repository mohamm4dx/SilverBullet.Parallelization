namespace SilverBullet.Parallelization;

using System.Diagnostics;

/// <summary>
/// A lightweight Circuit Breaker implementation that temporarily halts execution
/// when a specified threshold of consecutive failures is reached.
/// </summary>
public sealed class CircuitBreaker
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreaker"/> class using the specified policy.
    /// </summary>
    /// <param name="policy">The policy defining the circuit breaker settings.</param>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="policy"/> is null.</exception>
    public CircuitBreaker(CircuitBreakerPolicy policy)
    {
        if (policy is null)
            throw new ArgumentNullException(nameof(policy));

        _failureThreshold = policy.FailureThreshold;
        _resetTimeout = policy.ResetTimeout;
        ActionOnOpen = policy.ActionOnOpen;
    }
    #endregion

    #region Fields
    private readonly int _failureThreshold;
    private readonly TimeSpan _resetTimeout;
    private int _failureCount;
    private long _tripTimestamp;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the behavior of the parallelizer when the circuit is open.
    /// </summary>
    public CircuitBreakerAction ActionOnOpen { get; }

    /// <summary>
    /// Gets a value indicating whether the circuit is currently open (blocking requests).
    /// </summary>
    public bool IsOpen
    {
        get
        {
            if (Volatile.Read(ref _failureCount) < _failureThreshold)
                return false;

            long tripTime = Interlocked.Read(ref _tripTimestamp);
            if (tripTime == 0)
                return false;

            long now = Stopwatch.GetTimestamp();
            long elapsedTicks = now - tripTime;
            double elapsedMs = (elapsedTicks * 1000.0) / Stopwatch.Frequency;

            return elapsedMs < _resetTimeout.TotalMilliseconds;
        }
    }
    #endregion

    #region Methods
    /// <summary>
    /// Records a successful operation and resets the consecutive failure count.
    /// </summary>
    public void RecordSuccess()
    {
        Interlocked.Exchange(ref _failureCount, 0);
        Interlocked.Exchange(ref _tripTimestamp, 0);
    }

    /// <summary>
    /// Records a failed operation. If the failure count reaches the threshold,
    /// the circuit is tripped (opened) for the duration of the reset timeout.
    /// </summary>
    public void RecordFailure()
    {
        int currentFailures = Interlocked.Increment(ref _failureCount);

        if (currentFailures >= _failureThreshold)
        {
            Interlocked.CompareExchange(ref _tripTimestamp, Stopwatch.GetTimestamp(), 0);
        }
    }

    /// <summary>
    /// Checks the current state of the circuit.
    /// Throws if the circuit is open and <see cref="ActionOnOpen"/> is <see cref="CircuitBreakerAction.ThrowException"/>.
    /// </summary>
    /// <exception cref="CircuitBreakerOpenException">Thrown when the circuit is open.</exception>
    public void EnsureOpenCircuits()
    {
        if (IsOpen && ActionOnOpen == CircuitBreakerAction.ThrowException)
        {
            long tripTime = Interlocked.Read(ref _tripTimestamp);
            long now = Stopwatch.GetTimestamp();
            long elapsedTicks = now - tripTime;
            double elapsedMs = (elapsedTicks * 1000.0) / Stopwatch.Frequency;
            double remainingMs = _resetTimeout.TotalMilliseconds - elapsedMs;

            var resetTime = DateTime.UtcNow.AddMilliseconds(Math.Max(0, remainingMs));
            throw new CircuitBreakerOpenException(_failureCount, resetTime);
        }
    }

    /// <summary>
    /// Calculates the remaining time before the circuit breaker attempts to reset (half-open).
    /// </summary>
    /// <returns>The remaining time, or <see cref="TimeSpan.Zero"/> if the circuit is not open.</returns>
    public TimeSpan GetRemainingResetTime()
    {
        if (Volatile.Read(ref _failureCount) < _failureThreshold)
            return TimeSpan.Zero;

        long tripTime = Interlocked.Read(ref _tripTimestamp);
        if (tripTime == 0)
            return TimeSpan.Zero;

        long now = Stopwatch.GetTimestamp();
        long elapsedTicks = now - tripTime;
        double elapsedMs = (elapsedTicks * 1000.0) / Stopwatch.Frequency;
        double remainingMs = _resetTimeout.TotalMilliseconds - elapsedMs;

        return remainingMs > 0 ? TimeSpan.FromMilliseconds(remainingMs) : TimeSpan.Zero;
    }
    #endregion
}