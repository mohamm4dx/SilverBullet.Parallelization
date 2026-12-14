namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the policy for the circuit breaker pattern to prevent the system 
/// from repeatedly attempting to execute jobs that are likely to fail.
/// </summary>
public sealed class CircuitBreakerPolicy
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerPolicy"/> class.
    /// </summary>
    /// <param name="failureThreshold">The consecutive failure threshold.</param>
    /// <param name="resetTimeout">The duration to wait before attempting recovery.</param>
    /// <param name="actionOnOpen">The behavior of the parallelizer when the circuit is open.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when threshold is less than or equal to zero, or timeout is not positive.</exception>
    public CircuitBreakerPolicy(int failureThreshold, TimeSpan resetTimeout, CircuitBreakerAction actionOnOpen = CircuitBreakerAction.ThrowException)
    {
        if (failureThreshold <= 0)
            throw new ArgumentOutOfRangeException(nameof(failureThreshold), "Failure threshold must be greater than zero.");

        if (resetTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(resetTimeout), "Reset timeout must be a strictly positive TimeSpan.");

        FailureThreshold = failureThreshold;
        ResetTimeout = resetTimeout;
        ActionOnOpen = actionOnOpen;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the number of consecutive failures allowed before the circuit opens and pauses processing.
    /// </summary>
    public int FailureThreshold { get; }

    /// <summary>
    /// Gets the amount of time the circuit stays open before transitioning to Half-Open to try again.
    /// </summary>
    public TimeSpan ResetTimeout { get; }

    /// <summary>
    /// Gets the behavior of the parallelizer when the circuit is open.
    /// Default is ThrowException.
    /// </summary>
    public CircuitBreakerAction ActionOnOpen { get; }
    #endregion
}