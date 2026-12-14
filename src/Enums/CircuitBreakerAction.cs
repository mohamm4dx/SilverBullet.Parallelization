namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the action to be taken by the parallelizer when the Circuit Breaker is in the Open state.
/// </summary>
public enum CircuitBreakerAction
{
    #region Values
    /// <summary>
    /// Immediately throws an exception. This causes the current job to fail fast.
    /// Recommended when you want to discard jobs during an outage.
    /// </summary>
    ThrowException,

    /// <summary>
    /// Asynchronously delays (pauses) the job execution until the circuit breaker resets.
    /// Recommended for critical jobs that must not be lost during temporary outages.
    /// </summary>
    PauseExecution
    #endregion
}