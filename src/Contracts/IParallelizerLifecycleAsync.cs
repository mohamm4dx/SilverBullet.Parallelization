namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the asynchronous execution control and lifecycle management operations
/// using condition-based execution strategies.
/// </summary>
public interface IParallelizerLifecycleAsync
{
    #region Methods
    /// <summary>
    /// Asynchronously starts the execution lifecycle.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before starting.</param>
    /// <returns>A task that represents the asynchronous start operation.</returns>
    Task StartAsync(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Asynchronously pauses the ongoing execution.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before pausing.</param>
    /// <returns>A task that represents the asynchronous pause operation.</returns>
    Task PauseAsync(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Asynchronously resumes a paused execution.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before resuming.</param>
    /// <returns>A task that represents the asynchronous resume operation.</returns>
    Task ResumeAsync(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Asynchronously stops the execution gracefully.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before stopping.</param>
    /// <returns>A task that represents the asynchronous stop operation.</returns>
    Task StopAsync(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Asynchronously aborts the execution forcefully.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before aborting.</param>
    /// <returns>A task that represents the asynchronous abort operation.</returns>
    Task AbortAsync(ExecutionConditionBase? condition = null);
    #endregion
}