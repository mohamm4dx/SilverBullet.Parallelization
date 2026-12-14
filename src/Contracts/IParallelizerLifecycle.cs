namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the core lifecycle controls for any parallelizer component
/// using condition-based execution strategies.
/// </summary>
public interface IParallelizerLifecycle
{
    #region Methods
    /// <summary>
    /// Starts the execution lifecycle.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before starting.</param>
    void Start(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Pauses the ongoing execution.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before pausing.</param>
    void Pause(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Resumes a paused execution.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before resuming.</param>
    void Resume(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Stops the execution gracefully.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before stopping.</param>
    void Stop(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Forcefully aborts the execution.
    /// </summary>
    /// <param name="condition">An optional condition that must be verified before aborting.</param>
    void Abort(ExecutionConditionBase? condition = null);

    /// <summary>
    /// Skips the pending wait operation for a scheduled condition, cancelling the delay.
    /// </summary>
    void SkipWait();
    #endregion
}