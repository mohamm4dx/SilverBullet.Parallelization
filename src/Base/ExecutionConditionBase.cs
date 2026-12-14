namespace SilverBullet.Parallelization;

/// <summary>
/// Represents an abstract base class for defining conditions that must be met 
/// before a lifecycle operation (Start, Pause, Resume, Stop, Abort) is executed.
/// </summary>
public abstract class ExecutionConditionBase
{
    #region Properties
    /// <summary>
    /// Gets a human-readable description of the condition, useful for UI reporting.
    /// </summary>
    public abstract string Description { get; }
    #endregion

    #region Methods
    /// <summary>
    /// Evaluates the condition based on the provided lightweight execution context.
    /// </summary>
    /// <param name="context">The lightweight context containing runtime execution state.</param>
    /// <returns><c>true</c> if the condition is met and execution can proceed; otherwise, <c>false</c>.</returns>
    public abstract bool Verify(IExecutionContext context);

    /// <summary>
    /// Asynchronously waits until the condition is met, periodically evaluating the provided context.
    /// </summary>
    /// <param name="context">The lightweight context containing runtime execution state.</param>
    /// <returns>A task that represents the asynchronous wait operation.</returns>
    public abstract Task WaitUntilVerifiedAsync(IExecutionContext context);
    #endregion
}