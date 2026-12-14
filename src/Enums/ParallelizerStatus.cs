namespace SilverBullet.Parallelization;

/// <summary>
/// Represents the current operational state of the parallel execution engine.
/// </summary>
public enum ParallelizerStatus
{
    #region Values
    /// <summary>
    /// The engine is currently inactive and ready to accept new workloads.
    /// </summary>
    Idle,

    /// <summary>
    /// The parallelizer is in the process of starting up, initializing components, or allocating resources.
    /// </summary>
    Starting,

    /// <summary>
    /// The execution engine has been scheduled to start at a future time and is currently waiting for the delay period to elapse.
    /// </summary>
    Scheduled,

    /// <summary>
    /// The engine is actively processing jobs.
    /// </summary>
    Running,

    /// <summary>
    /// A pause has been requested. The parallelizer is waiting for current in-flight jobs to yield or complete before fully suspending.
    /// </summary>
    Pausing,

    /// <summary>
    /// Execution is temporarily suspended. In-flight jobs may complete, but no new jobs will be started until resumed.
    /// </summary>
    Paused,

    /// <summary>
    /// The parallelizer is in the process of waking up from a paused state and preparing to resume execution.
    /// </summary>
    Resuming,

    /// <summary>
    /// A stop or abort has been requested. The parallelizer is waiting for cancellation tokens to trigger and active jobs to wrap up.
    /// </summary>
    Stopping,

    /// <summary>
    /// [Terminal State] All processing has successfully finished.
    /// </summary>
    Completed,

    /// <summary>
    /// [Terminal State] The execution was aborted by the user or a cancellation token before completion.
    /// </summary>
    Canceled,

    /// <summary>
    /// [Terminal State] The engine stopped unexpectedly due to an unhandled exception or fatal error during processing.
    /// </summary>
    Faulted
    #endregion
}