namespace SilverBullet.Parallelization;

/// <summary>
/// Event arguments for batched job failure notifications.
/// Contains a collection of failed job errors delivered together to reduce overhead.
/// </summary>
/// <typeparam name="TInput">The type of the input items.</typeparam>
public sealed class JobFailedBatchEventArgs<TInput> : EventArgs
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="JobFailedBatchEventArgs{TInput}"/> class.
    /// </summary>
    /// <param name="errors">The collection of job errors.</param>
    public JobFailedBatchEventArgs(IReadOnlyList<JobError<TInput>> errors)
    {
        Errors = errors ?? throw new ArgumentNullException(nameof(errors));
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the collection of job errors in this batch.
    /// </summary>
    public IReadOnlyList<JobError<TInput>> Errors { get; }
    #endregion
}