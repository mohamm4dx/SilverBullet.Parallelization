namespace SilverBullet.Parallelization;

/// <summary>
/// Event arguments for batched job success notifications.
/// Contains a collection of successful job results delivered together to reduce overhead.
/// </summary>
/// <typeparam name="TInput">The type of the input items.</typeparam>
/// <typeparam name="TOutput">The type of the output results.</typeparam>
public sealed class JobSucceededBatchEventArgs<TInput, TOutput> : EventArgs
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="JobSucceededBatchEventArgs{TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="results">The collection of successful job results.</param>
    public JobSucceededBatchEventArgs(IReadOnlyList<JobResult<TInput, TOutput>> results)
    {
        Results = results ?? throw new ArgumentNullException(nameof(results));
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the collection of successful job results in this batch.
    /// </summary>
    public IReadOnlyList<JobResult<TInput, TOutput>> Results { get; }
    #endregion
}