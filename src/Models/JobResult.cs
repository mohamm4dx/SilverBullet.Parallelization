namespace SilverBullet.Parallelization;

/// <summary>
/// Encapsulates the successful result of a job operation, including the execution duration.
/// </summary>
/// <typeparam name="TInput">The type of the input item.</typeparam>
/// <typeparam name="TOutput">The type of the output result.</typeparam>
public sealed class JobResult<TInput, TOutput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="JobResult{TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="input">The item that was processed.</param>
    /// <param name="result">The result produced by the operation.</param>
    /// <param name="executionTime">The duration of the job execution.</param>
    public JobResult(TInput input, TOutput result, TimeSpan executionTime)
    {
        Input = input;
        Output = result;
        ExecutionTime = executionTime;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the item that was processed.
    /// </summary>
    public TInput Input { get; }

    /// <summary>
    /// Gets the result produced by the operation.
    /// </summary>
    public TOutput Output { get; }

    /// <summary>
    /// Gets the total amount of time it took to execute the job.
    /// </summary>
    public TimeSpan ExecutionTime { get; }
    #endregion
}