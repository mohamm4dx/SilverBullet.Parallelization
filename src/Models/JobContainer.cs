namespace SilverBullet.Parallelization;

/// <summary>
/// Represents a single unit of work (job) to be executed by the parallel engine.
/// </summary>
/// <typeparam name="TInput">The type of the input data.</typeparam>
/// <typeparam name="TOutput">The type of the output data.</typeparam>
public sealed class JobContainer<TInput, TOutput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="JobContainer{TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="title">The descriptive title of the job.</param>
    /// <param name="input">The input data required for the workload.</param>
    /// <param name="workload">The asynchronous delegate containing the core logic to be executed.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="title"/> or <paramref name="workload"/> is null.</exception>
    public JobContainer(
        string title,
        TInput input,
        Func<TInput, JobContext, ValueTask<TOutput>> workload)
    {
        Title = title ?? throw new ArgumentNullException(nameof(title));
        Input = input;
        Workload = workload ?? throw new ArgumentNullException(nameof(workload));
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the descriptive title of the job.
    /// </summary>
    public string Title { get; }

    /// <summary>
    /// Gets the input data required for the workload.
    /// </summary>
    public TInput Input { get; }

    /// <summary>
    /// Gets the asynchronous function containing the actual business logic to be executed.
    /// </summary>
    public Func<TInput, JobContext, ValueTask<TOutput>> Workload { get; }
    #endregion

    #region Methods
    /// <summary>
    /// Creates a new instance of the <see cref="JobContainer{TInput, TOutput}"/> class.
    /// Generates a default title based on the input if a custom title is not provided.
    /// </summary>
    /// <param name="input">The input data required for the workload. This is also used to generate the default title.</param>
    /// <param name="workload">The asynchronous delegate containing the core logic to be executed.</param>
    /// <param name="customTitle">An optional custom title for the job. If left null or empty, a default title is generated (e.g., "Job-{input}").</param>
    /// <returns>A new, configured instance of <see cref="JobContainer{TInput, TOutput}"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="workload"/> is null.</exception>
    public static JobContainer<TInput, TOutput> Create(
        TInput input,
        Func<TInput, JobContext, ValueTask<TOutput>> workload,
        string? customTitle = null)
    {
        if (workload == null)
            throw new ArgumentNullException(nameof(workload));

        // Use the custom title if provided; otherwise, auto-generate one based on the input.
        string title = string.IsNullOrWhiteSpace(customTitle)
            ? $"Job-{input}"
            : customTitle;

        return new JobContainer<TInput, TOutput>(title, input, workload);
    }
    #endregion
}