namespace SilverBullet.Parallelization;

/// <summary>
/// Provides context and shared operations for pipeline stages, such as pause/resume handling,
/// progress tracking, and failure reporting.
/// </summary>
/// <typeparam name="TInput">The type of the original input data to the pipeline.</typeparam>
public interface IPipelineContext<TInput>
{
    #region Properties
    /// <summary>
    /// Gets the shared configuration options for the entire pipeline, including <see cref="ParallelizerOptions.RetryPolicy"/> and the degree of parallelism.
    /// </summary>
    ParallelizerOptions Options { get; }

    /// <summary>
    /// Gets the execution metrics for tracking pipeline progress and performance.
    /// </summary>
    ExecutionMetrics Metrics { get; }
    #endregion

    #region Methods
    /// <summary>
    /// Waits asynchronously if the pipeline execution is currently paused.
    /// </summary>
    /// <param name="cancellationToken">A token to observe for cancellation requests.</param>
    /// <returns>A task representing the pause check.</returns>
    Task WaitIfPausedAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Raises an event indicating that an item has successfully passed through a specific intermediate stage.
    /// Useful for granular tracking, telemetry, or debugging within the pipeline.
    /// </summary>
    /// <param name="stageName">The name or identifier of the pipeline stage.</param>
    /// <param name="item">The original input item that successfully passed the stage.</param>
    void OnItemPassedStage(string stageName, TInput item);

    /// <summary>
    /// Raises an event indicating that an item has been successfully processed through all stages of the pipeline.
    /// </summary>
    /// <param name="item">The original input item that was processed.</param>
    /// <param name="result">The final result produced by the pipeline.</param>
    /// <param name="executionTime">The time taken to process the job (<see cref="TimeSpan.Zero"/> if time measurement is disabled).</param>
    void OnJobSucceeded(TInput item, object? result, TimeSpan executionTime);

    /// <summary>
    /// Raises an event indicating that processing an item has failed.
    /// </summary>
    /// <param name="item">The original input item that caused the failure.</param>
    /// <param name="exception">The exception that occurred.</param>
    void OnJobFailed(TInput item, Exception exception);

    /// <summary>
    /// Executes an asynchronous operation with a return value, applying the configured retry rules if present.
    /// </summary>
    /// <typeparam name="TResult">The type of the result produced by the asynchronous operation.</typeparam>
    /// <param name="operation">The operation to execute.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A task containing the result of the operation.</returns>
    Task<TResult> ExecuteWithRetryAsync<TResult>(
        Func<CancellationToken, Task<TResult>> operation,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes an asynchronous operation without a return value, applying the configured retry rules if present.
    /// </summary>
    /// <param name="operation">The operation to execute.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    Task ExecuteWithRetryAsync(
        Func<CancellationToken, Task> operation,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets the metrics collector for a specific pipeline stage, if stage metrics are enabled.
    /// </summary>
    /// <param name="stageName">The name of the stage.</param>
    /// <returns>The metrics collector for the stage, or null if stage metrics are not enabled.</returns>
    StageMetricsCollector? GetStageMetricsCollector(string stageName);
    #endregion
}