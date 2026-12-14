namespace SilverBullet.Parallelization;

/// <summary>
/// Represents a single stage within the pipeline, responsible for processing data.
/// Each stage runs as a self-contained worker that reads from an input channel
/// and writes to an output channel.
/// </summary>
public interface IPipelineStage
{
    #region Methods
    /// <summary>
    /// Runs the asynchronous logic for this pipeline stage.
    /// This method typically contains a loop that processes items until the input channel is completed
    /// and cancellation is not requested.
    /// </summary>
    /// <param name="cancellationToken">The token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the entire lifecycle of the stage's execution.</returns>
    Task RunAsync(CancellationToken cancellationToken);
    #endregion
}