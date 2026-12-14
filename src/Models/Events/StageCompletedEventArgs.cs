namespace SilverBullet.Parallelization;

/// <summary>
/// Provides data for the <see cref="PipelineParallelizer{TInput,TOutput}.ItemPassedStage"/> event.
/// </summary>
/// <typeparam name="TInput">The type of the original input item flowing through the pipeline.</typeparam>
public sealed class StageCompletedEventArgs<TInput> : EventArgs
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="StageCompletedEventArgs{TInput}"/> class.
    /// </summary>
    /// <param name="stageName">The name of the pipeline stage.</param>
    /// <param name="item">The input item that passed the stage.</param>
    public StageCompletedEventArgs(string stageName, TInput item)
    {
        StageName = stageName;
        Item = item;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the name or identifier of the pipeline stage that the item successfully passed through.
    /// </summary>
    public string StageName { get; }

    /// <summary>
    /// Gets the original input item that was processed in the stage.
    /// </summary>
    public TInput Item { get; }
    #endregion
}