namespace SilverBullet.Parallelization;

/// <summary>
/// Event arguments for batched progress notifications.
/// Contains a collection of progress updates delivered together to reduce overhead.
/// </summary>
public sealed class ProgressChangedBatchEventArgs : EventArgs
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ProgressChangedBatchEventArgs"/> class.
    /// </summary>
    /// <param name="progressUpdates">The collection of progress updates.</param>
    public ProgressChangedBatchEventArgs(IReadOnlyList<JobProgressEventArgs> progressUpdates)
    {
        ProgressUpdates = progressUpdates ?? throw new ArgumentNullException(nameof(progressUpdates));
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the collection of progress updates in this batch.
    /// </summary>
    public IReadOnlyList<JobProgressEventArgs> ProgressUpdates { get; }

    /// <summary>
    /// Gets the latest progress snapshot from the batch (most recent update).
    /// This is a convenience property for subscribers who only need the final state.
    /// </summary>
    public JobProgressEventArgs Latest => ProgressUpdates[ProgressUpdates.Count - 1];
    #endregion
}