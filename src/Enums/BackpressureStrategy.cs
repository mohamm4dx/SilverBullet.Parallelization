namespace SilverBullet.Parallelization;

/// <summary>
/// Defines strategies for handling queue overflow when backpressure occurs.
/// </summary>
public enum BackpressureStrategy
{
    #region Values
    /// <summary>
    /// Blocks new items from being enqueued until capacity becomes available.
    /// </summary>
    Block,

    /// <summary>
    /// Drops the oldest item in the queue to make room for the new item.
    /// </summary>
    DropOldest,

    /// <summary>
    /// Drops the newest (incoming) item when the queue is full.
    /// </summary>
    DropNewest,

    /// <summary>
    /// Throws an exception when attempting to enqueue to a full queue.
    /// </summary>
    ThrowException
    #endregion
}