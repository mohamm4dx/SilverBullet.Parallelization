namespace SilverBullet.Parallelization;

/// <summary>
/// Collects per-stage metrics for a pipeline stage.
/// Tracks items processed, items failed, average latency, and queue depth.
/// </summary>
public sealed class StageMetricsCollector
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="StageMetricsCollector"/> class.
    /// </summary>
    /// <param name="stageName">The name of the pipeline stage (e.g., "EntryTransformStage").</param>
    public StageMetricsCollector(string stageName)
    {
        StageName = stageName;
    }
    #endregion

    #region Field
    private long _itemsProcessed;
    private long _itemsFailed;
    private long _totalLatencyMs;
    #endregion

    #region Property
    /// <summary>
    /// Gets the name of the stage being monitored.
    /// </summary>
    public string StageName { get; }

    /// <summary>
    /// Gets the total number of items successfully processed by this stage.
    /// </summary>
    public long ItemsProcessed
    {
        get => Interlocked.Read(ref _itemsProcessed);
    }

    /// <summary>
    /// Gets the total number of items that failed in this stage.
    /// </summary>
    public long ItemsFailed
    {
        get => Interlocked.Read(ref _itemsFailed);
    }

    /// <summary>
    /// Gets the average processing latency in milliseconds.
    /// </summary>
    public double AverageLatencyMs
    {
        get
        {
            long processed = ItemsProcessed;
            if (processed == 0)
                return 0.0;

            long totalMs = Interlocked.Read(ref _totalLatencyMs);
            return totalMs / (double)processed;
        }
    }

    /// <summary>
    /// Gets the current queue depth (number of items waiting to be processed).
    /// </summary>
    public int QueueDepth { get; set; }
    #endregion

    #region Method
    /// <summary>
    /// Records the successful processing of an item and its latency.
    /// </summary>
    /// <param name="latencyMs">The processing latency in milliseconds.</param>
    public void RecordItemProcessed(long latencyMs)
    {
        Interlocked.Increment(ref _itemsProcessed);
        Interlocked.Add(ref _totalLatencyMs, latencyMs);
    }

    /// <summary>
    /// Records the failure of an item.
    /// </summary>
    public void RecordItemFailed()
    {
        Interlocked.Increment(ref _itemsFailed);
    }

    /// <summary>
    /// Resets all counters to zero.
    /// </summary>
    public void Reset()
    {
        Interlocked.Exchange(ref _itemsProcessed, 0L);
        Interlocked.Exchange(ref _itemsFailed, 0L);
        Interlocked.Exchange(ref _totalLatencyMs, 0L);
        QueueDepth = 0;
    }

    /// <summary>
    /// Gets a snapshot of current metrics.
    /// </summary>
    /// <returns>A <see cref="StageMetricsSnapshot"/> containing current metric values.</returns>
    public StageMetricsSnapshot GetSnapshot()
    {
        return new StageMetricsSnapshot(
            stageName: StageName,
            itemsProcessed: ItemsProcessed,
            itemsFailed: ItemsFailed,
            averageLatencyMs: AverageLatencyMs,
            queueDepth: QueueDepth);
    }
    #endregion
}