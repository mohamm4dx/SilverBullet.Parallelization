using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Represents an immutable point-in-time diagnostic snapshot of throughput, failure rate,
/// latency, and buffer pressure metrics for an individual pipeline execution stage.
/// </summary>
public sealed class StageMetricsSnapshot
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="StageMetricsSnapshot"/> class with measured stage metrics.
    /// </summary>
    /// <param name="stageName">The unique identifying name of the pipeline stage.</param>
    /// <param name="itemsProcessed">The total number of items successfully processed by this stage.</param>
    /// <param name="itemsFailed">The total number of items that encountered an error during stage execution.</param>
    /// <param name="averageLatencyMs">The mean processing duration per item expressed in milliseconds.</param>
    /// <param name="queueDepth">The current depth/backlog of items pending execution in the stage buffer.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="stageName"/> is <see langword="null"/> or whitespace.</exception>
    public StageMetricsSnapshot(
        string stageName,
        long itemsProcessed,
        long itemsFailed,
        double averageLatencyMs,
        int queueDepth)
    {
        StageName = stageName ?? throw new ArgumentException(nameof(stageName));
        ItemsProcessed = itemsProcessed;
        ItemsFailed = itemsFailed;
        AverageLatencyMs = averageLatencyMs;
        QueueDepth = queueDepth;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the unique identifying name of the pipeline stage.
    /// </summary>
    public string StageName { get; }

    /// <summary>
    /// Gets the total cumulative number of items successfully processed by this stage.
    /// </summary>
    public long ItemsProcessed { get; }

    /// <summary>
    /// Gets the total cumulative number of items that failed during stage processing.
    /// </summary>
    public long ItemsFailed { get; }

    /// <summary>
    /// Gets the average execution latency per item expressed in milliseconds.
    /// </summary>
    public double AverageLatencyMs { get; }

    /// <summary>
    /// Gets the snapshot queue depth indicating buffer backpressure at observation time.
    /// </summary>
    public int QueueDepth { get; }

    /// <summary>
    /// Gets the total cumulative operations attempted (both processed and failed) by this stage.
    /// </summary>
    public long TotalItems
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => ItemsProcessed + ItemsFailed;
    }

    /// <summary>
    /// Gets the overall success rate calculated as a percentage ranging from 0.0 to 100.0.
    /// Returns 100.0 if no items have been processed yet.
    /// </summary>
    public double SuccessRate
    {
        get
        {
            var total = TotalItems;
            if (total == 0)
            {
                return 100.0;
            }

            return ((double)ItemsProcessed / total) * 100.0;
        }
    }
    #endregion

    #region Methods
    /// <summary>
    /// Returns a formatted diagnostic string summarizing stage health, throughput, and error rates.
    /// </summary>
    /// <returns>A string representation of the current stage metrics.</returns>
    public override string ToString()
    {
        return $"[{StageName}] Processed: {ItemsProcessed:N0}, Failed: {ItemsFailed:N0}, " +
               $"Success: {SuccessRate:F1}%, Avg: {AverageLatencyMs:F2}ms, Queue: {QueueDepth}";
    }
    #endregion
}