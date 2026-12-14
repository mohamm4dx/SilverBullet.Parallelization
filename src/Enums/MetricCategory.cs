namespace SilverBullet.Parallelization;

/// <summary>
/// Defines categories for grouping metrics. Used for filtering and conditional display.
/// </summary>
/// <remarks>
/// Categories help organize metrics and enable observers to filter which metrics they display.
/// Example: A console observer might show Core + Proxy metrics, while a file logger only logs Core metrics.
/// </remarks>
[Flags]
public enum MetricCategory
{
    #region Values
    /// <summary>
    /// No category specified.
    /// </summary>
    None = 0,

    /// <summary>
    /// Core built-in metrics that are always available.
    /// </summary>
    /// <remarks>
    /// Examples: ProcessedCount, SuccessfulCount, FailedCount, CPM, Progress, Elapsed, ETA.
    /// These metrics have minimal overhead and are part of the base ExecutionMetrics class.
    /// </remarks>
    Core = 1 << 0,

    /// <summary>
    /// Proxy-related metrics for proxy pool management.
    /// </summary>
    /// <remarks>
    /// Examples: Proxy.Total, Proxy.Alive, Proxy.Banned, Proxy.Bad.
    /// Register these metrics only if your application uses proxies.
    /// </remarks>
    Proxy = 1 << 1,

    /// <summary>
    /// Queue-related metrics for backlog and pending item tracking.
    /// </summary>
    /// <remarks>
    /// Examples: Queue.ToCheck, Queue.Pending, Queue.Backlog, Queue.DLQ.
    /// Register these metrics if you need to monitor queue depths.
    /// </remarks>
    Queue = 1 << 2,

    /// <summary>
    /// System resource metrics (CPU, memory, threads, network).
    /// </summary>
    /// <remarks>
    /// Examples: Resource.CPU, Resource.Memory, Resource.Threads, Resource.Network.
    /// These metrics may have higher overhead due to system calls.
    /// </remarks>
    Resource = 1 << 3,

    /// <summary>
    /// Performance-related metrics (stage metrics, latency, throughput).
    /// </summary>
    /// <remarks>
    /// Examples: Stage.*.ItemsProcessed, Stage.*.SuccessRate, Stage.*.AverageLatencyMs.
    /// Used for pipeline stage metrics and performance monitoring.
    /// </remarks>
    Performance = 1 << 4,

    /// <summary>
    /// Custom user-defined metrics.
    /// </summary>
    /// <remarks>
    /// Examples: ApiCallCount, DatabaseQueryTime, CacheHitRate, CustomCounter.
    /// Use this category for application-specific metrics.
    /// </remarks>
    Custom = 1 << 5,

    /// <summary>
    /// All categories combined (useful for filtering).
    /// </summary>
    All = Core | Proxy | Queue | Resource | Performance | Custom
    #endregion
}