namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the execution strategy for processing a batch workload.
/// </summary>
public enum BatchExecutionMode
{
    #region Values
    /// <summary>
    /// Uses a fixed pool of Task workers. 
    /// Optimal for general asynchronous workloads and standard I/O operations.
    /// </summary>
    WorkerPool,

    /// <summary>
    /// Creates a Task for every job simultaneously without enforcing a maximum degree of parallelism. 
    /// Optimal for heavily I/O-bound tasks where high concurrency is required and resource contention is low.
    /// </summary>
    UnboundedTasks,

    /// <summary>
    /// Uses dedicated OS threads instead of the ThreadPool. 
    /// Optimal for blocking, long-running, or heavily CPU-bound tasks that might otherwise cause ThreadPool starvation.
    /// </summary>
    DedicatedThreads,

    /// <summary>
    /// Dynamically adjusts the number of concurrent workers based on current CPU utilization.
    /// Optimal for workloads with unpredictable resource requirements.
    /// </summary>
    CpuAdaptive,

    /// <summary>
    /// Dynamically adjusts the number of concurrent workers based on throughput and latency metrics.
    /// Uses hill-climbing algorithm to optimize performance. Requires AdaptiveConcurrencyPolicy in options.
    /// </summary>
    ThroughputAdaptive
    #endregion
}