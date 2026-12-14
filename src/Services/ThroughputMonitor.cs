using System.Collections.Concurrent;

namespace SilverBullet.Parallelization;

/// <summary>
/// Monitors throughput and latency metrics for adaptive concurrency control.
/// Thread-safe and optimized for high-frequency sampling.
/// </summary>
public sealed class ThroughputMonitor
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ThroughputMonitor"/> class.
    /// </summary>
    /// <param name="maxSamples">The maximum number of samples to retain for moving average calculations.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="maxSamples"/> is less than 1.</exception>
    public ThroughputMonitor(int maxSamples)
    {
        if (maxSamples < 1)
            throw new ArgumentOutOfRangeException(nameof(maxSamples), "Must be at least 1.");

        _maxSamples = maxSamples;
    }
    #endregion

    #region Fields
    private readonly ConcurrentQueue<Sample> _samples = new();
    private readonly int _maxSamples;
    private readonly object _lock = new();
    private long _totalSamples;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the total number of samples recorded since initialization.
    /// </summary>
    public long TotalSamples => Interlocked.Read(ref _totalSamples);

    /// <summary>
    /// Gets the current number of samples in the sliding window.
    /// </summary>
    public int CurrentSampleCount => _samples.Count;
    #endregion

    #region Methods
    /// <summary>
    /// Records a completed job execution sample.
    /// </summary>
    /// <param name="executionTime">The time taken to execute the job.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="executionTime"/> is negative.</exception>
    public void RecordSample(TimeSpan executionTime)
    {
        if (executionTime < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(executionTime), "Execution time cannot be negative.");

        var sample = new Sample(DateTime.UtcNow, executionTime);

        _samples.Enqueue(sample);
        Interlocked.Increment(ref _totalSamples);

        // Trim old samples to maintain window size
        while (_samples.Count > _maxSamples && _samples.TryDequeue(out _))
        {
            // Successfully removed oldest sample
        }
    }

    /// <summary>
    /// Calculates the current throughput in items per second based on recent samples.
    /// </summary>
    /// <returns>The throughput in items per second, or zero if insufficient data is available.</returns>
    public double CalculateThroughput()
    {
        lock (_lock)
        {
            if (_samples.IsEmpty)
                return 0.0;

            var samplesArray = _samples.ToArray();
            if (samplesArray.Length < 2)
                return 0.0;

            var timeSpan = samplesArray[^1].Timestamp - samplesArray[0].Timestamp;
            if (timeSpan.TotalSeconds < 0.001) // Avoid division by near-zero
                return 0.0;

            return samplesArray.Length / timeSpan.TotalSeconds;
        }
    }

    /// <summary>
    /// Calculates the average latency per item based on recent samples.
    /// </summary>
    /// <returns>The average latency, or <see cref="TimeSpan.Zero"/> if no samples are available.</returns>
    public TimeSpan CalculateAverageLatency()
    {
        lock (_lock)
        {
            if (_samples.IsEmpty)
                return TimeSpan.Zero;

            var samplesArray = _samples.ToArray();
            var totalTicks = 0L;

            foreach (var sample in samplesArray)
            {
                totalTicks += sample.ExecutionTime.Ticks;
            }

            return TimeSpan.FromTicks(totalTicks / samplesArray.Length);
        }
    }

    /// <summary>
    /// Calculates the percentile latency based on recent samples.
    /// </summary>
    /// <param name="percentile">The percentile to calculate (0.0 to 1.0, e.g., 0.95 for 95th percentile).</param>
    /// <returns>The latency at the specified percentile, or <see cref="TimeSpan.Zero"/> if no samples are available.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="percentile"/> is not between 0.0 and 1.0.</exception>
    public TimeSpan CalculatePercentileLatency(double percentile)
    {
        if (percentile < 0.0 || percentile > 1.0)
            throw new ArgumentOutOfRangeException(nameof(percentile), "Percentile must be between 0.0 and 1.0.");

        lock (_lock)
        {
            if (_samples.IsEmpty)
                return TimeSpan.Zero;

            var samplesArray = _samples.ToArray();
            var sorted = samplesArray.Select(s => s.ExecutionTime.Ticks).OrderBy(t => t).ToArray();

            var index = (int)Math.Ceiling(percentile * sorted.Length) - 1;
            index = Math.Max(0, Math.Min(index, sorted.Length - 1));

            return TimeSpan.FromTicks(sorted[index]);
        }
    }

    /// <summary>
    /// Resets all collected samples and statistics.
    /// </summary>
    public void Reset()
    {
        lock (_lock)
        {
            while (_samples.TryDequeue(out _))
            {
                // Clear all samples
            }

            Interlocked.Exchange(ref _totalSamples, 0);
        }
    }

    /// <summary>
    /// Gets a snapshot of current metrics for diagnostics or logging.
    /// </summary>
    /// <returns>A <see cref="MetricsSnapshot"/> containing current throughput and latency statistics.</returns>
    public MetricsSnapshot GetSnapshot()
    {
        lock (_lock)
        {
            return new MetricsSnapshot(
                TotalSamples,
                CurrentSampleCount,
                CalculateThroughput(),
                CalculateAverageLatency(),
                CalculatePercentileLatency(0.95),
                CalculatePercentileLatency(0.99)
            );
        }
    }
    #endregion

    #region Nested Types
    // --- Private Nested Types ---

    /// <summary>
    /// Represents a single immutable execution sample containing the recorded UTC timestamp and execution duration.
    /// </summary>
    private readonly struct Sample
    {
        #region Constructor
        /// <summary>
        /// Initializes a new instance of the <see cref="Sample"/> struct with the specified timestamp and duration.
        /// </summary>
        /// <param name="timestamp">The exact UTC date and time when the sample was captured.</param>
        /// <param name="executionTime">The total duration elapsed during job execution.</param>
        public Sample(DateTime timestamp, TimeSpan executionTime)
        {
            Timestamp = timestamp;
            ExecutionTime = executionTime;
        }
        #endregion

        #region Properties
        /// <summary>
        /// Gets the UTC date and time when the sample was recorded.
        /// </summary>
        public DateTime Timestamp { get; }

        /// <summary>
        /// Gets the execution duration recorded for this sample.
        /// </summary>
        public TimeSpan ExecutionTime { get; }
        #endregion
    }

    // --- Public Nested Types ---

    /// <summary>
    /// Represents an immutable diagnostic snapshot of throughput and latency metrics at a specific point in time.
    /// </summary>
    public readonly struct MetricsSnapshot
    {
        #region Constructor
        /// <summary>
        /// Initializes a new instance of the <see cref="MetricsSnapshot"/> struct with calculated performance metrics.
        /// </summary>
        /// <param name="totalSamples">The total number of samples recorded since monitoring was initiated.</param>
        /// <param name="currentSampleCount">The current number of active samples within the sliding window.</param>
        /// <param name="throughputPerSecond">The calculated throughput rate expressed in operations per second.</param>
        /// <param name="averageLatency">The mean execution latency calculated across all active samples.</param>
        /// <param name="p95Latency">The 95th percentile execution latency.</param>
        /// <param name="p99Latency">The 99th percentile execution latency.</param>
        public MetricsSnapshot(
            long totalSamples,
            int currentSampleCount,
            double throughputPerSecond,
            TimeSpan averageLatency,
            TimeSpan p95Latency,
            TimeSpan p99Latency)
        {
            TotalSamples = totalSamples;
            CurrentSampleCount = currentSampleCount;
            ThroughputPerSecond = throughputPerSecond;
            AverageLatency = averageLatency;
            P95Latency = p95Latency;
            P99Latency = p99Latency;
        }
        #endregion

        #region Properties
        /// <summary>
        /// Gets the total number of samples recorded since monitoring was initiated.
        /// </summary>
        public long TotalSamples { get; }

        /// <summary>
        /// Gets the current number of active samples maintained in the sliding window.
        /// </summary>
        public int CurrentSampleCount { get; }

        /// <summary>
        /// Gets the calculated throughput rate expressed in operations per second.
        /// </summary>
        public double ThroughputPerSecond { get; }

        /// <summary>
        /// Gets the mean execution duration across all active samples in the window.
        /// </summary>
        public TimeSpan AverageLatency { get; }

        /// <summary>
        /// Gets the 95th percentile execution latency.
        /// </summary>
        public TimeSpan P95Latency { get; }

        /// <summary>
        /// Gets the 99th percentile execution latency.
        /// </summary>
        public TimeSpan P99Latency { get; }
        #endregion
    }
    #endregion
}