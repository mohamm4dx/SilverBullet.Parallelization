using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Analyzes parallelizer options to determine eligibility for optimized execution paths.
/// Used to detect scenarios where advanced features are disabled and faster code paths can be taken.
/// </summary>
internal static class OptimizationEligibility
{
    #region Methods
    /// <summary>
    /// Determines if the optimized execution path can be used based on options configuration.
    /// Optimized path is available when retry logic, circuit breakers, rate limiting, and detailed metrics are disabled.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool CanUseOptimizedPath(ParallelizerOptions? options)
    {
        if (options == null)
            return true;

        return options.RetryPolicy == null
            && options.CircuitBreaker == null
            && options.RateLimit == null
            && options.MeasureJobExecutionTime == false
            && options.EventBatching == null
            && options.Skip == 0;
    }

    /// <summary>
    /// Determines if metrics collection should be skipped.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool ShouldSkipMetrics(ParallelizerOptions? options)
    {
        return options?.MeasureJobExecutionTime != true;
    }

    /// <summary>
    /// Determines if event batching should be used.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool ShouldBatchEvents(ParallelizerOptions? options)
    {
        return options?.EventBatching != null;
    }
    #endregion
}