namespace SilverBullet.Parallelization;

/// <summary>
/// Defines a strategy for evaluating execution outputs and updating custom metrics.
/// </summary>
/// <remarks>
/// This interface enables domain-specific result categorization through the custom metrics system.
/// Implementations should register their required metrics and update them based on execution results.
/// </remarks>
public interface IResultEvaluator
{
    #region Methods
    /// <summary>
    /// Evaluates the execution result and updates the custom metrics accordingly.
    /// </summary>
    /// <param name="result">The result of the job execution (cast to the specific output type as needed).</param>
    /// <param name="customMetrics">The dynamic metrics registry for domain-specific counters.</param>
    /// <remarks>
    /// Use the customMetrics registry to increment domain-specific counters such as:
    /// - customMetrics["Result.Successful"].Increment() for successful results
    /// - customMetrics["Result.Failed"].Increment() for failed results
    /// - customMetrics["Result.ToCheck"].Increment() for results requiring manual review
    /// - Application-specific classifications
    /// </remarks>
    void Evaluate(object result, DynamicMetricsRegistry customMetrics);
    #endregion
}