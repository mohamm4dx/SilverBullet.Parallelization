namespace SilverBullet.Parallelization;

/// <summary>
/// Defines the configuration for a retry mechanism.
/// </summary>
public sealed class RetryPolicy
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="RetryPolicy"/> class with default settings (Exponential Backoff).
    /// </summary>
    public RetryPolicy()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RetryPolicy"/> class with a specified maximum number of retries.
    /// </summary>
    /// <param name="maxRetryAttempts">The maximum number of retry attempts.</param>
    public RetryPolicy(int maxRetryAttempts)
    {
        MaxRetries = maxRetryAttempts;
    }
    #endregion

    #region Fields
    private static readonly ThreadLocal<Random> _threadLocalRandom =
        new ThreadLocal<Random>(() => new Random(Guid.NewGuid().GetHashCode()));
    #endregion

    #region Properties
    /// <summary>
    /// The maximum number of retry attempts. Default is 3.
    /// </summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>
    /// The delay to wait between retry attempts.
    /// Default is an Exponential Backoff with Jitter (starts at 1s, 2s, 4s... plus up to 500ms random delay)
    /// to prevent the "thundering herd" problem in parallel executions.
    /// </summary>
    public Func<int, TimeSpan> Delay { get; set; } = attempt =>
    {
        double baseDelaySeconds = Math.Pow(2, attempt - 1);

        int jitterMilliseconds = _threadLocalRandom.Value!.Next(0, 500);

        return TimeSpan.FromSeconds(baseDelaySeconds).Add(TimeSpan.FromMilliseconds(jitterMilliseconds));
    };

    /// <summary>
    /// A predicate to determine if a retry should be attempted based on the exception.
    /// If null, no exception filter is applied. Cancellation is never retried, and retry limits and circuit breaker rules still apply.
    /// </summary>
    /// <example>
    /// ex => ex is HttpRequestException || ex is TimeoutException
    /// </example>
    public Func<Exception, bool>? ShouldRetry { get; set; }

    /// <summary>
    /// An asynchronous callback that is executed immediately before each retry attempt
    /// (and before the actual delay time is applied).
    /// This provides a high level of flexibility, allowing you to implement custom logic
    /// such as conditional logging, sending alerts, or executing side-effects
    /// (e.g., refreshing an authentication token) specifically on the N-th attempt.
    /// If null, no callback is executed before a retry.
    /// </summary>
    /// <example>
    /// OnRetryAsync = async (context) =>
    /// {
    ///     if (context.Attempt == 3)
    ///         await RefreshTokenAsync();
    /// }
    /// </example>
    public Func<RetryContext, Task>? OnRetryAsync { get; set; }
    #endregion

    #region Methods
    /// <summary>
    /// Creates a new instance of <see cref="RetryPolicy"/> with the default delay and the specified retry count.
    /// </summary>
    /// <param name="maxRetryAttempts">The maximum number of times to retry the operation.</param>
    /// <returns>A configured <see cref="RetryPolicy"/> instance.</returns>
    public static RetryPolicy Create(int maxRetryAttempts)
    {
        return new RetryPolicy
        {
            MaxRetries = maxRetryAttempts,
        };
    }

    /// <summary>
    /// Creates a new instance of <see cref="RetryPolicy"/> with a fixed delay between retries.
    /// </summary>
    /// <param name="maxRetryAttempts">The maximum number of times to retry the operation.</param>
    /// <param name="retryDelayMilliseconds">The fixed delay in milliseconds between each retry attempt.</param>
    /// <returns>A configured <see cref="RetryPolicy"/> instance.</returns>
    public static RetryPolicy Create(int maxRetryAttempts, int retryDelayMilliseconds)
    {
        return new RetryPolicy
        {
            MaxRetries = maxRetryAttempts,
            // The attempt number is discarded so every retry waits the same fixed delay.
            Delay = _ => TimeSpan.FromMilliseconds(retryDelayMilliseconds)
        };
    }
    #endregion
}