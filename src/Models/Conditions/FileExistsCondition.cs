namespace SilverBullet.Parallelization;

/// <summary>
/// A condition that suspends execution until a specific file exists on the file system.
/// This is particularly useful in data pipelines where a job depends on the output file of a previous process.
/// </summary>
public sealed class FileExistsCondition : ExecutionConditionBase
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="FileExistsCondition"/> class.
    /// </summary>
    /// <param name="filePath">The absolute or relative path to the file to check for existence.</param>
    /// <param name="pollingInterval">The time interval between successive file existence checks. Defaults to 500ms.</param>
    /// <exception cref="ArgumentException">Thrown when the file path is null or whitespace.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the polling interval is not positive or exceeds <see cref="int.MaxValue"/> milliseconds.</exception>
    public FileExistsCondition(string filePath, TimeSpan? pollingInterval = null)
    {
        if (string.IsNullOrWhiteSpace(filePath))
            throw new ArgumentException("File path cannot be null or whitespace.", nameof(filePath));

        var interval = pollingInterval ?? TimeSpan.FromMilliseconds(500);
        if (interval <= TimeSpan.Zero || interval.TotalMilliseconds > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(pollingInterval), interval, "Polling interval must be positive and not exceed int.MaxValue milliseconds.");

        FilePath = filePath;
        PollingInterval = interval;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the absolute or relative path to the file to check for existence.
    /// </summary>
    public string FilePath { get; }

    /// <summary>
    /// Gets the time interval between successive file existence checks.
    /// </summary>
    public TimeSpan PollingInterval { get; }

    /// <inheritdoc/>
    public override string Description => $"Waiting for file: {Path.GetFileName(FilePath)}";
    #endregion

    #region Methods
    /// <inheritdoc/>
    public override bool Verify(IExecutionContext context) => File.Exists(FilePath);

    /// <inheritdoc/>
    public override async Task WaitUntilVerifiedAsync(IExecutionContext context)
    {
#if NET6_0_OR_GREATER
        using var timer = new PeriodicTimer(PollingInterval);
        while (!File.Exists(FilePath))
        {
            await timer.WaitForNextTickAsync(context.CancellationToken).ConfigureAwait(false);
        }
#else
        while (!File.Exists(FilePath))
        {
            context.CancellationToken.ThrowIfCancellationRequested();
            await Task.Delay(PollingInterval, context.CancellationToken).ConfigureAwait(false);
        }
#endif
    }
    #endregion
}