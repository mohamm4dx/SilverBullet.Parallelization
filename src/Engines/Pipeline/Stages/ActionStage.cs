using System.Diagnostics;
using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// The final stage in the pipeline that performs a terminal action on the data
/// and reports the overall success or failure of the pipeline item.
/// </summary>
/// <typeparam name="TOriginal">The type of the original input to the pipeline.</typeparam>
/// <typeparam name="TIn">The type of the final value to be processed by the action.</typeparam>
internal sealed class ActionStage<TOriginal, TIn> : IPipelineStage
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="ActionStage{TOriginal, TIn}"/> class.
    /// </summary>
    /// <param name="reader">The channel reader to consume pipeline items from the preceding stage.</param>
    /// <param name="actionFunc">The asynchronous terminal action to execute on the final processed data.</param>
    /// <param name="context">The pipeline context used for tracking progress, managing pauses, and reporting failures.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="reader"/>, <paramref name="actionFunc"/>, or <paramref name="context"/> is null.</exception>
    public ActionStage(
        ChannelReader<PipelineItem<TOriginal, TIn>> reader,
        Func<TIn, Task> actionFunc,
        IPipelineContext<TOriginal> context)
    {
        _reader = reader ?? throw new ArgumentNullException(nameof(reader));
        _actionFunc = actionFunc ?? throw new ArgumentNullException(nameof(actionFunc));
        _context = context ?? throw new ArgumentNullException(nameof(context));
        // Don't get metrics collector here - it may not be registered yet
        // Will be retrieved lazily when first needed
    }
    #endregion


    #region Fields
    private readonly ChannelReader<PipelineItem<TOriginal, TIn>> _reader;
    private readonly Func<TIn, Task> _actionFunc;
    private readonly IPipelineContext<TOriginal> _context;
    private StageMetricsCollector? _metricsCollector;
    private bool _metricsCollectorInitialized;
    #endregion


    #region Methods
    /// <inheritdoc/>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var pipelineOptions = _context.Options as PipelineParallelizerOptions;
        int workerCount = pipelineOptions?.PerStageMaxDegreeOfParallelism ?? _context.Options.MaxDegreeOfParallelism;
        var tasks = ListPool<Task>.Rent(workerCount);
        try
        {
            for (int i = 0; i < workerCount; i++)
                tasks.Add(ConsumerLoopAsync(cancellationToken));

            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        finally
        {
            ListPool<Task>.Return(tasks);
        }
    }

    private async Task ConsumerLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var item in _reader.ReadAllAsync(cancellationToken))
                await ProcessItemWithRetryAsync(item, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Expected when cancellation is requested.
        }
    }

    /// <summary>
    /// Processes a single pipeline item, applying the retry, rate-limit and circuit-breaker rules via ExecuteWithRetryAsync.
    /// </summary>
    private async Task ProcessItemWithRetryAsync(PipelineItem<TOriginal, TIn> item, CancellationToken cancellationToken)
    {
        // Use StageTimeout if available, otherwise fall back to JobTimeout
        var pipelineOptions = _context.Options as PipelineParallelizerOptions;
        TimeSpan? jobTimeout = pipelineOptions?.StageTimeout ?? _context.Options.JobTimeout;
        bool useTimeout = jobTimeout is { } timeout && timeout > TimeSpan.Zero;

        CancellationTokenSource? timeoutCts = null;
        CancellationToken jobCancellationToken = cancellationToken;

        if (useTimeout)
        {
            timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(jobTimeout!.Value);
            jobCancellationToken = timeoutCts.Token;
        }

        long startTimestamp = _context.Options.MeasureJobExecutionTime ? Stopwatch.GetTimestamp() : 0;

        try
        {
            await _context.ExecuteWithRetryAsync(
                _ => _actionFunc(item.CurrentValue),
                jobCancellationToken).ConfigureAwait(false);

            TimeSpan executionTime = _context.Options.MeasureJobExecutionTime
                ? StopwatchUtils.GetElapsedTime(startTimestamp)
                : TimeSpan.Zero;

            _context.OnJobSucceeded(item.Input, item.CurrentValue, executionTime);

            // Record metrics if enabled
            if (!_metricsCollectorInitialized)
            {
                _metricsCollector = _context.GetStageMetricsCollector(PipelineStageNames.Action);
                _metricsCollectorInitialized = true;
            }

            if (_metricsCollector is not null)
            {
                long latencyMs = _context.Options.MeasureJobExecutionTime
                    ? (long)executionTime.TotalMilliseconds
                    : 0;
                _metricsCollector.RecordItemProcessed(latencyMs);
            }
        }
        catch (OperationCanceledException) when (timeoutCts?.IsCancellationRequested == true && !cancellationToken.IsCancellationRequested)
        {
            TimeSpan executionTime = _context.Options.MeasureJobExecutionTime
                ? StopwatchUtils.GetElapsedTime(startTimestamp)
                : TimeSpan.Zero;

            var timeoutEx = new JobTimeoutException(jobTimeout!.Value, executionTime);
            _context.OnJobFailed(item.Input, timeoutEx);

            // Record failure in metrics
            _metricsCollector?.RecordItemFailed();
        }
        catch (OperationCanceledException)
        {
            // Global cancellation: propagate without recording a failure.
            throw;
        }
        catch (Exception ex)
        {
            _context.OnJobFailed(item.Input, ex);

            // Record failure in metrics
            _metricsCollector?.RecordItemFailed();
        }
        finally
        {
            // Increment processed count for metrics tracking (similar to BatchParallelizer pattern)
            _context.Metrics.Tick();
            timeoutCts?.Dispose();
        }
    }
    #endregion
}