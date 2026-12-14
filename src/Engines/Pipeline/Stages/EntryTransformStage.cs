using System.Diagnostics;
using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// Represents the entry point stage in the pipeline. It takes raw input data, applies an initial transformation,
/// and wraps it into a <see cref="PipelineItem{TInput, TOutput}"/> to be processed by subsequent stages.
/// </summary>
/// <typeparam name="TInput">The type of the raw input data entering this stage.</typeparam>
/// <typeparam name="TOutput">The type of the output data after the transformation.</typeparam>
internal sealed class EntryTransformStage<TInput, TOutput> : IPipelineStage
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="EntryTransformStage{TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="inputChannel">The channel reader to consume raw input items.</param>
    /// <param name="outputChannel">The channel writer to push transformed items wrapped in a <see cref="PipelineItem{TInput, TOutput}"/>.</param>
    /// <param name="transformFunc">The asynchronous function that applies the initial transformation to the input.</param>
    /// <param name="context">The pipeline context used for tracking progress, managing pauses, and reporting failures.</param>
    /// <exception cref="ArgumentNullException">Thrown when any of the required dependencies are null.</exception>
    public EntryTransformStage(
        ChannelReader<TInput> inputChannel,
        ChannelWriter<PipelineItem<TInput, TOutput>> outputChannel,
        Func<TInput, Task<TOutput>> transformFunc,
        IPipelineContext<TInput> context)
    {
        _inputChannel = inputChannel ?? throw new ArgumentNullException(nameof(inputChannel));
        _outputChannel = outputChannel ?? throw new ArgumentNullException(nameof(outputChannel));
        _transformFunc = transformFunc ?? throw new ArgumentNullException(nameof(transformFunc));
        _context = context ?? throw new ArgumentNullException(nameof(context));
        // Don't get metrics collector here - it may not be registered yet
        // Will be retrieved lazily when first needed
    }
    #endregion

    #region Fields
    private readonly ChannelReader<TInput> _inputChannel;
    private readonly ChannelWriter<PipelineItem<TInput, TOutput>> _outputChannel;
    private readonly Func<TInput, Task<TOutput>> _transformFunc;
    private readonly IPipelineContext<TInput> _context;
    private StageMetricsCollector? _metricsCollector;
    private bool _metricsCollectorInitialized;
    #endregion

    #region Methods
    /// <inheritdoc/>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var pipelineOptions = _context.Options as PipelineParallelizerOptions;
        int workerCount = pipelineOptions?.PerStageMaxDegreeOfParallelism ?? _context.Options.MaxDegreeOfParallelism;
        var workers = new Task[workerCount];

        for (int i = 0; i < workerCount; i++)
            workers[i] = ProcessLoopAsync(cancellationToken);

        try
        {
            await Task.WhenAll(workers).ConfigureAwait(false);
        }
        finally
        {
            // Signal downstream stages that no more items will arrive.
            _outputChannel.Complete();
        }
    }

    private async Task ProcessLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var item in _inputChannel.ReadAllAsync(cancellationToken))
                await ProcessItemWithRetryAsync(item, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Expected when cancellation is requested.
        }
    }

    /// <summary>
    /// Processes a single input item via ExecuteWithRetryAsync: transforms it and pushes it to the output channel.
    /// </summary>
    /// <remarks>
    /// The channel write and the stage notification run inside the retry scope. A retry after a successful
    /// write would push the item downstream a second time, so keep side effects out of this lambda where possible.
    /// </remarks>
    private async Task ProcessItemWithRetryAsync(TInput item, CancellationToken cancellationToken)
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
            await _context.ExecuteWithRetryAsync(async ct =>
            {
                var transformedValue = await _transformFunc(item).ConfigureAwait(false);

                // Create pipeline item based on PreserveOriginalInput setting
                var pipelineOptions = _context.Options as PipelineParallelizerOptions;
                bool preserveInput = pipelineOptions?.PreserveOriginalInput ?? true;
                var pipelineItem = preserveInput
                    ? new PipelineItem<TInput, TOutput>(item, transformedValue)
                    : PipelineItem<TInput, TOutput>.WithoutOriginal(transformedValue);

                await _outputChannel.WriteAsync(pipelineItem, ct).ConfigureAwait(false);
                _context.OnItemPassedStage(PipelineStageNames.EntryTransform, item);
            }, jobCancellationToken).ConfigureAwait(false);

            // Record success metrics if enabled
            if (!_metricsCollectorInitialized)
            {
                _metricsCollector = _context.GetStageMetricsCollector(PipelineStageNames.EntryTransform);
                _metricsCollectorInitialized = true;
            }

            if (_metricsCollector is not null)
            {
                TimeSpan executionTime = _context.Options.MeasureJobExecutionTime
                    ? StopwatchUtils.GetElapsedTime(startTimestamp)
                    : TimeSpan.Zero;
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
            _context.OnJobFailed(item, timeoutEx);
            // Item failed in this stage, won't reach ActionStage, so increment processed count here
            _context.Metrics.Tick();

            // Record failure in metrics
            _metricsCollector?.RecordItemFailed();
        }
        catch (OperationCanceledException)
        {
            // Global cancellation: propagate without recording a failure.
        }
        catch (Exception ex)
        {
            _context.OnJobFailed(item, ex);
            // Item failed in this stage, won't reach ActionStage, so increment processed count here
            _context.Metrics.Tick();

            // Record failure in metrics
            _metricsCollector?.RecordItemFailed();
        }
        finally
        {
            timeoutCts?.Dispose();
        }
    }
    #endregion
}