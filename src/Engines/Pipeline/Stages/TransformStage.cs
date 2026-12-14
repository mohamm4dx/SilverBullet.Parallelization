using System.Diagnostics;
using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// An intermediate stage in the pipeline that transforms the current value of a <see cref="PipelineItem{TOriginal, TInput}"/>.
/// </summary>
/// <typeparam name="TOriginal">The type of the original input to the pipeline.</typeparam>
/// <typeparam name="TInput">The type of the current value received from the previous stage.</typeparam>
/// <typeparam name="TOutput">The type of the output value after transformation.</typeparam>
internal sealed class TransformStage<TOriginal, TInput, TOutput> : IPipelineStage
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="TransformStage{TOriginal, TInput, TOutput}"/> class.
    /// </summary>
    /// <param name="inputChannel">The channel reader to consume items from the preceding stage.</param>
    /// <param name="outputChannel">The channel writer to push transformed items to the next stage.</param>
    /// <param name="transformFunc">The asynchronous function that applies the transformation.</param>
    /// <param name="context">The pipeline context used for tracking progress, managing pauses, and reporting failures.</param>
    /// <param name="stageName">The name of this transform stage for metrics tracking.</param>
    /// <exception cref="ArgumentNullException">Thrown when any of the required dependencies are null.</exception>
    public TransformStage(
        ChannelReader<PipelineItem<TOriginal, TInput>> inputChannel,
        ChannelWriter<PipelineItem<TOriginal, TOutput>> outputChannel,
        Func<TInput, Task<TOutput>> transformFunc,
        IPipelineContext<TOriginal> context,
        string stageName = PipelineStageNames.TransformPrefix + "1")
    {
        _inputChannel = inputChannel ?? throw new ArgumentNullException(nameof(inputChannel));
        _outputChannel = outputChannel ?? throw new ArgumentNullException(nameof(outputChannel));
        _transformFunc = transformFunc ?? throw new ArgumentNullException(nameof(transformFunc));
        _context = context ?? throw new ArgumentNullException(nameof(context));
        _stageName = stageName;
        // Don't get metrics collector here - it may not be registered yet
        // Will be retrieved lazily when first needed
    }
    #endregion

    #region Fields
    private readonly ChannelReader<PipelineItem<TOriginal, TInput>> _inputChannel;
    private readonly ChannelWriter<PipelineItem<TOriginal, TOutput>> _outputChannel;
    private readonly Func<TInput, Task<TOutput>> _transformFunc;
    private readonly IPipelineContext<TOriginal> _context;
    private readonly string _stageName;
    private StageMetricsCollector? _metricsCollector;
    private bool _metricsCollectorInitialized;
    #endregion

    #region Methods
    /// <inheritdoc/>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var pipelineOptions = _context.Options as PipelineParallelizerOptions;
        int workerCount = pipelineOptions?.PerStageMaxDegreeOfParallelism ?? _context.Options.MaxDegreeOfParallelism;
        var workerTasks = ListPool<Task>.Rent(workerCount);

        for (int i = 0; i < workerCount; i++)
            workerTasks.Add(WorkerLoopAsync(cancellationToken));

        try
        {
            await Task.WhenAll(workerTasks).ConfigureAwait(false);
        }
        finally
        {
            ListPool<Task>.Return(workerTasks);
            // Signal downstream stages that no more items will arrive.
            _outputChannel.Complete();
        }
    }

    private async Task WorkerLoopAsync(CancellationToken cancellationToken)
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
    /// Processes a single pipeline item via ExecuteWithRetryAsync: transforms it and pushes it to the next output channel.
    /// </summary>
    /// <remarks>
    /// The channel write and the stage notification run inside the retry scope. A retry after a successful
    /// write would push the item downstream a second time, so keep side effects out of this lambda where possible.
    /// </remarks>
    private async Task ProcessItemWithRetryAsync(PipelineItem<TOriginal, TInput> item, CancellationToken cancellationToken)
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
                ct.ThrowIfCancellationRequested();

                var transformedValue = await _transformFunc(item.CurrentValue).ConfigureAwait(false);

                // Propagate or discard original input based on PreserveOriginalInput setting
                bool preserveInput = pipelineOptions?.PreserveOriginalInput ?? true;
                var nextItem = preserveInput
                    ? new PipelineItem<TOriginal, TOutput>(item.Input, transformedValue)
                    : PipelineItem<TOriginal, TOutput>.WithoutOriginal(transformedValue);

                await _outputChannel.WriteAsync(nextItem, ct).ConfigureAwait(false);
                _context.OnItemPassedStage(_stageName, item.Input);
            }, jobCancellationToken).ConfigureAwait(false);

            // Record success metrics if enabled
            if (!_metricsCollectorInitialized)
            {
                _metricsCollector = _context.GetStageMetricsCollector(_stageName);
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
            _context.OnJobFailed(item.Input, timeoutEx);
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
            _context.OnJobFailed(item.Input, ex);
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