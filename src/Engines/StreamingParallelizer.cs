using System.Diagnostics;
using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// A high-performance parallelizer optimized for streaming large datasets (e.g., massive files)
/// using System.Threading.Channels for efficient backpressure and memory management.
/// </summary>
/// <typeparam name="TInput">The type of the input data.</typeparam>
/// <typeparam name="TOutput">The type of the output data.</typeparam>
public sealed class StreamingParallelizer<TInput, TOutput> : ParallelizerBase<TInput, TOutput>
{
    #region Constructors
    /// <summary>
    /// Initializes a new instance of the <see cref="StreamingParallelizer{TInput, TOutput}"/> class using an asynchronous stream source.
    /// </summary>
    /// <param name="source">The asynchronous stream of input data to be processed.</param>
    /// <param name="workFunction">The asynchronous delegate representing the workload to execute for each item in the stream.</param>
    /// <param name="options">Optional configuration settings for tuning the parallelizer's behavior (e.g., degree of parallelism, retry policies).</param>
    /// <exception cref="ArgumentNullException">Thrown when either the <paramref name="source"/> or <paramref name="workFunction"/> is null.</exception>
    public StreamingParallelizer(
        IAsyncEnumerable<TInput> source,
        Func<TInput, CancellationToken, Task<TOutput>> workFunction,
        ParallelizerOptions? options = null)
        : base(options)
    {
        _asyncEnumerableSource = source ?? throw new ArgumentNullException(nameof(source));
        _workFunction = workFunction ?? throw new ArgumentNullException(nameof(workFunction));
        _isAsyncSource = true;

        BackpressurePolicy? backpressurePolicy = null;
        if (options is StreamingParallelizerOptions streamingOptions)
        {
            backpressurePolicy = streamingOptions.Backpressure;
        }

        if (backpressurePolicy != null)
        {
            _backpressureManager = new BackpressureManager(backpressurePolicy);
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="StreamingParallelizer{TInput, TOutput}"/> class using a synchronous enumerable source.
    /// </summary>
    /// <param name="source">The synchronous collection or generator sequence of input data to be processed.</param>
    /// <param name="workFunction">The asynchronous delegate representing the workload to execute for each item in the sequence.</param>
    /// <param name="options">Optional configuration settings for tuning the parallelizer's behavior (e.g., degree of parallelism, retry policies).</param>
    /// <exception cref="ArgumentNullException">Thrown when either the <paramref name="source"/> or <paramref name="workFunction"/> is null.</exception>
    public StreamingParallelizer(
        IEnumerable<TInput> source,
        Func<TInput, CancellationToken, Task<TOutput>> workFunction,
        ParallelizerOptions? options = null)
        : base(options)
    {
        _enumerableSource = source ?? throw new ArgumentNullException(nameof(source));
        _workFunction = workFunction ?? throw new ArgumentNullException(nameof(workFunction));
        _isAsyncSource = false;

        BackpressurePolicy? backpressurePolicy = null;
        if (options is StreamingParallelizerOptions streamingOptions)
        {
            backpressurePolicy = streamingOptions.Backpressure;
        }

        if (backpressurePolicy != null)
        {
            _backpressureManager = new BackpressureManager(backpressurePolicy);
        }
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the BackpressureManager instance used for managing queue pressure.
    /// </summary>
    public BackpressureManager? BackpressureManager => _backpressureManager;
    #endregion

    #region Constants
    private const string NotSupportedMessage =
        "StreamingParallelizer consumes directly from the source stream and does not support manual enqueuing.";
    #endregion

    #region Fields
    private readonly IAsyncEnumerable<TInput>? _asyncEnumerableSource;
    private readonly IEnumerable<TInput>? _enumerableSource;
    private readonly bool _isAsyncSource;
    private readonly Func<TInput, CancellationToken, Task<TOutput>> _workFunction;
    private readonly BackpressureManager? _backpressureManager;
    #endregion

    #region Methods
    // --- Core Execution ---

    /// <summary>
    /// The core execution loop that sets up the producer-consumer channels and manages the workflow.
    /// </summary>
    /// <inheritdoc/>
    protected override async Task ExecuteCoreAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        // Optimized path: Optimize for simple scenarios without backpressure/pause/advanced features
        if (_backpressureManager == null && State.Status != ParallelizerStatus.Paused && OptimizationEligibility.CanUseOptimizedPath(Options))
        {
            await ExecuteFastPathAsync(hardToken, softToken).ConfigureAwait(false);
            return;
        }

        // Full-featured path with backpressure and all features
        await ExecuteFullPathAsync(hardToken, softToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Fast path execution without backpressure, pause checks, or advanced features.
    /// Optimized for maximum throughput in simple scenarios.
    /// </summary>
    private async Task ExecuteFastPathAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        var channelOptions = new UnboundedChannelOptions
        {
            SingleWriter = true,
            SingleReader = false,
            AllowSynchronousContinuations = false
        };

        var channel = Channel.CreateUnbounded<TInput>(channelOptions);

        var producerTask = Task.Run(() => ProduceFastAsync(channel.Writer, softToken, hardToken), hardToken);

        var taskCount = State.MaxDegreeOfParallelism + 1;
        var tasks = new Task[taskCount];
        tasks[0] = producerTask;

        for (int i = 0; i < State.MaxDegreeOfParallelism; i++)
        {
            tasks[i + 1] = Task.Run(() => ConsumeFastAsync(channel.Reader, hardToken), hardToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    /// <summary>
    /// Full-featured execution path with backpressure and all features enabled.
    /// </summary>
    private async Task ExecuteFullPathAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        // Bounded capacity gives backpressure and keeps workers fed without buffering too much.
        var channelOptions = new BoundedChannelOptions(Math.Max(State.MaxDegreeOfParallelism * 2, 10))
        {
            SingleWriter = true,
            SingleReader = false,
            FullMode = BoundedChannelFullMode.Wait,
            AllowSynchronousContinuations = false
        };

        var channel = Channel.CreateBounded<TInput>(channelOptions);

        var producerTask = Task.Run(() => ProduceAsync(channel.Writer, softToken, hardToken), hardToken);

        var taskCount = State.MaxDegreeOfParallelism + 1;
        var tasks = new Task[taskCount];
        tasks[0] = producerTask;

        for (int i = 0; i < State.MaxDegreeOfParallelism; i++)
        {
            tasks[i + 1] = Task.Run(() => ConsumeAsync(channel.Reader, hardToken), hardToken);
        }

        // Awaiting every task observes consumer faults and prevents work after this method returns.
        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    private async Task ProduceAsync(ChannelWriter<TInput> writer, CancellationToken softToken, CancellationToken hardToken)
    {
        Exception? producerError = null;

        try
        {
            long skipped = 0;

            if (_isAsyncSource && _asyncEnumerableSource is not null)
            {
                await foreach (var item in _asyncEnumerableSource.WithCancellation(hardToken).ConfigureAwait(false))
                {
                    // A soft stop only prevents picking new items.
                    if (softToken.IsCancellationRequested) break;

                    await WaitIfPausedAsync(hardToken).ConfigureAwait(false);

                    if (skipped < Options.Skip)
                    {
                        skipped++;
                        continue;
                    }

                    // Apply backpressure management if configured
                    if (_backpressureManager != null)
                    {
                        bool acquired = await _backpressureManager.TryAcquireSlotAsync(hardToken).ConfigureAwait(false);
                        if (!acquired)
                            continue; // Item dropped according to backpressure strategy
                    }

                    await writer.WriteAsync(item, hardToken).ConfigureAwait(false);
                }
            }
            else if (!_isAsyncSource && _enumerableSource is not null)
            {
                foreach (var item in _enumerableSource)
                {
                    if (softToken.IsCancellationRequested) break;
                    hardToken.ThrowIfCancellationRequested();

                    await WaitIfPausedAsync(hardToken).ConfigureAwait(false);

                    if (skipped < Options.Skip)
                    {
                        skipped++;
                        continue;
                    }

                    // Apply backpressure management if configured
                    if (_backpressureManager != null)
                    {
                        bool acquired = await _backpressureManager.TryAcquireSlotAsync(hardToken).ConfigureAwait(false);
                        if (!acquired)
                            continue; // Item dropped according to backpressure strategy
                    }

                    await writer.WriteAsync(item, hardToken).ConfigureAwait(false);
                }
            }
        }
        catch (Exception ex)
        {
            producerError = ex;

            throw;
        }
        finally
        {
            // Completing with the error lets consumers observe the failure instead of a normal end.
            writer.TryComplete(producerError);
        }
    }

    /// <summary>
    /// Fast producer without backpressure checks or pause handling.
    /// </summary>
    private async Task ProduceFastAsync(ChannelWriter<TInput> writer, CancellationToken softToken, CancellationToken hardToken)
    {
        Exception? producerError = null;

        try
        {
            long skipped = 0;
            long skipCount = Options?.Skip ?? 0;

            if (_isAsyncSource && _asyncEnumerableSource is not null)
            {
                await foreach (var item in _asyncEnumerableSource.WithCancellation(hardToken).ConfigureAwait(false))
                {
                    if (softToken.IsCancellationRequested) break;

                    if (skipped < skipCount)
                    {
                        skipped++;
                        continue;
                    }

                    await writer.WriteAsync(item, hardToken).ConfigureAwait(false);
                }
            }
            else if (!_isAsyncSource && _enumerableSource is not null)
            {
                foreach (var item in _enumerableSource)
                {
                    if (softToken.IsCancellationRequested) break;
                    hardToken.ThrowIfCancellationRequested();

                    if (skipped < skipCount)
                    {
                        skipped++;
                        continue;
                    }

                    await writer.WriteAsync(item, hardToken).ConfigureAwait(false);
                }
            }
        }
        catch (Exception ex)
        {
            producerError = ex;
            throw;
        }
        finally
        {
            writer.TryComplete(producerError);
        }
    }

    private async Task ConsumeAsync(ChannelReader<TInput> reader, CancellationToken hardToken)
    {
        try
        {
            while (await reader.WaitToReadAsync(hardToken).ConfigureAwait(false))
            {
                while (reader.TryRead(out var item))
                {
                    hardToken.ThrowIfCancellationRequested();

                    await WaitIfPausedAsync(hardToken).ConfigureAwait(false);

                    try
                    {
                        await ProcessItemAsync(item, hardToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        // Release backpressure slot after processing
                        _backpressureManager?.ReleaseSlot();
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Expected during cancellation.
        }
    }

    /// <summary>
    /// Fast consumer without backpressure or pause handling.
    /// Optimized for maximum throughput.
    /// </summary>
    private async Task ConsumeFastAsync(ChannelReader<TInput> reader, CancellationToken hardToken)
    {
        try
        {
            while (await reader.WaitToReadAsync(hardToken).ConfigureAwait(false))
            {
                while (reader.TryRead(out var item))
                {
                    hardToken.ThrowIfCancellationRequested();
                    await ProcessItemFastAsync(item, hardToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Expected during cancellation.
        }
    }

    private async ValueTask ProcessItemAsync(TInput item, CancellationToken token)
    {
        var measureJobExecutionTime = Options?.MeasureJobExecutionTime == true;
        long startTimestamp = measureJobExecutionTime ? Stopwatch.GetTimestamp() : 0;

        try
        {
            // Retry policies, rate limits and circuit breakers come from ParallelizerBase.
            var result = await ExecuteWithRetryAsync(
                ct => _workFunction(item, ct),
                token,
                onRetrying: (ex, attempt) => OnJobRetrying(item, ex, attempt)).ConfigureAwait(false);
            TimeSpan executionTime = TimeSpan.Zero;

            if (measureJobExecutionTime)
            {
                executionTime = StopwatchUtils.GetElapsedTime(startTimestamp);
            }

            OnJobSucceeded(item, result, executionTime);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            OnJobFailed(item, ex);
        }
        finally
        {
            OnProgressChanged(0, 0, null);
        }
    }

    /// <summary>
    /// Fast item processing without retry, metrics, or events.
    /// </summary>
    private async ValueTask ProcessItemFastAsync(TInput item, CancellationToken token)
    {
        try
        {
            var result = await _workFunction(item, token).ConfigureAwait(false);
            OnJobSucceeded(item, result, TimeSpan.Zero);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            OnJobFailed(item, ex);
        }
    }

    #region Dispose
    /// <summary>
    /// Releases resources used by the StreamingParallelizer.
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _backpressureManager?.Dispose();
        }
        base.Dispose(disposing);
    }
    #endregion

    // --- Unsupported Queue Methods ---

    /// <inheritdoc/>
    public override void Enqueue(JobContainer<TInput, TOutput> job) =>
        throw new NotSupportedException(NotSupportedMessage);

    /// <inheritdoc/>
    public override Task EnqueueAsync(JobContainer<TInput, TOutput> job, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException(NotSupportedMessage);

    /// <inheritdoc/>
    public override void EnqueueRange(IEnumerable<JobContainer<TInput, TOutput>> jobs) =>
        throw new NotSupportedException(NotSupportedMessage);

    /// <inheritdoc/>
    public override Task EnqueueRangeAsync(IEnumerable<JobContainer<TInput, TOutput>> jobs, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException(NotSupportedMessage);
    #endregion
}