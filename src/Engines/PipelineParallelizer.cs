using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// Executes a multi-stage data processing pipeline in parallel using channels.
/// </summary>
/// <typeparam name="TInput">The type of the initial input data.</typeparam>
/// <typeparam name="TOutput">The type of the data entering the final pipeline stage.</typeparam>
public sealed class PipelineParallelizer<TInput, TOutput> : ParallelizerBase<TInput, TOutput>, IPipelineContext<TInput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineParallelizer{TInput,TOutput}"/> class.
    /// </summary>
    /// <param name="items">The collection of input items to be processed by the pipeline.</param>
    /// <param name="buildPipeline">A factory that constructs the pipeline stages, using the provided initial channel reader and pipeline context.</param>
    /// <param name="options">Configuration options for controlling the behavior of the parallel execution engine.</param>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="items"/> or <paramref name="buildPipeline"/> is <c>null</c>.</exception>
    public PipelineParallelizer(
        IEnumerable<TInput> items,
        Func<ChannelReader<TInput>, IPipelineContext<TInput>, List<IPipelineStage>> buildPipeline,
        ParallelizerOptions? options = null)
        : base(options)
    {
        if (items is null)
            throw new ArgumentNullException(nameof(items));

        if (buildPipeline is null)
            throw new ArgumentNullException(nameof(buildPipeline));

        _items = items;
        _buildPipeline = buildPipeline;

        // Avoid consuming forward-only sequences when the count is known without enumeration.
        if (_items.TryGetCountSafely(out var count))
            Metrics.AddTotalCount(count);
        else
            // Warning: for a forward-only stream this enumerates the whole sequence.
            Metrics.AddTotalCount(_items.LongCount());
    }
    #endregion

    #region Constants
    private const string NotSupportedMessage =
        "PipelineParallelizer does not support adding individual JobContainers. It processes a predefined collection through pipeline stages.";
    #endregion

    #region Fields
    private readonly IEnumerable<TInput> _items;
    private readonly Func<ChannelReader<TInput>, IPipelineContext<TInput>, List<IPipelineStage>> _buildPipeline;
    private Dictionary<string, StageMetricsCollector>? _stageMetricsCollectors;
    #endregion

    #region Events
    /// <summary>
    /// Occurs when an item successfully passes through an intermediate stage of the pipeline.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Useful for granular tracking, telemetry, or logging of individual items as they move between stages
    /// before reaching the final action block.
    /// </para>
    /// <para>
    /// This event fires for each item at each intermediate stage (EntryTransform, TransformStage_N),
    /// but NOT for the final ActionStage. Use this for real-time progress monitoring in UI/Console applications.
    /// </para>
    /// </remarks>
    /// <example>
    /// <code>
    /// using var pipeline = PipelineFactory.Create&lt;int, string&gt;(x => Task.FromResult(x.ToString()))
    ///     .Build(new[] { 1, 2 }, _ => Task.CompletedTask);
    /// 
    /// pipeline.ItemPassedStage += (sender, e) =>
    /// {
    ///     Console.WriteLine($"Item {e.Item} passed {e.StageName}");
    /// };
    /// 
    /// await pipeline.StartAsync();
    /// </code>
    /// </example>
    public event EventHandler<StageCompletedEventArgs<TInput>>? ItemPassedStage;
    #endregion

    #region Methods
    // --- IPipelineContext Implementation ---

    /// <inheritdoc/>
    Task<TResult> IPipelineContext<TInput>.ExecuteWithRetryAsync<TResult>(Func<CancellationToken, Task<TResult>> operation, CancellationToken cancellationToken) =>
        base.ExecuteWithRetryAsync(operation, cancellationToken);

    /// <inheritdoc/>
    Task IPipelineContext<TInput>.ExecuteWithRetryAsync(Func<CancellationToken, Task> operation, CancellationToken cancellationToken) =>
        base.ExecuteWithRetryAsync(operation, cancellationToken);

    /// <inheritdoc/>
    public Task WaitIfPausedAsync(CancellationToken cancellationToken) =>
        base.WaitIfPausedAsync(cancellationToken);

    /// <inheritdoc/>
    void IPipelineContext<TInput>.OnJobSucceeded(TInput item, object? result, TimeSpan executionTime)
    {
        TOutput output = result is TOutput o ? o : default!;

        base.OnJobSucceeded(item, output, executionTime);
    }

    /// <inheritdoc/>
    void IPipelineContext<TInput>.OnJobFailed(TInput input, Exception ex) =>
        base.OnJobFailed(input, ex);

    /// <inheritdoc/>
    StageMetricsCollector? IPipelineContext<TInput>.GetStageMetricsCollector(string stageName)
    {
        if (_stageMetricsCollectors is null || !_stageMetricsCollectors.TryGetValue(stageName, out var collector))
            return null;

        return collector;
    }

    /// <summary>
    /// Raises the <see cref="ItemPassedStage"/> event, indicating that an item has successfully
    /// completed processing within a specific pipeline stage.
    /// </summary>
    /// <param name="stageName">The name or identifier of the pipeline stage (e.g., "EntryTransformStage").</param>
    /// <param name="item">The original input item that passed the stage.</param>
    public void OnItemPassedStage(string stageName, TInput item) =>
        ItemPassedStage?.Invoke(this, new StageCompletedEventArgs<TInput>(stageName, item));

    // --- Not Supported Overrides ---

    /// <inheritdoc />
    public override void Enqueue(JobContainer<TInput, TOutput> job) =>
        throw new NotSupportedException(NotSupportedMessage);

    /// <inheritdoc />
    public override Task EnqueueAsync(JobContainer<TInput, TOutput> job, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException(NotSupportedMessage);

    /// <inheritdoc />
    public override void EnqueueRange(IEnumerable<JobContainer<TInput, TOutput>> jobs) =>
        throw new NotSupportedException(NotSupportedMessage);

    /// <inheritdoc />
    public override Task EnqueueRangeAsync(IEnumerable<JobContainer<TInput, TOutput>> jobs, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException(NotSupportedMessage);

    // --- Stage Metrics Registration ---

    /// <summary>
    /// Registers per-stage metrics collectors for tracking stage performance.
    /// </summary>
    /// <param name="stages">The list of pipeline stages.</param>
    /// <remarks>
    /// <para>
    /// This method creates a <see cref="StageMetricsCollector"/> for each stage when 
    /// <see cref="PipelineParallelizerOptions.EnableStageMetrics"/> is enabled.
    /// </para>
    /// <para>
    /// Stage metrics can be retrieved via <see cref="GetStageMetrics(string)"/> or 
    /// <see cref="GetAllStageMetrics"/> for real-time monitoring and UI/Console display.
    /// </para>
    /// <para>
    /// Additionally, this method auto-registers stage metrics in <see cref="ParallelizerBase{TInput,TOutput}.OptionalMetrics"/>
    /// for access via the optional metrics API with <see cref="MetricCategory.Performance"/> category.
    /// </para>
    /// </remarks>
    private void RegisterStageMetrics(List<IPipelineStage> stages)
    {
        // Dictionary already initialized before building stages
        if (_stageMetricsCollectors is null)
            return;

        for (int i = 0; i < stages.Count; i++)
        {
            string stageName = i switch
            {
                0 => PipelineStageNames.EntryTransform,
                _ => $"{PipelineStageNames.TransformPrefix}{i}"
            };

            if (i == stages.Count - 1)
                stageName = PipelineStageNames.Action;

            var collector = new StageMetricsCollector(stageName);
            _stageMetricsCollectors[stageName] = collector;

            // Auto-register stage metrics in OptionalMetrics for unified access
            RegisterCollectorMetrics(stageName, collector);
        }
    }

    /// <summary>
    /// Registers individual stage metrics in the optional metrics registry.
    /// </summary>
    /// <param name="stageName">The name of the stage.</param>
    /// <param name="collector">The metrics collector for the stage.</param>
    /// <remarks>
    /// <para>
    /// This method registers the following metrics for each stage:
    /// <list type="bullet">
    /// <item><description>Stage.{StageName}.ItemsProcessed - Total items successfully processed</description></item>
    /// <item><description>Stage.{StageName}.ItemsFailed - Total items that failed</description></item>
    /// <item><description>Stage.{StageName}.SuccessRate - Success rate percentage (0-100)</description></item>
    /// <item><description>Stage.{StageName}.AverageLatencyMs - Average processing latency in milliseconds</description></item>
    /// <item><description>Stage.{StageName}.QueueDepth - Current queue depth/backlog</description></item>
    /// </list>
    /// </para>
    /// <para>
    /// All stage metrics are registered with <see cref="MetricCategory.Performance"/> category.
    /// </para>
    /// </remarks>
    private void RegisterCollectorMetrics(string stageName, StageMetricsCollector collector)
    {
        OptionalMetrics.RegisterMetric(
            $"Stage.{stageName}.ItemsProcessed",
            () => collector.ItemsProcessed,
            MetricCategory.Performance,
            description: $"Total items successfully processed by {stageName} stage");

        OptionalMetrics.RegisterMetric(
            $"Stage.{stageName}.ItemsFailed",
            () => collector.ItemsFailed,
            MetricCategory.Performance,
            description: $"Total items that failed in {stageName} stage");

        OptionalMetrics.RegisterMetric(
            $"Stage.{stageName}.SuccessRate",
            () => collector.GetSnapshot().SuccessRate,
            MetricCategory.Performance,
            description: $"Success rate percentage for {stageName} stage",
            unit: "%");

        OptionalMetrics.RegisterMetric(
            $"Stage.{stageName}.AverageLatencyMs",
            () => collector.AverageLatencyMs,
            MetricCategory.Performance,
            description: $"Average processing latency for {stageName} stage",
            unit: "ms");

        OptionalMetrics.RegisterMetric(
            $"Stage.{stageName}.QueueDepth",
            () => collector.QueueDepth,
            MetricCategory.Performance,
            description: $"Current queue depth/backlog for {stageName} stage");
    }

    /// <summary>
    /// Gets a snapshot of metrics for a specific stage.
    /// </summary>
    /// <param name="stageName">The name of the stage (e.g., "EntryTransformStage", "TransformStage_1", "ActionStage").</param>
    /// <returns>A snapshot of the stage's metrics, or null if the stage was not found or metrics are disabled.</returns>
    /// <remarks>
    /// This method is useful for displaying stage-specific performance data in UI/Console applications.
    /// Use the stage names returned by <see cref="GetAllStageMetrics"/>.
    /// </remarks>
    /// <example>
    /// <code>
    /// using var pipeline = PipelineFactory.Create&lt;int, string&gt;(x => Task.FromResult(x.ToString()),
    ///     new PipelineParallelizerOptions { EnableStageMetrics = true })
    ///     .Build(new[] { 1, 2 }, _ => Task.CompletedTask);
    /// await pipeline.StartAsync();
    /// var entryMetrics = pipeline.GetStageMetrics("EntryTransformStage");
    /// if (entryMetrics != null)
    /// {
    ///     Console.WriteLine($"Success Rate: {entryMetrics.SuccessRate:F2}%");
    ///     Console.WriteLine($"Avg Latency: {entryMetrics.AverageLatencyMs:F2}ms");
    ///     Console.WriteLine($"Items Processed: {entryMetrics.ItemsProcessed}");
    /// }
    /// </code>
    /// </example>
    public StageMetricsSnapshot? GetStageMetrics(string stageName)
    {
        if (_stageMetricsCollectors is null || !_stageMetricsCollectors.TryGetValue(stageName, out var collector))
            return null;

        return collector.GetSnapshot();
    }

    /// <summary>
    /// Gets snapshots of metrics for all stages.
    /// </summary>
    /// <returns>A dictionary mapping stage names to their metrics snapshots. Only includes stages that have processed at least one item.</returns>
    /// <remarks>
    /// <para>
    /// This method filters out stages with zero activity (no items processed or failed).
    /// Perfect for displaying a summary of all pipeline stages in monitoring dashboards.
    /// </para>
    /// <para>
    /// Returns an empty dictionary if metrics are disabled or no stages have processed items yet.
    /// </para>
    /// </remarks>
    /// <example>
    /// <code>
    /// using var pipeline = PipelineFactory.Create&lt;int, string&gt;(x => Task.FromResult(x.ToString()),
    ///     new PipelineParallelizerOptions { EnableStageMetrics = true })
    ///     .Build(new[] { 1, 2 }, _ => Task.CompletedTask);
    /// await pipeline.StartAsync();
    /// var allMetrics = pipeline.GetAllStageMetrics();
    /// foreach (var (stageName, metrics) in allMetrics)
    /// {
    ///     Console.WriteLine($"{stageName}:");
    ///     Console.WriteLine($"  Processed: {metrics.ItemsProcessed}");
    ///     Console.WriteLine($"  Failed: {metrics.ItemsFailed}");
    ///     Console.WriteLine($"  Success Rate: {metrics.SuccessRate:F2}%");
    ///     Console.WriteLine($"  Avg Latency: {metrics.AverageLatencyMs:F2}ms");
    /// }
    /// </code>
    /// </example>
    public IReadOnlyDictionary<string, StageMetricsSnapshot> GetAllStageMetrics()
    {
        if (_stageMetricsCollectors is null)
            return new Dictionary<string, StageMetricsSnapshot>(0);

        var result = new Dictionary<string, StageMetricsSnapshot>(_stageMetricsCollectors.Count, StringComparer.Ordinal);
        foreach (var kvp in _stageMetricsCollectors)
        {
            var snapshot = kvp.Value.GetSnapshot();
            // Only include stages that have processed at least one item
            if (snapshot.ItemsProcessed > 0 || snapshot.ItemsFailed > 0)
                result[kvp.Key] = snapshot;
        }

        return result;
    }

    // --- Core Overrides ---

    /// <summary>
    /// Core execution logic that runs the entire pipeline.
    /// </summary>
    /// <inheritdoc/>
    protected override async Task ExecuteCoreAsync(CancellationToken hardToken, CancellationToken softToken)
    {
        var pipelineOptions = Options as PipelineParallelizerOptions;
        int bufferCapacity = pipelineOptions?.StageBufferCapacity ?? (State.MaxDegreeOfParallelism * 2);

        var inputChannel = Channel.CreateBounded<TInput>(
            new BoundedChannelOptions(bufferCapacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleWriter = true, // Exactly one producer task (created below).
                SingleReader = false // The first stage may run multiple workers.
            });

        // Initialize stage metrics collectors dictionary BEFORE building stages
        // so stages can access it in their constructors
        if (pipelineOptions?.EnableStageMetrics == true)
            _stageMetricsCollectors = new Dictionary<string, StageMetricsCollector>(StringComparer.Ordinal);

        // Build the pipeline stages first
        var stages = _buildPipeline(inputChannel.Reader, this);

        if (stages is null || stages.Count == 0)
            throw new InvalidOperationException("The pipeline must contain at least one stage.");

        // Register stage metrics collectors AFTER stages are built, so we know exactly how many stages exist
        if (pipelineOptions?.EnableStageMetrics == true)
            RegisterStageMetrics(stages);

        // Determine which cancellation token to use based on graceful shutdown setting
        bool allowGraceful = pipelineOptions?.AllowGracefulStageShutdown ?? true;
        var stageToken = allowGraceful ? softToken : hardToken;

        var tasks = stages.Select(s => s.RunAsync(stageToken)).ToList();

        // The producer feeds the original items into the first channel.
        var producerTask = Task.Run(async () =>
        {
            Exception? producerError = null;

            try
            {
                using var enumerator = _items.GetEnumerator();

                long skipped = 0;

                while (skipped < Options.Skip && enumerator.MoveNext())
                    skipped++;

                while (enumerator.MoveNext())
                {
                    softToken.ThrowIfCancellationRequested();

                    // Honor pause so the channel is not overfilled.
                    await WaitIfPausedAsync(softToken).ConfigureAwait(false);

                    await inputChannel.Writer.WriteAsync(enumerator.Current, softToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                // Expected when stopping or aborting.
            }
            catch (Exception ex)
            {
                producerError = ex;

                throw;
            }
            finally
            {
                // Always complete the writer so downstream stages can finish.
                // On failure, pass the error so downstream stages fail immediately.
                inputChannel.Writer.Complete(producerError);
            }
        }, hardToken);

        tasks.Add(producerTask);

        // Handle stage failures based on ContinueOnStageFailure option
        bool continueOnFailure = pipelineOptions?.ContinueOnStageFailure ?? false;

        if (continueOnFailure)
        {
            // Wait for all tasks but don't propagate exceptions immediately
            var completedTasks = await Task.WhenAll(tasks.Select(t => t.ContinueWith(x => x, TaskContinuationOptions.None))).ConfigureAwait(false);

            // Check if any task faulted and log but continue
            var faultedTasks = completedTasks.Where(t => t.IsFaulted).ToList();
            if (faultedTasks.Any())
            {
                // Aggregate all exceptions but only throw if producer failed (critical failure)
                var exceptions = faultedTasks.SelectMany(t => t.Exception?.InnerExceptions ?? Enumerable.Empty<Exception>()).ToList();

                if (producerTask.IsFaulted)
                    throw new AggregateException("Pipeline producer failed.", exceptions);

                // Stage failures are logged but pipeline continues
                // Note: Individual item failures are already tracked via OnJobFailed
            }
        }
        else
        {
            // Any faulted task propagates here and faults the engine state.
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
    }
    #endregion
}