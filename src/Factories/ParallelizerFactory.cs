using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// A factory class that creates configured instances of parallel execution engines based on the desired architecture.
/// </summary>
public static class ParallelizerFactory
{
    #region Methods
    /// <summary>
    /// Creates a Batch parallelizer designed for processing a predefined, bounded collection of items.
    /// </summary>
    /// <typeparam name="TInput">The type of the input items to be processed.</typeparam>
    /// <typeparam name="TOutput">The type of the output results generated after processing.</typeparam>
    /// <param name="options">Configuration options for the parallelizer. If null, default options will be used.</param>
    /// <returns>A configured instance of <see cref="BatchParallelizer{TInput, TOutput}"/>.</returns>
    public static BatchParallelizer<TInput, TOutput> CreateBatch<TInput, TOutput>(
        BatchParallelizerOptions? options = null)
    {
        options ??= new BatchParallelizerOptions();

        return new BatchParallelizer<TInput, TOutput>(options)
        {
            ExecutionMode = options.ExecutionMode,
            MinDegreeOfParallelism = options.MinDegreeOfParallelism
        };
    }

    /// <summary>
    /// Creates a Channel parallelizer designed for real-time streaming and processing unbounded inputs.
    /// </summary>
    /// <typeparam name="TInput">The type of the input items received from the stream.</typeparam>
    /// <typeparam name="TOutput">The type of the output results generated after processing.</typeparam>
    /// <param name="options">Configuration options for the parallelizer. If null, default options will be used.</param>
    /// <returns>A configured instance of <see cref="ChannelParallelizer{TInput, TOutput}"/>.</returns>
    public static ChannelParallelizer<TInput, TOutput> CreateChannel<TInput, TOutput>(
        ChannelParallelizerOptions? options = null)
    {
        options ??= new ChannelParallelizerOptions();

        return new ChannelParallelizer<TInput, TOutput>(options, options.Capacity);
    }

    /// <summary>
    /// Creates a Pipeline parallelizer to execute a multi-stage data processing workflow.
    /// </summary>
    /// <typeparam name="TInput">The type of the original input items entering the first stage of the pipeline.</typeparam>
    /// <typeparam name="TOutput">The type of the final output results produced by the last stage of the pipeline.</typeparam>
    /// <param name="items">The initial collection of items entering the pipeline.</param>
    /// <param name="buildPipeline">A factory function that links the various pipeline stages together using channels.</param>
    /// <param name="options">Configuration options for the parallelizer. If null, default options will be used.</param>
    /// <returns>A configured instance of <see cref="PipelineParallelizer{TInput, TOutput}"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when either <paramref name="items"/> or <paramref name="buildPipeline"/> is null.</exception>
    public static PipelineParallelizer<TInput, TOutput> CreatePipeline<TInput, TOutput>(
        IEnumerable<TInput> items,
        Func<ChannelReader<TInput>, IPipelineContext<TInput>, List<IPipelineStage>> buildPipeline,
        PipelineParallelizerOptions? options = null)
    {
        if (items == null) throw new ArgumentNullException(nameof(items));
        if (buildPipeline == null) throw new ArgumentNullException(nameof(buildPipeline));

        options ??= new PipelineParallelizerOptions();

        return new PipelineParallelizer<TInput, TOutput>(items, buildPipeline, options);
    }

    /// <summary>
    /// Creates a Streaming parallelizer designed for processing IAsyncEnumerable streams with backpressure support.
    /// </summary>
    /// <typeparam name="TInput">The type of the input items received from the stream.</typeparam>
    /// <typeparam name="TOutput">The type of the output results generated after processing.</typeparam>
    /// <param name="stream">The async enumerable stream to process.</param>
    /// <param name="workFunction">The asynchronous delegate representing the workload to execute for each item.</param>
    /// <param name="options">Configuration options for the parallelizer. If null, default options will be used.</param>
    /// <returns>A configured instance of <see cref="StreamingParallelizer{TInput, TOutput}"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="stream"/> or <paramref name="workFunction"/> is null.</exception>
    public static StreamingParallelizer<TInput, TOutput> CreateStreaming<TInput, TOutput>(
        IAsyncEnumerable<TInput> stream,
        Func<TInput, CancellationToken, Task<TOutput>> workFunction,
        StreamingParallelizerOptions? options = null)
    {
        if (stream == null) throw new ArgumentNullException(nameof(stream));
        if (workFunction == null) throw new ArgumentNullException(nameof(workFunction));

        options ??= new StreamingParallelizerOptions();

        return new StreamingParallelizer<TInput, TOutput>(stream, workFunction, options);
    }

    /// <summary>
    /// Creates a Priority parallelizer designed for processing jobs based on dynamic priority levels.
    /// </summary>
    /// <typeparam name="TInput">The type of the input items to be processed.</typeparam>
    /// <typeparam name="TOutput">The type of the output results generated after processing.</typeparam>
    /// <param name="options">Configuration options for the parallelizer. If null, default options will be used.</param>
    /// <returns>A configured instance of <see cref="PriorityParallelizer{TInput, TOutput}"/>.</returns>
    public static PriorityParallelizer<TInput, TOutput> CreatePriority<TInput, TOutput>(
        PriorityParallelizerOptions? options = null)
    {
        options ??= new PriorityParallelizerOptions();

        return new PriorityParallelizer<TInput, TOutput>(options, options.Priority);
    }
    #endregion
}