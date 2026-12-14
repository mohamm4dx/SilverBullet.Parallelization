using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// Provides factory methods for initializing and building a multi-stage parallel execution pipeline.
/// This serves as the main entry point for constructing pipeline topologies.
/// </summary>
public static class PipelineFactory
{
    #region Methods
    /// <summary>
    /// Starts building a new parallel processing pipeline by defining the initial transformation stage.
    /// </summary>
    /// <typeparam name="TInput">The type of the raw input items entering the pipeline.</typeparam>
    /// <typeparam name="TOutput">The type of the output results produced by this initial transformation stage.</typeparam>
    /// <param name="transformFunc">The asynchronous function responsible for processing the input item and returning an output.</param>
    /// <param name="options">Configuration options for this pipeline stage (e.g., parallelism limits, retry policies). If null, default options will be used.</param>
    /// <returns>A <see cref="PipelineBuilder{TInput, TOutput}"/> instance used to fluently chain additional stages to the pipeline.</returns>
    /// <exception cref="ArgumentNullException">Thrown when the <paramref name="transformFunc"/> is null.</exception>
    public static PipelineBuilder<TInput, TOutput> Create<TInput, TOutput>(
        Func<TInput, Task<TOutput>> transformFunc,
        ParallelizerOptions? options = null)
    {
        if (transformFunc == null) throw new ArgumentNullException(nameof(transformFunc));

        options ??= new PipelineParallelizerOptions();

        // If MaxDegreeOfParallelism is 0 or negative, fall back to Environment.ProcessorCount.
        int effectiveParallelism = options.MaxDegreeOfParallelism > 0
            ? options.MaxDegreeOfParallelism
            : Environment.ProcessorCount;

        int channelCapacity = effectiveParallelism * 2;

        return new PipelineBuilder<TInput, TOutput>((initialReader, context) =>
        {
            // BoundedChannelFullMode.Wait applies backpressure: this stage pauses when the next stage is slower.
            var channelOptions = new BoundedChannelOptions(channelCapacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleWriter = false, // Multiple concurrent workers in this stage write to the channel
                SingleReader = false  // Multiple concurrent workers in the next stage read from the channel
            };

            var channel = Channel.CreateBounded<PipelineItem<TInput, TOutput>>(channelOptions);

            var stage = new EntryTransformStage<TInput, TOutput>(
                initialReader,
                channel.Writer,
                transformFunc,
                context);

            return (new List<IPipelineStage> { stage }, channel.Reader);
        }, options); // Pass options to PipelineBuilder
    }
    #endregion
}