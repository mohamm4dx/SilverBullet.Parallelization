using System.Threading.Channels;

namespace SilverBullet.Parallelization;

/// <summary>
/// Provides a fluent API for building a parallel execution pipeline with multiple processing stages.
/// </summary>
/// <typeparam name="TOriginalInput">The original input type that entered the very first stage of the pipeline.</typeparam>
/// <typeparam name="TCurrentOutput">The output type of the current stage in the pipeline being built.</typeparam>
public sealed class PipelineBuilder<TOriginalInput, TCurrentOutput>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineBuilder{TOriginalInput, TCurrentOutput}"/> class.
    /// </summary>
    /// <param name="buildChain">A delegate that constructs the pipeline stages up to this point.</param>
    /// <param name="initialOptions">Optional configuration options provided to Create method.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="buildChain"/> is null.</exception>
    internal PipelineBuilder(
        Func<ChannelReader<TOriginalInput>, IPipelineContext<TOriginalInput>, (List<IPipelineStage>, ChannelReader<PipelineItem<TOriginalInput, TCurrentOutput>>)> buildChain,
        ParallelizerOptions? initialOptions = null)
    {
        _buildChain = buildChain ?? throw new ArgumentNullException(nameof(buildChain));
        _initialOptions = initialOptions;
    }
    #endregion

    #region Fields
    // Deferred factory that constructs the pipeline stages when Build() is called.
    private readonly Func<ChannelReader<TOriginalInput>, IPipelineContext<TOriginalInput>, (List<IPipelineStage> Stages, ChannelReader<PipelineItem<TOriginalInput, TCurrentOutput>> FinalReader)> _buildChain;
    private readonly ParallelizerOptions? _initialOptions;
    #endregion

    #region Methods
    /// <summary>
    /// Adds an intermediate transformation stage to the pipeline.
    /// </summary>
    /// <typeparam name="TNextOutput">The type of the data after this transformation step.</typeparam>
    /// <param name="transformFunc">The asynchronous function to apply to the current data.</param>
    /// <returns>A new <see cref="PipelineBuilder{TOriginalInput, TNextOutput}"/> representing the pipeline with this step added.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="transformFunc"/> is null.</exception>
    public PipelineBuilder<TOriginalInput, TNextOutput> AddStep<TNextOutput>(
        Func<TCurrentOutput, Task<TNextOutput>> transformFunc)
    {
        if (transformFunc == null) throw new ArgumentNullException(nameof(transformFunc));

        return new PipelineBuilder<TOriginalInput, TNextOutput>((initialReader, context) =>
        {
            var (stages, previousReader) = _buildChain(initialReader, context);

            // Falls back to the processor count when no positive degree of parallelism is configured.
            int dop = context.Options?.MaxDegreeOfParallelism > 0
                ? context.Options.MaxDegreeOfParallelism
                : Environment.ProcessorCount;

            // Use StageBufferCapacity if specified, otherwise default to dop * 2
            var pipelineOptions = context.Options as PipelineParallelizerOptions;
            int channelCapacity = pipelineOptions?.StageBufferCapacity ?? (dop * 2);

            // Bounded capacity gives backpressure between stages.
            var channel = Channel.CreateBounded<PipelineItem<TOriginalInput, TNextOutput>>(
                new BoundedChannelOptions(channelCapacity)
                {
                    FullMode = BoundedChannelFullMode.Wait
                });

            // Generate stage name based on the number of existing stages (excluding EntryTransformStage)
            int transformStageIndex = stages.Count; // 1 for first AddStep, 2 for second, etc.
            string stageName = $"{PipelineStageNames.TransformPrefix}{transformStageIndex}";

            var stage = new TransformStage<TOriginalInput, TCurrentOutput, TNextOutput>(
                previousReader,
                channel.Writer,
                transformFunc,
                context,
                stageName);

            stages.Add(stage);

            return (stages, channel.Reader);
        }, _initialOptions);
    }

    /// <summary>
    /// Completes the pipeline with a final terminal action and creates the executable parallelizer.
    /// </summary>
    /// <param name="items">The source collection of items to be processed by the pipeline.</param>
    /// <param name="finalAction">The asynchronous terminal action to execute on the final transformed data.</param>
    /// <returns>An instance of <see cref="PipelineParallelizer{TOriginalInput, TCurrentOutput}"/> ready to be executed.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="items"/> or <paramref name="finalAction"/> is null.</exception>
    public PipelineParallelizer<TOriginalInput, TCurrentOutput> Build(
        IEnumerable<TOriginalInput> items,
        Func<TCurrentOutput, Task> finalAction)
    {
        return Build(items, finalAction, options: _initialOptions);
    }

    /// <summary>
    /// Completes the pipeline with a final terminal action and creates the executable parallelizer.
    /// </summary>
    /// <param name="items">The source collection of items to be processed by the pipeline.</param>
    /// <param name="finalAction">The asynchronous terminal action to execute on the final transformed data.</param>
    /// <param name="options">Optional configuration options for the parallelizer.</param>
    /// <returns>An instance of <see cref="PipelineParallelizer{TOriginalInput, TCurrentOutput}"/> ready to be executed.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="items"/> or <paramref name="finalAction"/> is null.</exception>
    public PipelineParallelizer<TOriginalInput, TCurrentOutput> Build(
        IEnumerable<TOriginalInput> items,
        Func<TCurrentOutput, Task> finalAction,
        ParallelizerOptions? options)
    {
        if (items == null) throw new ArgumentNullException(nameof(items));
        if (finalAction == null) throw new ArgumentNullException(nameof(finalAction));

        Func<ChannelReader<TOriginalInput>, IPipelineContext<TOriginalInput>, List<IPipelineStage>> buildPipeline = (initialReader, context) =>
        {
            var (stages, finalReader) = _buildChain(initialReader, context);

            var finalStage = new ActionStage<TOriginalInput, TCurrentOutput>(
                finalReader,
                finalAction,
                context);

            stages.Add(finalStage);

            return stages;
        };

        return new PipelineParallelizer<TOriginalInput, TCurrentOutput>(items, buildPipeline, options);
    }
    #endregion
}