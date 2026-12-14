namespace SilverBullet.Parallelization;

/// <summary>
/// Holds data throughout the pipeline, preserving the original input for error reporting
/// and tracking, while carrying the current value from one stage to the next.
/// </summary>
/// <typeparam name="TOriginal">The type of the original input to the entire pipeline.</typeparam>
/// <typeparam name="TCurrent">The type of the current value being processed at a specific pipeline stage.</typeparam>
public readonly struct PipelineItem<TOriginal, TCurrent>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineItem{TOriginal, TCurrent}"/> struct.
    /// </summary>
    /// <param name="originalInput">The original input value.</param>
    /// <param name="currentValue">The current processed value.</param>
    public PipelineItem(TOriginal originalInput, TCurrent currentValue)
    {
        Input = originalInput;
        CurrentValue = currentValue;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the original input value that was initially provided to the pipeline.
    /// This is useful for logging, error reporting, and final result correlation.
    /// May be default(TOriginal) if <see cref="PipelineParallelizerOptions.PreserveOriginalInput"/> is false.
    /// </summary>
    public TOriginal Input { get; }

    /// <summary>
    /// Gets the current processed value as it moves from one stage to the next.
    /// The type of this value may change between stages.
    /// </summary>
    public TCurrent CurrentValue { get; }
    #endregion

    #region Methods
    // --- Factory ---
    /// <summary>
    /// Creates a new <see cref="PipelineItem{TOriginal, TCurrent}"/> without preserving the original input.
    /// Used when <see cref="PipelineParallelizerOptions.PreserveOriginalInput"/> is false to reduce memory overhead.
    /// </summary>
    /// <param name="currentValue">The current processed value.</param>
    /// <returns>A pipeline item with default original input.</returns>
    public static PipelineItem<TOriginal, TCurrent> WithoutOriginal(TCurrent currentValue) 
        => new PipelineItem<TOriginal, TCurrent>(default!, currentValue);
    #endregion
}