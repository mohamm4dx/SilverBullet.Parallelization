namespace SilverBullet.Parallelization;

/// <summary>
/// Defines constant stage names used throughout the pipeline infrastructure for metrics tracking and diagnostics.
/// </summary>
internal static class PipelineStageNames
{
    #region Constants
    /// <summary>
    /// The name of the entry transformation stage that processes raw input items.
    /// </summary>
    public const string EntryTransform = "EntryTransformStage";

    /// <summary>
    /// The name of the final action stage that executes terminal operations.
    /// </summary>
    public const string Action = "ActionStage";

    /// <summary>
    /// The base name prefix for intermediate transformation stages.
    /// Individual stages are numbered as "TransformStage_1", "TransformStage_2", etc.
    /// </summary>
    public const string TransformPrefix = "TransformStage_";
    #endregion
}