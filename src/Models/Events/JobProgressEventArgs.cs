namespace SilverBullet.Parallelization;

/// <summary>
/// Provides data for the <see cref="ParallelizerBase{TInput, TOutput}.OnProgressChanged"/> event.
/// Contains real-time information about the execution progress of the parallel engine.
/// </summary>
public sealed class JobProgressEventArgs : EventArgs
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="JobProgressEventArgs"/> class.
    /// </summary>
    /// <param name="success">The number of successfully processed jobs.</param>
    /// <param name="fail">The number of failed jobs.</param>
    /// <param name="expectedTotal">The total expected jobs, or <see langword="null"/> if unbounded.</param>
    public JobProgressEventArgs(int success, int fail, int? expectedTotal)
    {
        SuccessfulJobs = success;
        FailedJobs = fail;
        ExpectedTotalJobs = expectedTotal;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the total number of jobs that have been processed successfully so far.
    /// </summary>
    public int SuccessfulJobs { get; }

    /// <summary>
    /// Gets the total number of jobs that have failed during processing.
    /// </summary>
    public int FailedJobs { get; }

    /// <summary>
    /// Gets the total number of jobs processed (both successful and failed).
    /// </summary>
    public int TotalProcessed => SuccessfulJobs + FailedJobs;

    /// <summary>
    /// Gets the expected total number of jobs. 
    /// Returns <see langword="null"/> for unbounded streams (Streaming/Pipeline) where the total count is unknown.
    /// </summary>
    public int? ExpectedTotalJobs { get; }

    /// <summary>
    /// Gets the completion percentage if <see cref="ExpectedTotalJobs"/> is known and greater than zero.
    /// Returns <see langword="null"/> if the total number of jobs is unknown or unbounded.
    /// </summary>
    public double? Percentage => ExpectedTotalJobs.HasValue && ExpectedTotalJobs.Value > 0
        ? Math.Round((double)TotalProcessed / ExpectedTotalJobs.Value * 100, 2)
        : null;
    #endregion
}