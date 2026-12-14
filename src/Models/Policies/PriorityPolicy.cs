namespace SilverBullet.Parallelization;

/// <summary>
/// Configuration policy for priority-based job scheduling.
/// Supports priority levels 0-10, starvation prevention, and fair scheduling.
/// </summary>
public sealed class PriorityPolicy
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="PriorityPolicy"/> class with default settings.
    /// </summary>
    public PriorityPolicy()
    {
        MinPriority = 0;
        MaxPriority = 10;
        DefaultPriority = 5;
        StarvationPreventionEnabled = true;
        StarvationThreshold = TimeSpan.FromSeconds(30);
        PriorityBoostInterval = TimeSpan.FromSeconds(10);
        PriorityBoostAmount = 1;
        FairSchedulingEnabled = true;
        MaxLowPriorityWaitTime = TimeSpan.FromMinutes(5);
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets or sets the minimum priority level (default: 0).
    /// </summary>
    public int MinPriority { get; set; }

    /// <summary>
    /// Gets or sets the maximum priority level (default: 10).
    /// </summary>
    public int MaxPriority { get; set; }

    /// <summary>
    /// Gets or sets the default priority for jobs without explicit priority (default: 5).
    /// </summary>
    public int DefaultPriority { get; set; }

    /// <summary>
    /// Gets or sets whether starvation prevention is enabled (default: true).
    /// When enabled, low-priority jobs waiting too long get priority boost.
    /// </summary>
    public bool StarvationPreventionEnabled { get; set; }

    /// <summary>
    /// Gets or sets the threshold after which starvation prevention kicks in (default: 30 seconds).
    /// Jobs waiting longer than this threshold receive priority boosts.
    /// </summary>
    public TimeSpan StarvationThreshold { get; set; }

    /// <summary>
    /// Gets or sets the interval at which waiting jobs receive priority boosts (default: 10 seconds).
    /// </summary>
    public TimeSpan PriorityBoostInterval { get; set; }

    /// <summary>
    /// Gets or sets the amount by which priority is boosted each interval (default: 1).
    /// </summary>
    public int PriorityBoostAmount { get; set; }

    /// <summary>
    /// Gets or sets whether fair scheduling is enabled (default: true).
    /// When enabled, ensures low-priority jobs eventually execute even under constant high-priority load.
    /// </summary>
    public bool FairSchedulingEnabled { get; set; }

    /// <summary>
    /// Gets or sets the maximum time a low-priority job can wait before forced execution (default: 5 minutes).
    /// Only applies when FairSchedulingEnabled is true.
    /// </summary>
    public TimeSpan MaxLowPriorityWaitTime { get; set; }
    #endregion

    #region Methods
    /// <summary>
    /// Creates a strict priority policy where high-priority jobs always execute first.
    /// Starvation prevention is disabled.
    /// </summary>
    /// <returns>A configured <see cref="PriorityPolicy"/> instance.</returns>
    public static PriorityPolicy CreateStrict()
    {
        return new PriorityPolicy
        {
            StarvationPreventionEnabled = false,
            FairSchedulingEnabled = false
        };
    }

    /// <summary>
    /// Creates a balanced priority policy with starvation prevention and fair scheduling.
    /// </summary>
    /// <returns>A configured <see cref="PriorityPolicy"/> instance.</returns>
    public static PriorityPolicy CreateBalanced()
    {
        return new PriorityPolicy(); // Default settings are already balanced
    }

    /// <summary>
    /// Creates a fair priority policy with aggressive starvation prevention.
    /// </summary>
    /// <returns>A configured <see cref="PriorityPolicy"/> instance.</returns>
    public static PriorityPolicy CreateFair()
    {
        return new PriorityPolicy
        {
            StarvationPreventionEnabled = true,
            StarvationThreshold = TimeSpan.FromSeconds(15),
            PriorityBoostInterval = TimeSpan.FromSeconds(5),
            PriorityBoostAmount = 2,
            FairSchedulingEnabled = true,
            MaxLowPriorityWaitTime = TimeSpan.FromMinutes(2)
        };
    }

    /// <summary>
    /// Validates the policy configuration.
    /// </summary>
    /// <exception cref="ArgumentException">Thrown when configuration is invalid.</exception>
    public void Validate()
    {
        if (MinPriority < 0)
            throw new ArgumentException("MinPriority cannot be negative.", nameof(MinPriority));

        if (MaxPriority < MinPriority)
            throw new ArgumentException("MaxPriority must be greater than or equal to MinPriority.", nameof(MaxPriority));

        if (DefaultPriority < MinPriority || DefaultPriority > MaxPriority)
            throw new ArgumentException($"DefaultPriority must be between {MinPriority} and {MaxPriority}.", nameof(DefaultPriority));

        if (StarvationPreventionEnabled)
        {
            if (StarvationThreshold <= TimeSpan.Zero)
                throw new ArgumentException("StarvationThreshold must be positive.", nameof(StarvationThreshold));

            if (PriorityBoostInterval <= TimeSpan.Zero)
                throw new ArgumentException("PriorityBoostInterval must be positive.", nameof(PriorityBoostInterval));

            if (PriorityBoostAmount <= 0)
                throw new ArgumentException("PriorityBoostAmount must be positive.", nameof(PriorityBoostAmount));
        }

        if (FairSchedulingEnabled && MaxLowPriorityWaitTime <= TimeSpan.Zero)
            throw new ArgumentException("MaxLowPriorityWaitTime must be positive.", nameof(MaxLowPriorityWaitTime));
    }

    /// <summary>
    /// Clamps a priority value to the configured min/max range.
    /// </summary>
    /// <param name="priority">The priority value to clamp.</param>
    /// <returns>The clamped priority value.</returns>
    public int ClampPriority(int priority) => Math.Max(MinPriority, Math.Min(MaxPriority, priority));
    #endregion
}