namespace SilverBullet.Parallelization;

/// <summary>
/// Diagnostic information for an <see cref="ObjectPool{T}"/>.
/// </summary>
public sealed class ObjectPoolDiagnostics
{
    #region Fields
    /// <summary>
    /// Gets an empty diagnostics instance.
    /// </summary>
    public static readonly ObjectPoolDiagnostics Empty = new ObjectPoolDiagnostics();
    #endregion

    #region Properties
    /// <summary>
    /// Total number of Rent() calls.
    /// </summary>
    public long RentCount { get; set; }

    /// <summary>
    /// Total number of Return() calls.
    /// </summary>
    public long ReturnCount { get; set; }

    /// <summary>
    /// Total number of new objects created (cache misses).
    /// </summary>
    public long CreateCount { get; set; }

    /// <summary>
    /// Total number of objects discarded due to capacity limits or reset failures.
    /// </summary>
    public long DiscardCount { get; set; }

    /// <summary>
    /// Current number of available objects in the pool.
    /// </summary>
    public int AvailableCount { get; set; }

    /// <summary>
    /// Cache hit rate (0.0 to 1.0). Ratio of rents served from pool vs. created.
    /// </summary>
    public double HitRate { get; set; }
    #endregion

    #region Methods
    /// <summary>
    /// Returns a formatted string representation of the diagnostics.
    /// </summary>
    public override string ToString() =>
        $"Rents: {RentCount}, Returns: {ReturnCount}, Creates: {CreateCount}, Discards: {DiscardCount}, Available: {AvailableCount}, HitRate: {HitRate:P1}";
    #endregion
}