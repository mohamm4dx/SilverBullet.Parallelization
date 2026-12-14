namespace SilverBullet.Parallelization;

/// <summary>
/// Metadata associated with a metric (name, category, unit, description).
/// </summary>
/// <remarks>
/// This class stores metadata about a metric without storing its value.
/// It is used for metric discovery, filtering, and display formatting.
/// </remarks>
public sealed class MetricMetadata
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="MetricMetadata"/> class.
    /// </summary>
    /// <param name="name">The unique name of the metric.</param>
    /// <param name="category">The category of the metric.</param>
    /// <param name="unit">The unit of measurement (e.g., "ms", "%", "MB"). Optional.</param>
    /// <param name="description">A human-readable description. Optional.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="name"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown when <paramref name="name"/> is empty or whitespace.</exception>
    public MetricMetadata(string name, MetricCategory category, string? unit = null, string? description = null)
    {
        if (name == null)
            throw new ArgumentNullException(nameof(name));
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("Metric name cannot be empty or whitespace.", nameof(name));

        Name = name;
        Category = category;
        Unit = unit;
        Description = description;
    }
    #endregion

    #region Properties
    /// <summary>
    /// Gets the unique name of the metric.
    /// </summary>
    /// <remarks>
    /// Example: "Proxy.Alive", "Queue.Pending", "Stage.EntryTransform.ItemsProcessed".
    /// </remarks>
    public string Name { get; }

    /// <summary>
    /// Gets the category of the metric.
    /// </summary>
    /// <remarks>
    /// Categories allow observers to filter which metrics they display.
    /// </remarks>
    public MetricCategory Category { get; }

    /// <summary>
    /// Gets the unit of measurement (e.g., "ms", "%", "MB", "req/s").
    /// </summary>
    /// <remarks>
    /// Can be null for unitless metrics (e.g., counts).
    /// </remarks>
    public string? Unit { get; }

    /// <summary>
    /// Gets the human-readable description of the metric.
    /// </summary>
    /// <remarks>
    /// Used for documentation and tooltips. Can be null.
    /// </remarks>
    public string? Description { get; }
    #endregion

    #region Methods
    /// <summary>
    /// Returns a string representation of the metadata.
    /// </summary>
    /// <returns>A string in the format "Name [Category] (Unit)".</returns>
    public override string ToString()
    {
        var result = $"{Name} [{Category}]";
        if (!string.IsNullOrWhiteSpace(Unit))
            result += $" ({Unit})";
        return result;
    }

    /// <summary>
    /// Determines whether the specified object is equal to the current metadata.
    /// </summary>
    /// <param name="obj">The object to compare.</param>
    /// <returns>True if the objects are equal; otherwise, false.</returns>
    public override bool Equals(object? obj)
    {
        if (obj is not MetricMetadata other)
            return false;

        return Name == other.Name &&
               Category == other.Category &&
               Unit == other.Unit &&
               Description == other.Description;
    }

    /// <summary>
    /// Returns the hash code for the metadata.
    /// </summary>
    /// <returns>A hash code for the current metadata.</returns>
    public override int GetHashCode() => HashCode.Combine(Name, Category, Unit, Description);
    #endregion
}