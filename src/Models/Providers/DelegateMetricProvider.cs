namespace SilverBullet.Parallelization;

/// <summary>
/// A metric provider that uses a delegate to compute the metric value on-demand.
/// </summary>
/// <typeparam name="T">The type of the metric value.</typeparam>
/// <remarks>
/// This provider is ideal for lambda-based metrics where the value is computed dynamically.
/// The value provider is called each time the metric is accessed, so keep it fast.
/// </remarks>
/// <example>
/// <code>
/// var provider = new DelegateMetricProvider&lt;int&gt;(
///     "Proxy.Alive",
///     () => proxyPool.AliveCount,
///     MetricCategory.Proxy,
///     description: "Number of alive proxies"
/// );
/// </code>
/// </example>
public sealed class DelegateMetricProvider<T> : IMetricProvider<T>
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="DelegateMetricProvider{T}"/> class.
    /// </summary>
    /// <param name="name">The unique name of the metric.</param>
    /// <param name="valueProvider">A function that returns the current metric value.</param>
    /// <param name="category">The category of the metric.</param>
    /// <param name="unit">The unit of measurement (e.g., "ms", "%"). Optional.</param>
    /// <param name="description">A human-readable description. Optional.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="name"/> or <paramref name="valueProvider"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown when <paramref name="name"/> is empty or whitespace.</exception>
    public DelegateMetricProvider(
        string name,
        Func<T> valueProvider,
        MetricCategory category,
        string? unit = null,
        string? description = null)
    {
        if (name == null)
            throw new ArgumentNullException(nameof(name));
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("Metric name cannot be empty or whitespace.", nameof(name));

        Name = name;
        _valueProvider = valueProvider ?? throw new ArgumentNullException(nameof(valueProvider));
        Category = category;
        Unit = unit;
        Description = description;
    }
    #endregion

    #region Fields
    private readonly Func<T> _valueProvider;
    #endregion

    #region Properties
    /// <inheritdoc/>
    public string Name { get; }

    /// <inheritdoc/>
    public MetricCategory Category { get; }

    /// <inheritdoc/>
    public string? Unit { get; }

    /// <inheritdoc/>
    public string? Description { get; }
    #endregion

    #region Methods
    /// <inheritdoc/>
    public T GetValue()
    {
        try
        {
            return _valueProvider();
        }
        catch
        {
            // On error, return default value to prevent exceptions from propagating
            return default!;
        }
    }

    /// <inheritdoc/>
    object IMetricProvider.GetValue()
    {
        return GetValue()!;
    }

    /// <summary>
    /// Returns a string representation of the provider.
    /// </summary>
    /// <returns>A string in the format "Name [Category] = Value".</returns>
    public override string ToString()
    {
        try
        {
            var value = GetValue();
            var result = $"{Name} [{Category}] = {value}";
            if (!string.IsNullOrWhiteSpace(Unit))
                result += $" {Unit}";
            return result;
        }
        catch
        {
            return $"{Name} [{Category}] = <error>";
        }
    }
    #endregion
}