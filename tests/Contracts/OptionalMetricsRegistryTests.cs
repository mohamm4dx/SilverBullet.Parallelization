namespace SilverBullet.Parallelization.Tests.Contracts;

/// <summary>
/// Tests for OptionalMetricsRegistry Implementation
/// </summary>
public class OptionalMetricsRegistryTests
{
    #region Registration Tests
    [Fact]
    public void RegisterMetric_AddsMetricToRegistry()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom);

        // Assert
        Assert.True(registry.HasMetric("Test.Metric"));
    }

    [Fact]
    public void RegisterMetric_ReturnsRegistryForChaining()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var result = registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom);

        // Assert
        Assert.Same(registry, result);
    }

    [Fact]
    public void RegisterMetric_AllowsChaining()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        registry
            .RegisterMetric("Metric1", () => 1, MetricCategory.Custom)
            .RegisterMetric("Metric2", () => 2, MetricCategory.Custom)
            .RegisterMetric("Metric3", () => 3, MetricCategory.Custom);

        // Assert
        Assert.True(registry.HasMetric("Metric1"));
        Assert.True(registry.HasMetric("Metric2"));
        Assert.True(registry.HasMetric("Metric3"));
    }

    [Fact]
    public void RegisterMetric_ThrowsOnDuplicateName()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom);

        // Act & Assert
        Assert.Throws<ArgumentException>(() => 
            registry.RegisterMetric("Test.Metric", () => 100, MetricCategory.Custom));
    }

    [Fact]
    public void RegisterMetric_ThrowsOnNullName()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => 
            registry.RegisterMetric<int>(null!, () => 42, MetricCategory.Custom));
    }

    [Fact]
    public void RegisterMetric_ThrowsOnNullValueProvider()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => 
            registry.RegisterMetric<int>("Test", null!, MetricCategory.Custom));
    }

    [Fact]
    public void RegisterMetric_WithProvider_AddsMetric()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        var provider = new DelegateMetricProvider<int>("Test.Metric", () => 42, MetricCategory.Custom);

        // Act
        registry.RegisterMetric(provider);

        // Assert
        Assert.True(registry.HasMetric("Test.Metric"));
    }

    [Fact]
    public void RegisterMetric_WithProvider_ThrowsOnNull()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => registry.RegisterMetric(null!));
    }

    [Fact]
    public void UnregisterMetric_RemovesMetric()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom);

        // Act
        var result = registry.UnregisterMetric("Test.Metric");

        // Assert
        Assert.True(result);
        Assert.False(registry.HasMetric("Test.Metric"));
    }

    [Fact]
    public void UnregisterMetric_ReturnsFalseForNonExistent()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var result = registry.UnregisterMetric("NonExistent");

        // Assert
        Assert.False(result);
    }

    [Fact]
    public void UnregisterMetric_ThrowsOnNull()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => registry.UnregisterMetric(null!));
    }

    [Fact]
    public void UnregisterAll_RemovesAllMetrics()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        registry.RegisterMetric("Metric2", () => 2, MetricCategory.Custom);
        registry.RegisterMetric("Metric3", () => 3, MetricCategory.Custom);

        // Act
        registry.UnregisterAll();

        // Assert
        Assert.False(registry.HasMetric("Metric1"));
        Assert.False(registry.HasMetric("Metric2"));
        Assert.False(registry.HasMetric("Metric3"));
        Assert.Empty(registry.GetMetricNames());
    }
    #endregion

    #region Access Tests
    [Fact]
    public void GetValue_ReturnsCorrectValue()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom);

        // Act
        var value = registry.GetValue<int>("Test.Metric");

        // Assert
        Assert.Equal(42, value);
    }

    [Fact]
    public void GetValue_ThrowsOnNonExistent()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act & Assert
        Assert.Throws<KeyNotFoundException>(() => registry.GetValue<int>("NonExistent"));
    }

    [Fact]
    public void GetValue_ThrowsOnInvalidCast()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => "string", MetricCategory.Custom);

        // Act & Assert
        Assert.Throws<InvalidCastException>(() => registry.GetValue<int>("Test.Metric"));
    }

    [Fact]
    public void GetValue_ThrowsOnNull()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => registry.GetValue<int>(null!));
    }

    [Fact]
    public void TryGetValue_ReturnsTrueAndValue()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom);

        // Act
        var success = registry.TryGetValue<int>("Test.Metric", out var value);

        // Assert
        Assert.True(success);
        Assert.Equal(42, value);
    }

    [Fact]
    public void TryGetValue_ReturnsFalseForNonExistent()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var success = registry.TryGetValue<int>("NonExistent", out var value);

        // Assert
        Assert.False(success);
        Assert.Equal(0, value);
    }

    [Fact]
    public void TryGetValue_ReturnsFalseForInvalidCast()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => "string", MetricCategory.Custom);

        // Act
        var success = registry.TryGetValue<int>("Test.Metric", out var value);

        // Assert
        Assert.False(success);
        Assert.Equal(0, value);
    }

    [Fact]
    public void TryGetValue_ReturnsFalseForNull()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var success = registry.TryGetValue<int>(null!, out var value);

        // Assert
        Assert.False(success);
    }

    [Fact]
    public void HasMetric_ReturnsTrueForExisting()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom);

        // Act
        var result = registry.HasMetric("Test.Metric");

        // Assert
        Assert.True(result);
    }

    [Fact]
    public void HasMetric_ReturnsFalseForNonExistent()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var result = registry.HasMetric("NonExistent");

        // Assert
        Assert.False(result);
    }

    [Fact]
    public void HasMetric_ReturnsFalseForNull()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var result = registry.HasMetric(null!);

        // Assert
        Assert.False(result);
    }

    [Fact]
    public void GetMetadata_ReturnsCorrectMetadata()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Test.Metric", () => 42, MetricCategory.Custom, "count", "Test description");

        // Act
        var metadata = registry.GetMetadata("Test.Metric");

        // Assert
        Assert.NotNull(metadata);
        Assert.Equal("Test.Metric", metadata.Name);
        Assert.Equal(MetricCategory.Custom, metadata.Category);
        Assert.Equal("count", metadata.Unit);
        Assert.Equal("Test description", metadata.Description);
    }

    [Fact]
    public void GetMetadata_ReturnsNullForNonExistent()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var metadata = registry.GetMetadata("NonExistent");

        // Assert
        Assert.Null(metadata);
    }

    [Fact]
    public void GetMetadata_ReturnsNullForNull()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var metadata = registry.GetMetadata(null!);

        // Assert
        Assert.Null(metadata);
    }
    #endregion

    #region Query Tests
    [Fact]
    public void GetMetricNames_ReturnsAllNames()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        registry.RegisterMetric("Metric2", () => 2, MetricCategory.Proxy);
        registry.RegisterMetric("Metric3", () => 3, MetricCategory.Queue);

        // Act
        var names = registry.GetMetricNames();

        // Assert
        Assert.Equal(3, names.Count);
        Assert.Contains("Metric1", names);
        Assert.Contains("Metric2", names);
        Assert.Contains("Metric3", names);
    }

    [Fact]
    public void GetMetricNames_ReturnsEmptyForNoMetrics()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();

        // Act
        var names = registry.GetMetricNames();

        // Assert
        Assert.Empty(names);
    }

    [Fact]
    public void GetMetricNames_ByCategory_ReturnsFilteredNames()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        registry.RegisterMetric("Metric2", () => 2, MetricCategory.Proxy);
        registry.RegisterMetric("Metric3", () => 3, MetricCategory.Custom);

        // Act
        var names = registry.GetMetricNames(MetricCategory.Custom);

        // Assert
        Assert.Equal(2, names.Count);
        Assert.Contains("Metric1", names);
        Assert.Contains("Metric3", names);
        Assert.DoesNotContain("Metric2", names);
    }

    [Fact]
    public void GetMetricNames_ByCategory_SupportsFlags()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        registry.RegisterMetric("Metric2", () => 2, MetricCategory.Proxy);
        registry.RegisterMetric("Metric3", () => 3, MetricCategory.Queue);

        // Act
        var names = registry.GetMetricNames(MetricCategory.Custom | MetricCategory.Proxy);

        // Assert
        Assert.Equal(2, names.Count);
        Assert.Contains("Metric1", names);
        Assert.Contains("Metric2", names);
        Assert.DoesNotContain("Metric3", names);
    }

    [Fact]
    public void GetAllMetadata_ReturnsAllMetadata()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        registry.RegisterMetric("Metric2", () => 2, MetricCategory.Proxy);

        // Act
        var metadata = registry.GetAllMetadata();

        // Assert
        Assert.Equal(2, metadata.Count);
        Assert.True(metadata.ContainsKey("Metric1"));
        Assert.True(metadata.ContainsKey("Metric2"));
    }

    [Fact]
    public void GetAllMetadata_ByCategory_ReturnsFiltered()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        registry.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        registry.RegisterMetric("Metric2", () => 2, MetricCategory.Proxy);
        registry.RegisterMetric("Metric3", () => 3, MetricCategory.Custom);

        // Act
        var metadata = registry.GetAllMetadata(MetricCategory.Custom);

        // Assert
        Assert.Equal(2, metadata.Count);
        Assert.True(metadata.ContainsKey("Metric1"));
        Assert.True(metadata.ContainsKey("Metric3"));
        Assert.False(metadata.ContainsKey("Metric2"));
    }
    #endregion

    #region Concurrency Tests
    [Fact]
    public async Task RegisterMetric_ThreadSafe()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        var tasks = new List<Task>();

        // Act
        for (int i = 0; i < 100; i++)
        {
            var index = i;
            tasks.Add(Task.Run(() => registry.RegisterMetric($"Metric{index}", () => index, MetricCategory.Custom)));
        }
        await Task.WhenAll(tasks);

        // Assert
        Assert.Equal(100, registry.GetMetricNames().Count);
    }

    [Fact]
    public async Task GetValue_ThreadSafe()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        var counter = 0;
        registry.RegisterMetric("Counter", () => counter, MetricCategory.Custom);
        var tasks = new List<Task<int>>();

        // Act
        for (int i = 0; i < 100; i++)
        {
            tasks.Add(Task.Run(() =>
            {
                Interlocked.Increment(ref counter);
                return registry.GetValue<int>("Counter");
            }));
        }
        var results = await Task.WhenAll(tasks);

        // Assert
        Assert.Equal(100, results.Length);
        Assert.Equal(100, counter);
    }

    [Fact]
    public async Task UnregisterMetric_ThreadSafe()
    {
        // Arrange
        var registry = new OptionalMetricsRegistry();
        for (int i = 0; i < 100; i++)
        {
            registry.RegisterMetric($"Metric{i}", () => i, MetricCategory.Custom);
        }
        var tasks = new List<Task>();

        // Act
        for (int i = 0; i < 100; i++)
        {
            var index = i;
            tasks.Add(Task.Run(() => registry.UnregisterMetric($"Metric{index}")));
        }
        await Task.WhenAll(tasks);

        // Assert
        Assert.Empty(registry.GetMetricNames());
    }
    #endregion
}
