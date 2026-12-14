namespace SilverBullet.Parallelization.Tests.Base;

/// <summary>
/// Tests for ParallelizerBase Integration
/// </summary>
public class ParallelizerBaseIntegrationTests
{
    #region ParallelizerBase Integration Tests
    [Fact]
    public void BatchParallelizer_HasOptionalMetrics()
    {
        // Arrange & Act
        var parallelizer = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Assert
        Assert.NotNull(parallelizer.OptionalMetrics);
    }

    [Fact]
    public void ChannelParallelizer_HasOptionalMetrics()
    {
        // Arrange & Act
        var parallelizer = new ChannelParallelizer<int, int>(new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Assert
        Assert.NotNull(parallelizer.OptionalMetrics);
    }

    [Fact]
    public void StreamingParallelizer_HasOptionalMetrics()
    {
        // Arrange & Act
        var parallelizer = new StreamingParallelizer<int, int>(
            new[] { 1, 2, 3 },
            (x, ct) => Task.FromResult(x * 2),
            new StreamingParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Assert
        Assert.NotNull(parallelizer.OptionalMetrics);
    }

    [Fact]
    public void PipelineParallelizer_HasOptionalMetrics()
    {
        // Arrange
        var items = new[] { 1, 2, 3 };

        // Act
        var parallelizer = new PipelineParallelizer<int, int>(
            items,
            (reader, ctx) => new List<IPipelineStage>(),
            new PipelineParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Assert
        Assert.NotNull(parallelizer.OptionalMetrics);
    }

    [Fact]
    public void PriorityParallelizer_HasOptionalMetrics()
    {
        // Arrange & Act
        var parallelizer = new PriorityParallelizer<int, int>(new PriorityParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Assert
        Assert.NotNull(parallelizer.OptionalMetrics);
    }
    #endregion

    #region Custom Metrics Registration Tests
    [Fact]
    public void BatchParallelizer_CanRegisterCustomMetric()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer.OptionalMetrics.RegisterMetric("CustomMetric", () => 42, MetricCategory.Custom);

        // Assert
        Assert.True(parallelizer.OptionalMetrics.HasMetric("CustomMetric"));
        Assert.Equal(42, parallelizer.OptionalMetrics.GetValue<int>("CustomMetric"));
    }

    [Fact]
    public void ChannelParallelizer_CanRegisterCustomMetric()
    {
        // Arrange
        var parallelizer = new ChannelParallelizer<int, int>(new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer.OptionalMetrics.RegisterMetric("CustomMetric", () => 100, MetricCategory.Custom);

        // Assert
        Assert.True(parallelizer.OptionalMetrics.HasMetric("CustomMetric"));
        Assert.Equal(100, parallelizer.OptionalMetrics.GetValue<int>("CustomMetric"));
    }

    [Fact]
    public void StreamingParallelizer_CanRegisterCustomMetric()
    {
        // Arrange
        var parallelizer = new StreamingParallelizer<int, int>(
            new[] { 1, 2, 3 },
            (x, ct) => Task.FromResult(x * 2),
            new StreamingParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer.OptionalMetrics.RegisterMetric("CustomMetric", () => 200, MetricCategory.Custom);

        // Assert
        Assert.True(parallelizer.OptionalMetrics.HasMetric("CustomMetric"));
        Assert.Equal(200, parallelizer.OptionalMetrics.GetValue<int>("CustomMetric"));
    }

    [Fact]
    public void PipelineParallelizer_CanRegisterCustomMetric()
    {
        // Arrange
        var items = new[] { 1, 2, 3 };
        var parallelizer = new PipelineParallelizer<int, int>(
            items,
            (reader, ctx) => new List<IPipelineStage>(),
            new PipelineParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer.OptionalMetrics.RegisterMetric("CustomMetric", () => 300, MetricCategory.Custom);

        // Assert
        Assert.True(parallelizer.OptionalMetrics.HasMetric("CustomMetric"));
        Assert.Equal(300, parallelizer.OptionalMetrics.GetValue<int>("CustomMetric"));
    }

    [Fact]
    public void PriorityParallelizer_CanRegisterCustomMetric()
    {
        // Arrange
        var parallelizer = new PriorityParallelizer<int, int>(new PriorityParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer.OptionalMetrics.RegisterMetric("CustomMetric", () => 500, MetricCategory.Custom);

        // Assert
        Assert.True(parallelizer.OptionalMetrics.HasMetric("CustomMetric"));
        Assert.Equal(500, parallelizer.OptionalMetrics.GetValue<int>("CustomMetric"));
    }
    #endregion

    #region Multiple Metrics Tests
    [Fact]
    public void BatchParallelizer_CanRegisterMultipleMetrics()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer.OptionalMetrics
            .RegisterMetric("Metric1", () => 1, MetricCategory.Custom)
            .RegisterMetric("Metric2", () => 2, MetricCategory.Custom)
            .RegisterMetric("Metric3", () => 3, MetricCategory.Custom);

        // Assert
        Assert.Equal(3, parallelizer.OptionalMetrics.GetMetricNames().Count);
        Assert.Equal(1, parallelizer.OptionalMetrics.GetValue<int>("Metric1"));
        Assert.Equal(2, parallelizer.OptionalMetrics.GetValue<int>("Metric2"));
        Assert.Equal(3, parallelizer.OptionalMetrics.GetValue<int>("Metric3"));
    }

    [Fact]
    public void ChannelParallelizer_CanUnregisterMetrics()
    {
        // Arrange
        var parallelizer = new ChannelParallelizer<int, int>(new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 });
        parallelizer.OptionalMetrics.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        parallelizer.OptionalMetrics.RegisterMetric("Metric2", () => 2, MetricCategory.Custom);

        // Act
        parallelizer.OptionalMetrics.UnregisterMetric("Metric1");

        // Assert
        Assert.False(parallelizer.OptionalMetrics.HasMetric("Metric1"));
        Assert.True(parallelizer.OptionalMetrics.HasMetric("Metric2"));
    }

    [Fact]
    public void StreamingParallelizer_CanUnregisterAllMetrics()
    {
        // Arrange
        var parallelizer = new StreamingParallelizer<int, int>(
            new[] { 1, 2, 3 },
            (x, ct) => Task.FromResult(x * 2),
            new StreamingParallelizerOptions { MaxDegreeOfParallelism = 2 });
        parallelizer.OptionalMetrics.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        parallelizer.OptionalMetrics.RegisterMetric("Metric2", () => 2, MetricCategory.Custom);

        // Act
        parallelizer.OptionalMetrics.UnregisterAll();

        // Assert
        Assert.Empty(parallelizer.OptionalMetrics.GetMetricNames());
    }
    #endregion

    #region Metric Value Tests
    [Fact]
    public void BatchParallelizer_MetricReflectsRuntimeState()
    {
        // Arrange
        var counter = 0;
        var parallelizer = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });

        parallelizer.OptionalMetrics.RegisterMetric("ProcessedCount", () => counter, MetricCategory.Custom);

        // Act
        var initialValue = parallelizer.OptionalMetrics.GetValue<int>("ProcessedCount");
        Interlocked.Increment(ref counter);
        Interlocked.Increment(ref counter);
        var finalValue = parallelizer.OptionalMetrics.GetValue<int>("ProcessedCount");

        // Assert
        Assert.Equal(0, initialValue);
        Assert.Equal(2, finalValue);
    }

    [Fact]
    public void ChannelParallelizer_MetricReflectsRuntimeState()
    {
        // Arrange
        var counter = 0;
        var parallelizer = new ChannelParallelizer<int, int>(new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 });

        parallelizer.OptionalMetrics.RegisterMetric("ProcessedCount", () => counter, MetricCategory.Custom);

        // Act
        var initialValue = parallelizer.OptionalMetrics.GetValue<int>("ProcessedCount");
        Interlocked.Increment(ref counter);
        Interlocked.Increment(ref counter);
        Interlocked.Increment(ref counter);
        var finalValue = parallelizer.OptionalMetrics.GetValue<int>("ProcessedCount");

        // Assert
        Assert.Equal(0, initialValue);
        Assert.Equal(3, finalValue);
    }
    #endregion

    #region Category Filtering Tests
    [Fact]
    public void BatchParallelizer_CanFilterMetricsByCategory()
    {
        // Arrange
        var parallelizer = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });
        parallelizer.OptionalMetrics.RegisterMetric("Custom1", () => 1, MetricCategory.Custom);
        parallelizer.OptionalMetrics.RegisterMetric("Proxy1", () => 2, MetricCategory.Proxy);
        parallelizer.OptionalMetrics.RegisterMetric("Custom2", () => 3, MetricCategory.Custom);

        // Act
        var customMetrics = parallelizer.OptionalMetrics.GetMetricNames(MetricCategory.Custom);
        var proxyMetrics = parallelizer.OptionalMetrics.GetMetricNames(MetricCategory.Proxy);

        // Assert
        Assert.Equal(2, customMetrics.Count);
        Assert.Contains("Custom1", customMetrics);
        Assert.Contains("Custom2", customMetrics);
        Assert.Single(proxyMetrics);
        Assert.Contains("Proxy1", proxyMetrics);
    }

    [Fact]
    public void ChannelParallelizer_CanGetMetadataByCategory()
    {
        // Arrange
        var parallelizer = new ChannelParallelizer<int, int>(new ChannelParallelizerOptions { MaxDegreeOfParallelism = 2 });
        parallelizer.OptionalMetrics.RegisterMetric("Custom1", () => 1, MetricCategory.Custom, "count");
        parallelizer.OptionalMetrics.RegisterMetric("Proxy1", () => 2, MetricCategory.Proxy, "ms");

        // Act
        var allMetadata = parallelizer.OptionalMetrics.GetAllMetadata();
        var customMetadata = parallelizer.OptionalMetrics.GetAllMetadata(MetricCategory.Custom);

        // Assert
        Assert.Equal(2, allMetadata.Count);
        Assert.Single(customMetadata);
        Assert.True(customMetadata.ContainsKey("Custom1"));
    }
    #endregion

    #region Isolation Tests
    [Fact]
    public void DifferentParallelizers_HaveIsolatedMetrics()
    {
        // Arrange
        var parallelizer1 = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });
        var parallelizer2 = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer1.OptionalMetrics.RegisterMetric("Metric1", () => 1, MetricCategory.Custom);
        parallelizer2.OptionalMetrics.RegisterMetric("Metric2", () => 2, MetricCategory.Custom);

        // Assert
        Assert.True(parallelizer1.OptionalMetrics.HasMetric("Metric1"));
        Assert.False(parallelizer1.OptionalMetrics.HasMetric("Metric2"));
        Assert.False(parallelizer2.OptionalMetrics.HasMetric("Metric1"));
        Assert.True(parallelizer2.OptionalMetrics.HasMetric("Metric2"));
    }

    [Fact]
    public void SameMetricName_InDifferentParallelizers_AreIndependent()
    {
        // Arrange
        var parallelizer1 = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });
        var parallelizer2 = new BatchParallelizer<int, int>(new BatchParallelizerOptions { MaxDegreeOfParallelism = 2 });

        // Act
        parallelizer1.OptionalMetrics.RegisterMetric("SharedMetric", () => 100, MetricCategory.Custom);
        parallelizer2.OptionalMetrics.RegisterMetric("SharedMetric", () => 200, MetricCategory.Custom);

        // Assert
        Assert.Equal(100, parallelizer1.OptionalMetrics.GetValue<int>("SharedMetric"));
        Assert.Equal(200, parallelizer2.OptionalMetrics.GetValue<int>("SharedMetric"));
    }
    #endregion
}