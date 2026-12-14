namespace SilverBullet.Parallelization.Tests.Base;

/// <summary>
/// Tests for Base Interfaces & Enums
/// </summary>
public class BaseInterfacesTests
{
    #region MetricCategory Tests
    [Fact]
    public void MetricCategory_HasCoreValue()
    {
        // Assert
        Assert.True(Enum.IsDefined(typeof(MetricCategory), MetricCategory.Core));
    }

    [Fact]
    public void MetricCategory_HasProxyValue()
    {
        // Assert
        Assert.True(Enum.IsDefined(typeof(MetricCategory), MetricCategory.Proxy));
    }

    [Fact]
    public void MetricCategory_HasQueueValue()
    {
        // Assert
        Assert.True(Enum.IsDefined(typeof(MetricCategory), MetricCategory.Queue));
    }

    [Fact]
    public void MetricCategory_HasResourceValue()
    {
        // Assert
        Assert.True(Enum.IsDefined(typeof(MetricCategory), MetricCategory.Resource));
    }

    [Fact]
    public void MetricCategory_HasPerformanceValue()
    {
        // Assert
        Assert.True(Enum.IsDefined(typeof(MetricCategory), MetricCategory.Performance));
    }

    [Fact]
    public void MetricCategory_HasCustomValue()
    {
        // Assert
        Assert.True(Enum.IsDefined(typeof(MetricCategory), MetricCategory.Custom));
    }

    [Fact]
    public void MetricCategory_AllIncludesAllCategories()
    {
        // Arrange
        var combined = MetricCategory.Core | MetricCategory.Proxy | MetricCategory.Queue |
                      MetricCategory.Resource | MetricCategory.Performance | MetricCategory.Custom;

        // Assert
        Assert.Equal(MetricCategory.All, combined);
    }

    [Fact]
    public void MetricCategory_FlagsEnumWorks()
    {
        // Arrange
        var combined = MetricCategory.Core | MetricCategory.Proxy;

        // Assert
        Assert.True((combined & MetricCategory.Core) != 0);
        Assert.True((combined & MetricCategory.Proxy) != 0);
        Assert.False((combined & MetricCategory.Queue) != 0);
    }
    #endregion

    #region MetricMetadata Tests
    [Fact]
    public void MetricMetadata_Constructor_SetsProperties()
    {
        // Arrange & Act
        var metadata = new MetricMetadata("Test.Metric", MetricCategory.Custom, "ms", "Test description");

        // Assert
        Assert.Equal("Test.Metric", metadata.Name);
        Assert.Equal(MetricCategory.Custom, metadata.Category);
        Assert.Equal("ms", metadata.Unit);
        Assert.Equal("Test description", metadata.Description);
    }

    [Fact]
    public void MetricMetadata_Constructor_AllowsNullUnit()
    {
        // Arrange & Act
        var metadata = new MetricMetadata("Test.Metric", MetricCategory.Custom);

        // Assert
        Assert.Equal("Test.Metric", metadata.Name);
        Assert.Equal(MetricCategory.Custom, metadata.Category);
        Assert.Null(metadata.Unit);
        Assert.Null(metadata.Description);
    }

    [Fact]
    public void MetricMetadata_Constructor_ThrowsOnNullName()
    {
        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => new MetricMetadata(null!, MetricCategory.Custom));
    }

    [Fact]
    public void MetricMetadata_Constructor_ThrowsOnEmptyName()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => new MetricMetadata("", MetricCategory.Custom));
    }

    [Fact]
    public void MetricMetadata_Constructor_ThrowsOnWhitespaceName()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => new MetricMetadata("   ", MetricCategory.Custom));
    }

    [Fact]
    public void MetricMetadata_ToString_FormatsCorrectly()
    {
        // Arrange
        var metadata = new MetricMetadata("Test.Metric", MetricCategory.Custom, "ms");

        // Act
        var result = metadata.ToString();

        // Assert
        Assert.Equal("Test.Metric [Custom] (ms)", result);
    }

    [Fact]
    public void MetricMetadata_ToString_WithoutUnit()
    {
        // Arrange
        var metadata = new MetricMetadata("Test.Metric", MetricCategory.Custom);

        // Act
        var result = metadata.ToString();

        // Assert
        Assert.Equal("Test.Metric [Custom]", result);
    }

    [Fact]
    public void MetricMetadata_Equals_ReturnsTrueForIdenticalMetadata()
    {
        // Arrange
        var metadata1 = new MetricMetadata("Test.Metric", MetricCategory.Custom, "ms", "Description");
        var metadata2 = new MetricMetadata("Test.Metric", MetricCategory.Custom, "ms", "Description");

        // Act & Assert
        Assert.Equal(metadata1, metadata2);
    }

    [Fact]
    public void MetricMetadata_Equals_ReturnsFalseForDifferentName()
    {
        // Arrange
        var metadata1 = new MetricMetadata("Test.Metric1", MetricCategory.Custom);
        var metadata2 = new MetricMetadata("Test.Metric2", MetricCategory.Custom);

        // Act & Assert
        Assert.NotEqual(metadata1, metadata2);
    }

    [Fact]
    public void MetricMetadata_GetHashCode_ConsistentForSameValues()
    {
        // Arrange
        var metadata1 = new MetricMetadata("Test.Metric", MetricCategory.Custom, "ms", "Description");
        var metadata2 = new MetricMetadata("Test.Metric", MetricCategory.Custom, "ms", "Description");

        // Act & Assert
        Assert.Equal(metadata1.GetHashCode(), metadata2.GetHashCode());
    }
    #endregion

    #region IMetricProvider Tests
    [Fact]
    public void DelegateMetricProvider_Constructor_SetsProperties()
    {
        // Arrange & Act
        var provider = new DelegateMetricProvider<int>("Test.Metric", () => 42, MetricCategory.Custom, "count", "Test");

        // Assert
        Assert.Equal("Test.Metric", provider.Name);
        Assert.Equal(MetricCategory.Custom, provider.Category);
        Assert.Equal("count", provider.Unit);
        Assert.Equal("Test", provider.Description);
    }

    [Fact]
    public void DelegateMetricProvider_GetValue_ReturnsCorrectValue()
    {
        // Arrange
        var counter = 42;
        var provider = new DelegateMetricProvider<int>("Test.Metric", () => counter, MetricCategory.Custom);

        // Act
        var value = provider.GetValue();

        // Assert
        Assert.Equal(42, value);
    }

    [Fact]
    public void DelegateMetricProvider_GetValue_ReflectsChanges()
    {
        // Arrange
        var counter = 42;
        var provider = new DelegateMetricProvider<int>("Test.Metric", () => counter, MetricCategory.Custom);

        // Act
        var value1 = provider.GetValue();
        counter = 100;
        var value2 = provider.GetValue();

        // Assert
        Assert.Equal(42, value1);
        Assert.Equal(100, value2);
    }

    [Fact]
    public void DelegateMetricProvider_GetValue_AsIMetricProvider()
    {
        // Arrange
        IMetricProvider provider = new DelegateMetricProvider<int>("Test.Metric", () => 42, MetricCategory.Custom);

        // Act
        var value = provider.GetValue();

        // Assert
        Assert.Equal(42, value);
    }

    [Fact]
    public void DelegateMetricProvider_GetValue_HandlesExceptions()
    {
        // Arrange
        var provider = new DelegateMetricProvider<int>("Test.Metric", () => throw new Exception("Test"), MetricCategory.Custom);

        // Act
        var value = provider.GetValue();

        // Assert - should return default value (0) instead of throwing
        Assert.Equal(0, value);
    }

    [Fact]
    public void DelegateMetricProvider_Constructor_ThrowsOnNullName()
    {
        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => new DelegateMetricProvider<int>(null!, () => 42, MetricCategory.Custom));
    }

    [Fact]
    public void DelegateMetricProvider_Constructor_ThrowsOnEmptyName()
    {
        // Act & Assert
        Assert.Throws<ArgumentException>(() => new DelegateMetricProvider<int>("", () => 42, MetricCategory.Custom));
    }

    [Fact]
    public void DelegateMetricProvider_Constructor_ThrowsOnNullValueProvider()
    {
        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => new DelegateMetricProvider<int>("Test", null!, MetricCategory.Custom));
    }

    [Fact]
    public void DelegateMetricProvider_ToString_FormatsCorrectly()
    {
        // Arrange
        var provider = new DelegateMetricProvider<int>("Test.Metric", () => 42, MetricCategory.Custom, "count");

        // Act
        var result = provider.ToString();

        // Assert
        Assert.Contains("Test.Metric", result);
        Assert.Contains("Custom", result);
        Assert.Contains("42", result);
        Assert.Contains("count", result);
    }
    #endregion
}