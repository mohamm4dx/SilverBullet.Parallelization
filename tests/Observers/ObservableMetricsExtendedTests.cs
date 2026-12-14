using System.ComponentModel;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Observers;

/// <summary>
/// Comprehensive tests for extended Observable Metrics properties.
/// Covers RetriedCount, SkippedCount, proxy metrics, resource metrics, 
/// execution timeline properties, and custom metrics via DynamicMetricsRegistry.
/// </summary>
public sealed class ObservableMetricsExtendedTests
{
    #region Initialization Tests

    [Fact]
    public void Metrics_Initialize_AllPropertiesAccessible()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);

        // Act & Assert
        Assert.Equal(0, metrics.RetriedCount);
        Assert.Equal(0L, metrics.SkippedCount);
        Assert.Equal(0, (int)metrics.Custom["Proxy.Total"].Value);
        Assert.Equal(0, (int)metrics.Custom["Proxy.Alive"].Value);
        Assert.Equal(0.0, metrics.CpuUsage);
        Assert.Equal(0.0, metrics.MemoryUsage);
        Assert.NotEqual(DateTime.MinValue, metrics.StartTime);
        Assert.Null(metrics.EndTime);
        Assert.NotNull(metrics.Custom);
    }

    #endregion

    #region Custom Metrics Tests

    [Fact]
    public void CustomMetrics_IncrementAndRead_ReturnsCorrectValue()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        metrics.Start();

        // Act
        metrics.Custom["Result.Successful"].Increment();
        metrics.Custom["Result.Successful"].Increment();
        metrics.Custom["Result.Failed"].Increment();

        // Assert
        Assert.Equal(2, (int)metrics.Custom["Result.Successful"].Value);
        Assert.Equal(1, (int)metrics.Custom["Result.Failed"].Value);
    }

    [Fact]
    public void CustomMetrics_SetValue_ReturnsCorrectValue()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        metrics.Start();

        // Act
        metrics.Custom["Proxy.Total"].SetValue(100);
        metrics.Custom["Proxy.Alive"].SetValue(85);

        // Assert
        Assert.Equal(100, (int)metrics.Custom["Proxy.Total"].Value);
        Assert.Equal(85, (int)metrics.Custom["Proxy.Alive"].Value);
    }

    [Fact]
    public async Task CustomMetrics_MultipleIncrements_ThreadSafe()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        metrics.Start();
        const int threadCount = 10;
        const int incrementsPerThread = 100;

        // Act
        var tasks = Enumerable.Range(0, threadCount)
            .Select(_ => Task.Run(() =>
            {
                for (int i = 0; i < incrementsPerThread; i++)
                {
                    metrics.Custom["Counter"].Increment();
                }
            }))
            .ToArray();

        await Task.WhenAll(tasks);

        // Assert
        Assert.Equal(threadCount * incrementsPerThread, (int)metrics.Custom["Counter"].Value);
    }

    [Fact]
    public void CustomMetrics_AutoCreatesMetrics_NoRegistrationRequired()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);

        // Act - accessing non-existent key auto-creates it
        var value = metrics.Custom["NonExistent"].Value;

        // Assert
        Assert.Equal(0, value);
    }

    #endregion

    #region RetriedCount Tests

    [Fact]
    public void RetriedCount_IncrementAndRead_ReturnsCorrectValue()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        metrics.Start();

        // Act
        metrics.IncrementRetried();
        metrics.IncrementRetried();

        // Assert
        Assert.Equal(2, metrics.RetriedCount);
    }

    #endregion

    #region SkippedCount Tests

    [Fact]
    public void SkippedCount_ReadFromProvider_ReturnsProviderValue()
    {
        // Arrange
        long skippedValue = 50;
        var metrics = new ExecutionMetrics(() => skippedValue);

        // Act
        var result = metrics.SkippedCount;

        // Assert
        Assert.Equal(skippedValue, result);
    }

    [Fact]
    public void SkippedCount_ProviderChanges_ReflectsNewValue()
    {
        // Arrange
        long skippedValue = 10;
        var metrics = new ExecutionMetrics(() => skippedValue);
        Assert.Equal(10, metrics.SkippedCount);

        // Act
        skippedValue = 20;
        var newResult = metrics.SkippedCount;

        // Assert
        Assert.Equal(20, newResult);
    }

    #endregion

    #region Proxy Metrics Tests

    [Fact]
    public void ProxyMetrics_SetValues_ReturnsCorrectly()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);

        // Act
        metrics.Custom["Proxy.Total"].SetValue(100);
        metrics.Custom["Proxy.Alive"].SetValue(85);

        // Assert
        Assert.Equal(100, (int)metrics.Custom["Proxy.Total"].Value);
        Assert.Equal(85, (int)metrics.Custom["Proxy.Alive"].Value);
    }



    [Fact]
    public void ProxyMetrics_ViaCustomRegistry_WorksCorrectly()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        metrics.Start();

        // Act - Track proxy states via custom metrics
        metrics.Custom["Proxy.Banned"].Increment();
        metrics.Custom["Proxy.Banned"].Increment();
        metrics.Custom["Proxy.Bad"].Increment();
        metrics.Custom["Proxy.Bad"].Increment();
        metrics.Custom["Proxy.Bad"].Increment();

        // Assert
        Assert.Equal(2, (int)metrics.Custom["Proxy.Banned"].Value);
        Assert.Equal(3, (int)metrics.Custom["Proxy.Bad"].Value);
    }

    #endregion

    #region Resource Usage Metrics Tests

    [Fact]
    public void CpuUsage_SetAndGet_ReturnsCorrectValue()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        const double cpuValue = 45.5;

        // Act
        metrics.CpuUsage = cpuValue;

        // Assert
        Assert.Equal(cpuValue, metrics.CpuUsage);
    }

    [Fact]
    public void MemoryUsage_SetAndGet_ReturnsCorrectValue()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        const double memValue = 512.75;

        // Act
        metrics.MemoryUsage = memValue;

        // Assert
        Assert.Equal(memValue, metrics.MemoryUsage);
    }



    [Fact]
    public async Task CpuUsage_MultipleUpdates_ThreadSafe()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        const int iterations = 1000;
        var tasks = new List<Task>();

        // Act
        for (int t = 0; t < 5; t++)
        {
            tasks.Add(Task.Run(() =>
            {
                for (int i = 0; i < iterations; i++)
                {
                    metrics.CpuUsage = i % 100.0;
                }
            }, TestContext.Current.CancellationToken));
        }

        await Task.WhenAll(tasks.ToArray());

        // Assert - should complete without race conditions
        Assert.True(metrics.CpuUsage >= 0 && metrics.CpuUsage <= 100);
    }

    #endregion

    #region Execution Timeline Tests

    [Fact]
    public async Task ExecutionTimeline_StartAndStop_RecordsTimestamps()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        var beforeStart = DateTime.Now;

        // Act
        metrics.Start();
        var afterStart = DateTime.Now;
        
        await Task.Delay(50, TestContext.Current.CancellationToken);
        
        metrics.Stop();
        var afterStop = DateTime.Now;

        // Assert
        Assert.NotEqual(DateTime.MinValue, metrics.StartTime);
        Assert.True(metrics.StartTime >= beforeStart);
        Assert.True(metrics.StartTime <= afterStart);
        Assert.NotNull(metrics.EndTime);
        Assert.True(metrics.EndTime >= afterStop.AddMilliseconds(-100)); // Allow small timing variance
    }



    [Fact]
    public void EndTime_BeforeStop_IsNull()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);

        // Act
        metrics.Start();

        // Assert
        Assert.Null(metrics.EndTime);
    }

    [Fact]
    public void EndTime_AfterStop_IsNotNull()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 0L);
        metrics.Start();

        // Act
        metrics.Stop();

        // Assert
        Assert.NotNull(metrics.EndTime);
    }

    #endregion

    #region Combined Metrics Tests

    [Fact]
    public void AllExtendedMetrics_FullLifecycle_WorkTogether()
    {
        // Arrange
        var metrics = new ExecutionMetrics(() => 100L);
        var propertyChangeCount = 0;

        metrics.PropertyChanged += (s, e) => propertyChangeCount++;

        // Act
        metrics.Start();
        metrics.TotalCount = 1000;
        metrics.Custom["Proxy.Total"].SetValue(50);
        metrics.Custom["Proxy.Alive"].SetValue(45);

        for (int i = 0; i < 10; i++)
        {
            metrics.Custom["Result.Successful"].Increment();
        }

        for (int i = 0; i < 3; i++)
        {
            metrics.Custom["Result.ToCheck"].Increment();
        }

        for (int i = 0; i < 2; i++)
        {
            metrics.IncrementRetried();
        }

        metrics.Custom["Result.Custom"].Increment();
        metrics.CpuUsage = 42.5;
        metrics.MemoryUsage = 256.0;

        metrics.Stop();

        // Assert
        Assert.Equal(10, (int)metrics.Custom["Result.Successful"].Value);
        Assert.Equal(3, (int)metrics.Custom["Result.ToCheck"].Value);
        Assert.Equal(2, metrics.RetriedCount);
        Assert.Equal(1, (int)metrics.Custom["Result.Custom"].Value);
        Assert.Equal(100L, metrics.SkippedCount);
        Assert.Equal(50, (int)metrics.Custom["Proxy.Total"].Value);
        Assert.Equal(45, (int)metrics.Custom["Proxy.Alive"].Value);
        Assert.Equal(42.5, metrics.CpuUsage);
        Assert.Equal(256.0, metrics.MemoryUsage);
        Assert.NotNull(metrics.EndTime);
        Assert.True(propertyChangeCount > 0);
    }

    [Fact]
    public void IObservableMetrics_CorePropertiesAccessible_ViaInterface()
    {
        // Arrange
        IObservableMetrics metrics = new ExecutionMetrics(() => 50L);
        var execMetrics = (ExecutionMetrics)metrics;

        // Act & Assert
        metrics.PropertyChanged += (s, e) => { };
        
        Assert.Equal(0, metrics.RetriedCount);
        Assert.Equal(50L, metrics.SkippedCount);
        Assert.Equal(0, (int)execMetrics.Custom["Proxy.Total"].Value);
        Assert.Equal(0, (int)execMetrics.Custom["Proxy.Alive"].Value);
        Assert.Equal(0.0, metrics.CpuUsage);
        Assert.Equal(0.0, metrics.MemoryUsage);
        Assert.NotEqual(DateTime.MinValue, metrics.StartTime);
        Assert.Null(metrics.EndTime);
    }

    [Fact]
    public void CustomMetrics_AccessibleViaExecutionMetrics_NotInterface()
    {
        // Arrange
        IObservableMetrics interfaceMetrics = new ExecutionMetrics(() => 0L);
        var concreteMetrics = (ExecutionMetrics)interfaceMetrics;

        // Act
        concreteMetrics.Custom["TestMetric"].SetValue(42);

        // Assert
        Assert.Equal(42, (int)concreteMetrics.Custom["TestMetric"].Value);
    }

    #endregion
}
