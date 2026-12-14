using System.Collections.Concurrent;
using System.Threading.Channels;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Engines.Pipeline;

/// <summary>
/// Tests for Auto-registration of stage metrics in OptionalMetrics.
/// Verifies that PipelineParallelizer automatically registers stage metrics in the OptionalMetrics registry.
/// </summary>
public class StageMetricsAutoRegistrationTests
{
    #region Auto-Registration Tests

    [Fact]
    public async Task PipelineParallelizer_WithStageMetricsEnabled_AutoRegistersStageMetrics()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        // Act
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - Check that stage metrics are registered
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.EntryTransformStage.ItemsProcessed"));
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.EntryTransformStage.ItemsFailed"));
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.EntryTransformStage.SuccessRate"));
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.EntryTransformStage.AverageLatencyMs"));
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.EntryTransformStage.QueueDepth"));
    }

    [Fact]
    public async Task PipelineParallelizer_WithStageMetricsDisabled_DoesNotAutoRegisterStageMetrics()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = false,
            MaxDegreeOfParallelism = 2
        };

        // Act
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - Stage metrics should not be registered
        Assert.False(pipeline.OptionalMetrics.HasMetric("Stage.EntryTransformStage.ItemsProcessed"));
        Assert.False(pipeline.OptionalMetrics.HasMetric("Stage.ActionStage.ItemsProcessed"));
    }

    [Fact]
    public async Task PipelineParallelizer_RegistersMetricsForAllStages()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<string>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        // Act - Build pipeline with 3 stages (EntryTransform, Transform_1, Transform_2, Action)
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(5);
                return x * 2;
            }, options)
            .AddStep(async x =>
            {
                await Task.Delay(5);
                return x + 10;
            })
            .AddStep(async x =>
            {
                await Task.Delay(5);
                return x.ToString();
            })
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - All stages should have metrics registered
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.EntryTransformStage.ItemsProcessed"));
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.TransformStage_1.ItemsProcessed"));
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.TransformStage_2.ItemsProcessed"));
        Assert.True(pipeline.OptionalMetrics.HasMetric("Stage.ActionStage.ItemsProcessed"));
    }

    #endregion

    #region Metric Value Tests

    [Fact]
    public async Task StageMetrics_ItemsProcessed_ReflectsActualProcessedCount()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        var processed = pipeline.OptionalMetrics.GetValue<long>("Stage.EntryTransformStage.ItemsProcessed");
        Assert.Equal(5, processed);
    }

    [Fact]
    public async Task StageMetrics_ItemsFailed_ReflectsActualFailedCount()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(5);
                if (x == 3) throw new InvalidOperationException("Test failure");
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        var failed = pipeline.OptionalMetrics.GetValue<long>("Stage.EntryTransformStage.ItemsFailed");
        Assert.Equal(1, failed);
    }

    [Fact]
    public async Task StageMetrics_SuccessRate_CalculatesCorrectly()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(5);
                if (x == 3) throw new InvalidOperationException("Test failure");
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        var successRate = pipeline.OptionalMetrics.GetValue<double>("Stage.EntryTransformStage.SuccessRate");
        Assert.Equal(80.0, successRate); // 4 out of 5 succeeded = 80%
    }

    [Fact]
    public async Task StageMetrics_AverageLatencyMs_IsNonNegative()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        var avgLatency = pipeline.OptionalMetrics.GetValue<double>("Stage.EntryTransformStage.AverageLatencyMs");
        Assert.True(avgLatency >= 0.0);
    }

    #endregion

    #region Category Tests

    [Fact]
    public async Task StageMetrics_AllRegisteredWithPerformanceCategory()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Act
        var performanceMetrics = pipeline.OptionalMetrics.GetAllMetadata(MetricCategory.Performance);

        // Assert - All stage metrics should be in Performance category
        Assert.Contains(performanceMetrics, m => m.Key == "Stage.EntryTransformStage.ItemsProcessed");
        Assert.Contains(performanceMetrics, m => m.Key == "Stage.EntryTransformStage.ItemsFailed");
        Assert.Contains(performanceMetrics, m => m.Key == "Stage.EntryTransformStage.SuccessRate");
        Assert.Contains(performanceMetrics, m => m.Key == "Stage.EntryTransformStage.AverageLatencyMs");
        Assert.Contains(performanceMetrics, m => m.Key == "Stage.EntryTransformStage.QueueDepth");
    }

    #endregion

    #region Query Tests

    [Fact]
    public async Task StageMetrics_CanQueryByPrefix()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Act
        var allMetrics = pipeline.OptionalMetrics.GetAllMetadata();
        var stageMetrics = allMetrics.Where(m => m.Key.StartsWith("Stage.")).ToList();

        // Assert - Should have exactly 10 stage metrics (5 metrics × 2 stages)
        Assert.Equal(10, stageMetrics.Count);
    }

    [Fact]
    public async Task StageMetrics_CanAccessViaGetMetadata()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Act
        var metadata = pipeline.OptionalMetrics.GetMetadata("Stage.EntryTransformStage.ItemsProcessed");

        // Assert
        Assert.NotNull(metadata);
        Assert.Equal("Stage.EntryTransformStage.ItemsProcessed", metadata.Name);
        Assert.Equal(MetricCategory.Performance, metadata.Category);
        Assert.Contains("successfully processed", metadata.Description);
    }

    #endregion

    #region Integration with Existing API Tests

    [Fact]
    public async Task StageMetrics_OptionalMetricsMatchGetStageMetricsAPI()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Act - Get metrics via both APIs
        var stageSnapshot = pipeline.GetStageMetrics("EntryTransformStage");
        var optionalProcessed = pipeline.OptionalMetrics.GetValue<long>("Stage.EntryTransformStage.ItemsProcessed");
        var optionalFailed = pipeline.OptionalMetrics.GetValue<long>("Stage.EntryTransformStage.ItemsFailed");
        var optionalSuccessRate = pipeline.OptionalMetrics.GetValue<double>("Stage.EntryTransformStage.SuccessRate");

        // Assert - Both APIs should return the same values
        Assert.NotNull(stageSnapshot);
        Assert.Equal(stageSnapshot.ItemsProcessed, optionalProcessed);
        Assert.Equal(stageSnapshot.ItemsFailed, optionalFailed);
        Assert.Equal(stageSnapshot.SuccessRate, optionalSuccessRate);
    }

    [Fact]
    public void StageMetrics_OptionalMetricsAvailableBeforeExecution()
    {
        // Arrange
        var items = new[] { 1, 2, 3, 4, 5 };
        var options = new PipelineParallelizerOptions
        {
            EnableStageMetrics = true,
            MaxDegreeOfParallelism = 2
        };

        // Act - Create pipeline but don't execute yet
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10);
                return x * 2;
            }, options)
            .Build(items, async result =>
            {
                await Task.CompletedTask;
            });

        // Assert - OptionalMetrics should exist (empty until execution)
        Assert.NotNull(pipeline.OptionalMetrics);
        Assert.Empty(pipeline.OptionalMetrics.GetAllMetadata());
    }

    #endregion
}
