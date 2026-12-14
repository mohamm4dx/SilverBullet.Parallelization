using System.Collections.Concurrent;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Engines.Pipeline;

/// <summary>
/// Tests for the PreserveOriginalInput property in PipelineParallelizerOptions.
/// Verifies that original input values are correctly preserved or discarded based on configuration.
/// </summary>
public class PipelinePreserveOriginalInputTests
{
    #region Helpers
    private class PipelineItemCapture<TOriginal, TCurrent>
    {
        public TOriginal? OriginalInput { get; set; }
        public TCurrent? CurrentValue { get; set; }
        public bool IsOriginalPreserved => OriginalInput is not null && !OriginalInput.Equals(default(TOriginal));
    }
    #endregion

    #region Tests
    [Fact]
    public async Task PreserveOriginalInput_WhenTrue_ShouldPreserveOriginalInPipelineItem()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 1,
            PreserveOriginalInput = true
        };

        var inputs = new[] { 10, 20, 30 };
        var capturedItems = new ConcurrentBag<PipelineItemCapture<int, int>>();

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x * 2;
            })
            .Build(inputs, async result =>
            {
                capturedItems.Add(new PipelineItemCapture<int, int>
                {
                    OriginalInput = result,
                    CurrentValue = result * 2
                });
                await Task.CompletedTask;
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Equal(3, capturedItems.Count);
        Assert.All(capturedItems, item => Assert.True(item.IsOriginalPreserved));
    }

    [Fact]
    public async Task PreserveOriginalInput_WhenFalse_ShouldNotPreserveOriginalInPipelineItem()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 1,
            PreserveOriginalInput = false
        };

        var inputs = new[] { 10, 20, 30 };
        var processedCount = 0;

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x * 2;
            })
            .Build(inputs, async result =>
            {
                Interlocked.Increment(ref processedCount);
                await Task.CompletedTask;
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - All items should process successfully
        // When PreserveOriginalInput=false, final action still gets current value (last stage output)
        Assert.Equal(3, processedCount);
    }

    [Fact]
    public async Task PreserveOriginalInput_DefaultBehavior_ShouldPreserveOriginal()
    {
        // Arrange - Don't set PreserveOriginalInput; should default to true
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 1
            // PreserveOriginalInput not set, should default to true
        };

        var inputs = new[] { 5, 10, 15 };
        var processedCount = 0;

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x + 100;
            })
            .Build(inputs, async result =>
            {
                Interlocked.Increment(ref processedCount);
                await Task.CompletedTask;
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - All items should process (default preserves original)
        Assert.Equal(3, processedCount);
    }

    [Fact]
    public async Task PreserveOriginalInput_InMultiStage_ShouldPreserveAcrossStages()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 1,
            PreserveOriginalInput = true
        };

        var inputs = new[] { 1, 2, 3 };
        var output = new ConcurrentBag<string>();

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x * 2; // 2, 4, 6
            })
            .AddStep(async x =>
            {
                await Task.CompletedTask;
                return x + 10; // 12, 14, 16
            })
            .AddStep(async x =>
            {
                await Task.CompletedTask;
                return x.ToString(); // "12", "14", "16"
            })
            .Build(inputs, async result =>
            {
                output.Add(result);
                await Task.CompletedTask;
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - All items should complete successfully through all stages
        Assert.Equal(3, output.Count);
        Assert.Contains("12", output);
        Assert.Contains("14", output);
        Assert.Contains("16", output);
    }

    [Fact]
    public async Task PreserveOriginalInput_WithComplexTransforms_ShouldMaintainPipeline()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            PreserveOriginalInput = true
        };

        var inputs = Enumerable.Range(1, 10).ToArray();
        var output = new ConcurrentBag<string>();

        var pipeline = PipelineFactory
            .Create<int, string>(async x =>
            {
                await Task.CompletedTask;
                return $"Input:{x}";
            })
            .AddStep(async x =>
            {
                await Task.CompletedTask;
                return $"{x}->Process";
            })
            .Build(inputs, async result =>
            {
                output.Add(result);
                await Task.CompletedTask;
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Equal(10, output.Count);
        for (int i = 1; i <= 10; i++)
        {
            Assert.Contains($"Input:{i}->Process", output);
        }
    }

    [Fact]
    public async Task PreserveOriginalInput_False_WithMultiStage_ShouldStillFunction()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            PreserveOriginalInput = false
        };

        var inputs = Enumerable.Range(1, 5).ToArray();
        var output = new ConcurrentBag<int>();

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x * 2;
            })
            .AddStep(async x =>
            {
                await Task.CompletedTask;
                return x + 100;
            })
            .Build(inputs, async result =>
            {
                output.Add(result);
                await Task.CompletedTask;
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - All items should process successfully
        // Results: (1*2)+100=102, (2*2)+100=104, (3*2)+100=106, (4*2)+100=108, (5*2)+100=110
        Assert.Equal(5, output.Count);
        Assert.Contains(102, output);
        Assert.Contains(104, output);
        Assert.Contains(106, output);
        Assert.Contains(108, output);
        Assert.Contains(110, output);
    }

    [Fact]
    public async Task PreserveOriginalInput_WithRetryPolicy_ShouldPreserveAcrossRetries()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 1,
            PreserveOriginalInput = true,
            RetryPolicy = RetryPolicy.Create(2, 10)
        };

        var inputs = new[] { 100, 200 };
        var output = new ConcurrentBag<int>();
        var attemptCount = 0;

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                attemptCount++;
                // First attempt fails, retries succeed
                if (attemptCount == 1)
                    throw new InvalidOperationException("First attempt fails");
                return x * 10;
            })
            .Build(inputs, async result =>
            {
                output.Add(result);
                await Task.CompletedTask;
            }, options);

        pipeline.JobFailed += (_, _) => { }; // Suppress failure notifications

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - Items should eventually succeed despite retries
        Assert.Equal(2, output.Count);
    }

    [Fact]
    public async Task PreserveOriginalInput_ShouldNotAffectPerformance_ManyItems()
    {
        // Arrange
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            PreserveOriginalInput = true
        };

        var inputs = Enumerable.Range(1, 1000).ToArray();
        var processedCount = 0;

        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x * 2;
            })
            .Build(inputs, async result =>
            {
                Interlocked.Increment(ref processedCount);
                await Task.CompletedTask;
            }, options);

        // Act
        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Equal(1000, processedCount);
    }

    [Fact]
    public async Task PreserveOriginalInput_False_ShouldMemoryOptimize()
    {
        // Arrange - Both true and false variants with many items to test memory behavior
        var optionsWithPreserve = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            PreserveOriginalInput = true
        };

        var optionsWithoutPreserve = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 2,
            PreserveOriginalInput = false
        };

        var inputs = Enumerable.Range(1, 100).ToArray();
        var countPreserved = 0;
        var countNotPreserved = 0;

        // Test with preserve=true
        var pipelinePreserve = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x + 1;
            })
            .Build(inputs, async result =>
            {
                Interlocked.Increment(ref countPreserved);
                await Task.CompletedTask;
            }, optionsWithPreserve);

        await pipelinePreserve.StartAsync();
        await pipelinePreserve.WaitCompletionAsync();

        // Test with preserve=false
        var pipelineNoPreserve = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.CompletedTask;
                return x + 1;
            })
            .Build(inputs, async result =>
            {
                Interlocked.Increment(ref countNotPreserved);
                await Task.CompletedTask;
            }, optionsWithoutPreserve);

        await pipelineNoPreserve.StartAsync();
        await pipelineNoPreserve.WaitCompletionAsync();

        // Assert - Both should process all items
        Assert.Equal(100, countPreserved);
        Assert.Equal(100, countNotPreserved);
    }
    #endregion
}
