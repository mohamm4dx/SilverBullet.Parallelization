using System.Collections.Concurrent;

namespace SilverBullet.Parallelization.Tests.Engines.Pipeline;

/// <summary>
/// Phase 3 - Checkpoint 5: PipelineParallelizer Core Tests (Tests 61-66)
/// Validates single/multi-stage pipelines and core execution behavior.
/// </summary>
public class PipelineParallelizerCoreTests
{
    #region Test 61: Single-Stage Pipeline Execution
    [Fact]
    public async Task Test61_SingleStagePipeline_ExecutesCorrectly()
    {
        // Arrange
        var input = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();

        // Act - Create pipeline: input → transform (x * 2) → collect
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(10); // Simulate work
                return x * 2;
            })
            .Build(input, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert
        Assert.Equal(5, output.Count);
        Assert.Equal(new[] { 2, 4, 6, 8, 10 }, output.OrderBy(x => x));

        var metrics = pipeline.Metrics;
        Assert.Equal(5, metrics.ProcessedCount);
    }
    #endregion

    #region Test 62: Multi-Stage Pipeline (Transform Chain)
    [Fact]
    public async Task Test62_MultiStagePipeline_TransformsCorrectly()
    {
        // Arrange
        var input = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<string>();

        // Act - Pipeline: input → step1 (x * 2) → step2 (x + 10) → step3 (ToString) → collect
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(5);
                return x * 2;
            })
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
            .Build(input, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - Verify transformation: (x * 2) + 10 → ToString
        // Input: [1, 2, 3, 4, 5]
        // Step1: [2, 4, 6, 8, 10]
        // Step2: [12, 14, 16, 18, 20]
        // Step3: ["12", "14", "16", "18", "20"]
        Assert.Equal(5, output.Count);
        Assert.Equal(new[] { "12", "14", "16", "18", "20" }, output.OrderBy(x => x));

        var metrics = pipeline.Metrics;
        Assert.Equal(5, metrics.ProcessedCount);
    }
    #endregion

    #region Test 63: ItemPassedStage Event Firing
    [Fact]
    public async Task Test63_ItemPassedStage_EventFiresCorrectly()
    {
        // Arrange
        var input = new[] { 1, 2, 3 };
        var eventsFired = new ConcurrentBag<(string StageName, int Item)>();
        var output = new ConcurrentBag<string>();

        // Act - 3-stage pipeline with event tracking
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(5);
                return x * 2;
            })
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
            .Build(input, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        // Subscribe to ItemPassedStage event
        pipeline.ItemPassedStage += (sender, e) =>
        {
            eventsFired.Add((e.StageName, e.Item));
        };

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - Events should fire for EntryTransformStage and TransformStage (not ActionStage)
        Assert.Equal(9, eventsFired.Count); // 3 items × 3 stages (entry + 2 transform stages)

        // Verify each item passes through all stages
        var item1Events = eventsFired.Where(e => e.Item == 1).ToList();
        var item2Events = eventsFired.Where(e => e.Item == 2).ToList();
        var item3Events = eventsFired.Where(e => e.Item == 3).ToList();

        Assert.Equal(3, item1Events.Count);
        Assert.Equal(3, item2Events.Count);
        Assert.Equal(3, item3Events.Count);

        // Verify stage names (EntryTransformStage and TransformStage)
        Assert.Contains(eventsFired, e => e.StageName.Contains("EntryTransformStage"));
        Assert.Contains(eventsFired, e => e.StageName.Contains("TransformStage"));
    }
    #endregion

    #region Test 64: Pipeline with Errors in Stages
    [Fact]
    public async Task Test64_PipelineWithErrors_HandlesFailuresCorrectly()
    {
        // Arrange
        var input = new[] { 1, 2, 3, 4, 5 };
        var output = new ConcurrentBag<int>();
        var failedItems = new ConcurrentBag<int>();
        var succeededItems = new ConcurrentBag<int>();

        // Act - Stage 2 throws exception for even numbers
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(5);
                return x * 2;
            })
            .AddStep(async x =>
            {
                await Task.Delay(5);

                // Fail on even numbers (original input 2 and 4 → transformed to 4 and 8)
                if (x % 4 == 0) // 4 and 8 are divisible by 4
                    throw new InvalidOperationException($"Failed on value {x}");

                return x + 10;
            })
            .Build(input, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        // Subscribe to events
        pipeline.JobFailed += (sender, e) =>
        {
            if (e.Input is int failedInput)
                failedItems.Add(failedInput);
        };

        pipeline.JobSucceeded += (sender, e) =>
        {
            if (e.Input is int succeededInput)
                succeededItems.Add(succeededInput);
        };

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - Items 2, 4 should fail (become 4, 8 after first transform, fail in second stage)
        Assert.Equal(2, failedItems.Count);
        Assert.Contains(2, failedItems);
        Assert.Contains(4, failedItems);

        // Items 1, 3, 5 should succeed
        Assert.Equal(3, succeededItems.Count);
        Assert.Contains(1, succeededItems);
        Assert.Contains(3, succeededItems);
        Assert.Contains(5, succeededItems);

        // Verify metrics
        var metrics = pipeline.Metrics;
        Assert.Equal(5, metrics.ProcessedCount);        // Output should contain only successful results: 12, 16, 20 (from 1*2+10, 3*2+10, 5*2+10)
        Assert.Equal(3, output.Count);
        Assert.Equal(new[] { 12, 16, 20 }, output.OrderBy(x => x));
    }
    #endregion

    #region Test 65: Final Action Execution
    [Fact]
    public async Task Test65_FinalAction_ExecutesInCorrectOrder()
    {
        // Arrange - Use distinct delays per item to verify parallel execution
        var input = new[] { 1, 2, 3, 4, 5 };
        var executionOrder = new ConcurrentBag<(int Value, DateTime Timestamp)>();

        // Act - Track execution order and completion
        var options = new PipelineParallelizerOptions
        {
            MaxDegreeOfParallelism = 5,
            PerStageMaxDegreeOfParallelism = 5  // Enable parallel final action processing
        };
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                // No delay - quick transform
                return x * 2;
            }, options)
            .Build(input, async result =>
            {
                // Each item has different delay to verify parallel execution
                int delayMs = result switch
                {
                    2 => 300,   // Item 1 → 300ms
                    4 => 100,   // Item 2 → 100ms
                    6 => 200,   // Item 3 → 200ms
                    8 => 50,    // Item 4 → 50ms (fastest)
                    10 => 150,  // Item 5 → 150ms
                    _ => 100
                };
                await Task.Delay(delayMs);
                executionOrder.Add((result, DateTime.UtcNow));
            });

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - All items reached final action
        Assert.Equal(5, executionOrder.Count);

        var values = executionOrder.Select(x => x.Value).OrderBy(x => x).ToArray();
        Assert.Equal(new[] { 2, 4, 6, 8, 10 }, values);

        // Verify items completed at different times (proving parallel execution)
        // If truly parallel: item 4 (50ms) should finish first, item 1 (300ms) should finish last
        var ordered = executionOrder.OrderBy(x => x.Timestamp).ToArray();
        var firstItem = ordered[0].Value;
        var lastItem = ordered[ordered.Length - 1].Value;
        var timeDiff = (ordered[ordered.Length - 1].Timestamp - ordered[0].Timestamp).TotalMilliseconds;

        Assert.True(timeDiff > 100,
            $"If parallel: should see >100ms spread (300ms - 50ms). Got {timeDiff:F0}ms. First: {firstItem}, Last: {lastItem}");
    }
    #endregion

    #region Test 66: Metrics Tracking Through Pipeline
    [Fact]
    public async Task Test66_MetricsTracking_AccurateWithMixedOutcomes()
    {
        // Arrange
        var input = Enumerable.Range(1, 20).ToArray();
        var output = new ConcurrentBag<int>();
        var jobSucceededCount = 0;
        var jobFailedCount = 0;

        // Act - Fail on multiples of 3
        var pipeline = PipelineFactory
            .Create<int, int>(async x =>
            {
                await Task.Delay(5);

                if (x % 3 == 0)
                    throw new InvalidOperationException($"Failed on {x}");

                return x * 2;
            })
            .Build(input, async result =>
            {
                await Task.CompletedTask;
                output.Add(result);
            });

        // Track events
        pipeline.JobSucceeded += (sender, e) => Interlocked.Increment(ref jobSucceededCount);
        pipeline.JobFailed += (sender, e) => Interlocked.Increment(ref jobFailedCount);

        await pipeline.StartAsync();
        await pipeline.WaitCompletionAsync();

        // Assert - Verify metrics consistency
        var metrics = pipeline.Metrics;

        Assert.Equal(20, metrics.ProcessedCount);

        // Expected failures: 3, 6, 9, 12, 15, 18 (6 items)
        Assert.Equal(6, jobFailedCount);

        // Expected successes: 14 items
        Assert.Equal(14, jobSucceededCount);

        // Output count should match successful count
        Assert.Equal(14, output.Count);
    }
    #endregion
}
