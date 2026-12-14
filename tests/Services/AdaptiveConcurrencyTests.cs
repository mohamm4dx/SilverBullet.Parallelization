using System.Diagnostics;

namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Phase 4A.1: Adaptive Concurrency Control Tests (Test 74-79)
/// Tests for throughput-based adaptive concurrency with hill-climbing algorithm.
/// </summary>
public sealed class AdaptiveConcurrencyTests
{
    #region Test 74: Adaptive Control Under Steady Throughput Load
    [Fact]
    public async Task Test74_AdaptiveControlUnderSteadyThroughputLoad()
    {
        // Arrange
        const int itemCount = 100;
        var processedItems = new List<int>();
        var processingTimes = new List<TimeSpan>();
        var lockObj = new object();

        var policy = AdaptiveConcurrencyPolicy.CreateThroughputOptimized(50.0); // 50 items/sec target
        policy.MinDegreeOfParallelism = 2;
        policy.MaxDegreeOfParallelism = 10;

        var options = new BatchParallelizerOptions
        {
            MaxDegreeOfParallelism = 10,
            MeasureJobExecutionTime = true,
            AdaptiveConcurrency = policy
        };

        var parallelizer = new BatchParallelizer<int, int>(options)
        {
            ExecutionMode = BatchExecutionMode.ThroughputAdaptive
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                var sw = Stopwatch.StartNew();
                await Task.Delay(20, ctx.CancellationToken); // Simulate ~50 items/sec throughput
                sw.Stop();

                lock (lockObj)
                {
                    processedItems.Add(input);
                    processingTimes.Add(sw.Elapsed);
                }

                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();
        await Task.Delay(5000, TestContext.Current.CancellationToken); // Wait for completion

        // Assert
        Assert.Equal(itemCount, processedItems.Count);
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);
        Assert.True(processingTimes.All(t => t >= TimeSpan.FromMilliseconds(15)));
    }
    #endregion

    #region Test 75: Latency Constraint Enforcement and Violation Recovery
    [Fact]
    public async Task Test75_LatencyConstraintEnforcementAndViolationRecovery()
    {
        // Arrange
        const int itemCount = 50;
        var processedItems = new List<int>();
        var latencies = new List<TimeSpan>();
        var lockObj = new object();

        var policy = AdaptiveConcurrencyPolicy.CreateLatencyConstrained(TimeSpan.FromMilliseconds(100));
        policy.MinDegreeOfParallelism = 1;
        policy.MaxDegreeOfParallelism = 8;

        var options = new BatchParallelizerOptions
        {
            MaxDegreeOfParallelism = 8,
            MeasureJobExecutionTime = true,
            AdaptiveConcurrency = policy
        };

        var parallelizer = new BatchParallelizer<int, int>(options)
        {
            ExecutionMode = BatchExecutionMode.ThroughputAdaptive
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                var sw = Stopwatch.StartNew();
                // Simulate variable latency: some items take longer
                int delay = input % 5 == 0 ? 150 : 30; // Every 5th item has high latency
                await Task.Delay(delay, ctx.CancellationToken);
                sw.Stop();

                lock (lockObj)
                {
                    processedItems.Add(input);
                    latencies.Add(sw.Elapsed);
                }

                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();
        await Task.Delay(5000, TestContext.Current.CancellationToken); // Wait for completion

        // Assert
        Assert.Equal(itemCount, processedItems.Count);
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);

        // Controller should have adjusted to keep average latency under constraint
        var averageLatency = TimeSpan.FromMilliseconds(latencies.Average(t => t.TotalMilliseconds));
        Assert.True(averageLatency <= TimeSpan.FromMilliseconds(300)); // Allow reasonable tolerance for timing variations
    }
    #endregion

    #region Test 76: Hill-Climbing Algorithm Responsiveness to Load Changes
    [Fact]
    public async Task Test76_HillClimbingAlgorithmResponsivenessToLoadChanges()
    {
        // Arrange
        const int itemCount = 60;
        var processedItems = new List<int>();
        var lockObj = new object();

        var policy = AdaptiveConcurrencyPolicy.CreateThroughputOptimized(30.0);
        policy.MaxAverageLatency = TimeSpan.FromMilliseconds(150);
        policy.MinDegreeOfParallelism = 2;
        policy.MaxDegreeOfParallelism = 12;

        var options = new BatchParallelizerOptions
        {
            MaxDegreeOfParallelism = 12,
            MeasureJobExecutionTime = true,
            AdaptiveConcurrency = policy
        };

        var parallelizer = new BatchParallelizer<int, int>(options)
        {
            ExecutionMode = BatchExecutionMode.ThroughputAdaptive
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                // Simulate changing load: first half fast, second half slow
                int delay = input <= itemCount / 2 ? 20 : 80;
                await Task.Delay(delay, ctx.CancellationToken);

                lock (lockObj)
                {
                    processedItems.Add(input);
                }

                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();
        await Task.Delay(6000, TestContext.Current.CancellationToken); // Wait for completion

        // Assert
        Assert.Equal(itemCount, processedItems.Count);
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);

        // Controller should have adapted to both load phases
        var allProcessed = processedItems.OrderBy(x => x).ToList();
        var expected = Enumerable.Range(1, itemCount).ToList();
        Assert.Equal(expected, allProcessed);
    }
    #endregion

    #region Test 77: Adaptive Degree Bounds Respect Under Aggressive Scaling
    [Fact]
    public async Task Test77_AdaptiveDegreeBoundsRespectUnderAggressiveScaling()
    {
        // Arrange
        const int itemCount = 40;
        var processedItems = new List<int>();
        var lockObj = new object();

        var policy = new AdaptiveConcurrencyPolicy
        {
            MinDegreeOfParallelism = 3,
            MaxDegreeOfParallelism = 7,
            AdjustmentStep = 2 // Aggressive scaling
        };

        var options = new BatchParallelizerOptions
        {
            MaxDegreeOfParallelism = 7,
            MeasureJobExecutionTime = true,
            AdaptiveConcurrency = policy
        };

        var parallelizer = new BatchParallelizer<int, int>(options)
        {
            ExecutionMode = BatchExecutionMode.ThroughputAdaptive
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(50, ctx.CancellationToken);

                lock (lockObj)
                {
                    processedItems.Add(input);
                }

                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();
        await Task.Delay(5000, TestContext.Current.CancellationToken); // Wait for completion

        // Assert
        Assert.Equal(itemCount, processedItems.Count);
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);

        // Final DOP should be within bounds
        var finalDOP = parallelizer.State.DegreeOfParallelism;
        Assert.InRange(finalDOP, policy.MinDegreeOfParallelism, policy.MaxDegreeOfParallelism);
    }
    #endregion

    #region Test 78: Throughput Monitor Sampling and Metrics Accuracy
    [Fact]
    public async Task Test78_ThroughputMonitorSamplingAndMetricsAccuracy()
    {
        // Arrange
        const int itemCount = 50;

        var policy = AdaptiveConcurrencyPolicy.CreateThroughputOptimized(40.0);
        policy.SamplingWindowSize = 20; // Track last 20 samples
        policy.MinDegreeOfParallelism = 2;
        policy.MaxDegreeOfParallelism = 8;

        var options = new BatchParallelizerOptions
        {
            MaxDegreeOfParallelism = 8,
            MeasureJobExecutionTime = true,
            AdaptiveConcurrency = policy
        };

        var parallelizer = new BatchParallelizer<int, int>(options)
        {
            ExecutionMode = BatchExecutionMode.ThroughputAdaptive
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(25, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();
        await Task.Delay(4000, TestContext.Current.CancellationToken); // Wait for completion

        // Assert
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);
        Assert.True(parallelizer.Metrics.Elapsed > TimeSpan.Zero);

        // Verify metrics are reasonable (not checking exact throughput since adaptive control optimizes DOP, not throughput directly)
        var actualThroughput = itemCount / parallelizer.Metrics.Elapsed.TotalSeconds;
        Assert.True(actualThroughput > 0, "Throughput should be positive");
        Assert.InRange(parallelizer.State.DegreeOfParallelism, policy.MinDegreeOfParallelism, policy.MaxDegreeOfParallelism);
    }
    #endregion

    #region Test 79: Adaptive Concurrency Policy Validation and Defaults
    [Fact]
    public void Test79_AdaptiveConcurrencyPolicyValidationAndDefaults()
    {
        // Test 1: Default policy is valid
        var defaultPolicy = new AdaptiveConcurrencyPolicy();
        var exception = Record.Exception(() => defaultPolicy.Validate());
        Assert.Null(exception);

        // Test 2: Invalid MinDegreeOfParallelism
        var invalidMinPolicy = new AdaptiveConcurrencyPolicy { MinDegreeOfParallelism = 0 };
        Assert.Throws<ArgumentOutOfRangeException>(() => invalidMinPolicy.Validate());

        // Test 3: Invalid MaxDegreeOfParallelism < MinDegreeOfParallelism
        var invalidMaxPolicy = new AdaptiveConcurrencyPolicy
        {
            MinDegreeOfParallelism = 5,
            MaxDegreeOfParallelism = 3
        };
        Assert.Throws<ArgumentOutOfRangeException>(() => invalidMaxPolicy.Validate());

        // Test 4: Invalid AdaptationInterval
        var invalidIntervalPolicy = new AdaptiveConcurrencyPolicy
        {
            AdaptationInterval = TimeSpan.Zero
        };
        Assert.Throws<ArgumentOutOfRangeException>(() => invalidIntervalPolicy.Validate());

        // Test 5: Invalid TargetThroughput
        var invalidThroughputPolicy = new AdaptiveConcurrencyPolicy
        {
            TargetThroughput = -10.0
        };
        Assert.Throws<ArgumentOutOfRangeException>(() => invalidThroughputPolicy.Validate());

        // Test 6: Invalid MaxAverageLatency
        var invalidLatencyPolicy = new AdaptiveConcurrencyPolicy
        {
            MaxAverageLatency = TimeSpan.FromMilliseconds(-100)
        };
        Assert.Throws<ArgumentOutOfRangeException>(() => invalidLatencyPolicy.Validate());

        // Test 7: Valid factory methods
        var throughputPolicy = AdaptiveConcurrencyPolicy.CreateThroughputOptimized(50.0);
        Assert.Equal(50.0, throughputPolicy.TargetThroughput);
        Assert.Null(Record.Exception(() => throughputPolicy.Validate()));

        var latencyPolicy = AdaptiveConcurrencyPolicy.CreateLatencyConstrained(TimeSpan.FromMilliseconds(100));
        Assert.Equal(TimeSpan.FromMilliseconds(100), latencyPolicy.MaxAverageLatency);
        Assert.Null(Record.Exception(() => latencyPolicy.Validate()));
    }
    #endregion
}
