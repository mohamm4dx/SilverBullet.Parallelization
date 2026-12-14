using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Tests for PriorityParallelizer and priority-based job scheduling.
/// Tests 80-85: Priority Queue Processing
/// </summary>
public sealed class PriorityQueueTests
{
    #region Test 80: High Priority Items Processed First
    [Fact]
    public async Task Test80_HighPriorityItemsProcessedFirst()
    {
        // Arrange
        const int itemCount = 50;
        var processedOrder = new List<int>();
        var lockObj = new object();

        var policy = PriorityPolicy.CreateStrict(); // No starvation prevention
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 1 // Sequential to ensure order
        };

        var parallelizer = new PriorityParallelizer<int, int>(options, policy);

        var jobs = new List<(JobContainer<int, int> Job, int Priority)>();

        // Add jobs with varying priorities
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            int priority;

            if (i <= 10)
                priority = 10; // High priority
            else if (i <= 30)
                priority = 5; // Medium priority
            else
                priority = 1; // Low priority

            var job = JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10, ctx.CancellationToken);

                lock (lockObj)
                {
                    processedOrder.Add(input);
                }

                return input * 2;
            });

            jobs.Add((job, priority));
        }

        // Enqueue in random order to test priority sorting
        var random = new Random(42);
        foreach (var item in jobs.OrderBy(x => random.Next()))
        {
            parallelizer.Enqueue(item.Job, item.Priority);
        }

        // Act
        await parallelizer.StartAsync();

        // Assert
        Assert.Equal(itemCount, processedOrder.Count);
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);

        // Verify high priority items (1-10) were processed first
        var firstTen = processedOrder.Take(10).ToList();
        Assert.All(firstTen, item => Assert.True(item >= 1 && item <= 10));

        // Verify low priority items (31-50) were processed last
        var lastTwenty = processedOrder.Skip(30).ToList();
        Assert.All(lastTwenty, item => Assert.True(item >= 31 && item <= 50));
    }
    #endregion

    #region Test 81: Multiple Priority Levels
    [Fact]
    public async Task Test81_MultiplePriorityLevels()
    {
        // Arrange
        const int itemsPerLevel = 5;
        var processedByPriority = new Dictionary<int, List<int>>();
        var lockObj = new object();

        var policy = PriorityPolicy.CreateStrict();
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };

        var parallelizer = new PriorityParallelizer<int, int>(options, policy);

        // Initialize tracking dictionary
        for (int p = 0; p <= 10; p++)
        {
            processedByPriority[p] = new List<int>();
        }

        var jobs = new List<(JobContainer<int, int> Job, int Priority)>();
        int counter = 1;

        // Add jobs for each priority level (0-10)
        for (int priority = 0; priority <= 10; priority++)
        {
            for (int i = 0; i < itemsPerLevel; i++)
            {
                var value = counter++;
                var currentPriority = priority;

                var job = JobContainer<int, int>.Create(value, async (input, ctx) =>
                {
                    await Task.Delay(5, ctx.CancellationToken);

                    lock (lockObj)
                    {
                        processedByPriority[currentPriority].Add(input);
                    }

                    return input * 2;
                });

                jobs.Add((job, currentPriority));
            }
        }

        // Enqueue in random order
        var random = new Random(42);
        foreach (var item in jobs.OrderBy(x => random.Next()))
        {
            parallelizer.Enqueue(item.Job, item.Priority);
        }

        // Act
        await parallelizer.StartAsync();

        // Assert
        Assert.Equal(itemsPerLevel * 11, parallelizer.Metrics.ProcessedCount);

        // Verify each priority level has correct count
        foreach (var kvp in processedByPriority)
        {
            Assert.Equal(itemsPerLevel, kvp.Value.Count);
        }
    }
    #endregion

    #region Test 82: Dynamic Priority Adjustment
    [Fact]
    public async Task Test82_DynamicPriorityAdjustment()
    {
        // Arrange
        const int itemCount = 20;
        var processedOrder = new List<int>();
        var lockObj = new object();

        var policy = PriorityPolicy.CreateStrict();
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 1 // Sequential
        };

        var parallelizer = new PriorityParallelizer<int, int>(options, policy);

        var jobs = new List<JobContainer<int, int>>();

        // Add jobs with low priority initially
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            var job = JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(10, ctx.CancellationToken);

                lock (lockObj)
                {
                    processedOrder.Add(input);
                }

                return input * 2;
            });

            jobs.Add(job);
            parallelizer.Enqueue(job, 1); // Low priority
        }

        // Update priority of specific jobs to high
        var prioritizedJobs = new[] { jobs[5], jobs[10], jobs[15] }; // Items 6, 11, 16
        foreach (var job in prioritizedJobs)
        {
            var updated = parallelizer.UpdatePriority(job, 10); // High priority
            Assert.True(updated);
        }

        // Act
        await parallelizer.StartAsync();

        // Assert
        Assert.Equal(itemCount, processedOrder.Count);

        // Verify prioritized items were processed first
        var firstThree = processedOrder.Take(3).ToList();
        Assert.Contains(6, firstThree);
        Assert.Contains(11, firstThree);
        Assert.Contains(16, firstThree);
    }
    #endregion

    #region Test 83: Starvation Prevention
    [Fact]
    public async Task Test83_StarvationPrevention()
    {
        // Arrange
        const int lowPriorityCount = 10;
        const int highPriorityCount = 100;
        var processedItems = new List<int>();
        var lockObj = new object();

        var policy = PriorityPolicy.CreateFair(); // Aggressive starvation prevention
        policy.StarvationThreshold = TimeSpan.FromMilliseconds(100);
        policy.PriorityBoostInterval = TimeSpan.FromMilliseconds(50);

        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 2
        };

        var parallelizer = new PriorityParallelizer<int, int>(options, policy);

        // Add low priority jobs first (they will wait longer)
        for (int i = 1; i <= lowPriorityCount; i++)
        {
            var value = i;
            var job = JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(20, ctx.CancellationToken);

                lock (lockObj)
                {
                    processedItems.Add(input);
                }

                return input * 2;
            });

            parallelizer.Enqueue(job, 1); // Low priority
        }

        // Add many high priority jobs
        for (int i = 1001; i <= 1000 + highPriorityCount; i++)
        {
            var value = i;
            var job = JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(20, ctx.CancellationToken);

                lock (lockObj)
                {
                    processedItems.Add(input);
                }

                return input * 2;
            });

            parallelizer.Enqueue(job, 10); // High priority
        }

        // Act
        await parallelizer.StartAsync();
        await Task.Delay(500, TestContext.Current.CancellationToken); // Wait for starvation prevention

        // Assert
        Assert.Equal(lowPriorityCount + highPriorityCount, parallelizer.Metrics.ProcessedCount);

        // Verify low priority items were eventually processed (not starved)
        var lowPriorityProcessed = processedItems.Where(x => x <= lowPriorityCount).ToList();
        Assert.Equal(lowPriorityCount, lowPriorityProcessed.Count);
    }
    #endregion

    #region Test 84: Fair Scheduling Under Load
    [Fact]
    public async Task Test84_FairSchedulingUnderLoad()
    {
        // Arrange
        const int itemCount = 50;
        var processedItems = new List<int>();
        var lockObj = new object();

        var policy = PriorityPolicy.CreateFair();
        policy.MaxLowPriorityWaitTime = TimeSpan.FromMilliseconds(200);

        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 3
        };

        var parallelizer = new PriorityParallelizer<int, int>(options, policy);

        // Add mixed priority jobs
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            int priority = (i % 3 == 0) ? 1 : 10; // Every 3rd item is low priority

            var job = JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(30, ctx.CancellationToken);

                lock (lockObj)
                {
                    processedItems.Add(input);
                }

                return input * 2;
            });

            parallelizer.Enqueue(job, priority);
        }

        // Act
        await parallelizer.StartAsync();
        await Task.Delay(500, TestContext.Current.CancellationToken); // Wait for fair scheduling

        // Assert
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);

        // Verify all low priority items were processed
        var lowPriorityItems = Enumerable.Range(1, itemCount).Where(x => x % 3 == 0).ToList();
        var lowPriorityProcessed = processedItems.Where(x => x % 3 == 0).ToList();
        Assert.Equal(lowPriorityItems.Count, lowPriorityProcessed.Count);
    }
    #endregion

    #region Test 85: Integration With Retry Logic
    [Fact]
    public async Task Test85_IntegrationWithRetryLogic()
    {
        // Arrange
        const int itemCount = 20;
        var processedItems = new List<int>();
        var attemptCounts = new Dictionary<int, int>();
        var lockObj = new object();

        var retryPolicy = new RetryPolicy
        {
            MaxRetries = 3,
            Delay = attempt => TimeSpan.FromMilliseconds(10 * Math.Pow(1.5, attempt - 1))
        };

        var priorityPolicy = PriorityPolicy.CreateBalanced();

        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            RetryPolicy = retryPolicy
        };

        var parallelizer = new PriorityParallelizer<int, int>(options, priorityPolicy);

        // Add jobs that fail on first attempt
        for (int i = 1; i <= itemCount; i++)
        {
            var value = i;
            int priority = (i <= 10) ? 10 : 1; // First half high priority

            var job = JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                lock (lockObj)
                {
                    if (!attemptCounts.ContainsKey(input))
                        attemptCounts[input] = 0;
                    attemptCounts[input]++;
                }

                await Task.Delay(10, ctx.CancellationToken);

                // Fail on first attempt for items divisible by 5
                if (input % 5 == 0 && attemptCounts[input] == 1)
                {
                    throw new InvalidOperationException($"Simulated failure for item {input}");
                }

                lock (lockObj)
                {
                    processedItems.Add(input);
                }

                return input * 2;
            });

            parallelizer.Enqueue(job, priority);
        }

        // Act
        await parallelizer.StartAsync();

        // Assert
        Assert.Equal(itemCount, processedItems.Count);
        Assert.Equal(itemCount, parallelizer.Metrics.ProcessedCount);

        // Verify items that failed were retried
        var itemsThatFailed = Enumerable.Range(1, itemCount).Where(x => x % 5 == 0).ToList();
        foreach (var item in itemsThatFailed)
        {
            Assert.True(attemptCounts[item] >= 2, $"Item {item} should have been retried");
        }

        // Verify high priority items were processed
        var highPriorityProcessed = processedItems.Where(x => x <= 10).ToList();
        Assert.Equal(10, highPriorityProcessed.Count);
    }
    #endregion
}
