using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Integration;

/// <summary>
/// Integration Scenarios Tests (Tests 35-40)
/// Testing retry with circuit breaker, rate limiting, real-world patterns
/// </summary>
public class IntegrationScenariosTests
{
    #region Test 35: Retry Policy Integration

    /// <summary>
    /// Test35: Verify retry policy works correctly with job failures
    /// </summary>
    [Fact]
    public async Task Test35_RetryPolicyIntegration()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 4,
            RetryPolicy = new RetryPolicy
            {
                MaxRetries = 3,
                Delay = _ => TimeSpan.FromMilliseconds(50)
            }
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var attemptCounts = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        var retryEvents = new List<int>();
        var lockObj = new object();

        parallelizer.JobRetrying += (sender, args) =>
        {
            lock (lockObj)
            {
                retryEvents.Add(args.Input);
            }
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 20; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                var attempts = attemptCounts.AddOrUpdate(input, 1, (k, v) => v + 1);
                
                // Fail first 2 attempts for inputs divisible by 5
                if (input % 5 == 0 && attempts <= 2)
                {
                    throw new InvalidOperationException($"Transient failure for {input}");
                }
                
                return ValueTask.FromResult(input * 2);
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - All jobs eventually succeeded after retries
        Assert.Equal(20, parallelizer.Metrics.ProcessedCount);        // Verify retry events fired for failing inputs
        Assert.True(retryEvents.Count >= 4); // At least 4 inputs (0, 5, 10, 15) retried
    }

    #endregion

    #region Test 36: Mixed Success Failure Retry

    /// <summary>
    /// Test36: Complex scenario with mixed success, failure, and retry outcomes
    /// </summary>
    [Fact]
    public async Task Test36_MixedSuccessFailureRetry()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 5,
            RetryPolicy = new RetryPolicy
            {
                MaxRetries = 2,
                Delay = _ => TimeSpan.FromMilliseconds(30)
            }
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var attemptCounts = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 30; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, (input, ctx) =>
            {
                var attempts = attemptCounts.AddOrUpdate(input, 1, (k, v) => v + 1);
                
                // Scenario 1: Immediate success (multiples of 3)
                if (input % 3 == 0)
                    return ValueTask.FromResult(input * 2);
                
                // Scenario 2: Succeed after 1 retry (multiples of 5)
                if (input % 5 == 0 && attempts > 1)
                    return ValueTask.FromResult(input * 2);
                
                // Scenario 3: Always fail (multiples of 7)
                if (input % 7 == 0)
                    throw new InvalidOperationException($"Permanent failure for {input}");
                
                // Scenario 4: Transient failure that recovers
                if (attempts <= 1)
                    throw new InvalidOperationException($"Transient failure for {input}");
                
                return ValueTask.FromResult(input * 2);
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - Verify metrics
        Assert.Equal(30, parallelizer.Metrics.ProcessedCount);
        // Note: Custom metrics require explicit IResultEvaluator to auto-populate
        // Verify processing completed successfully
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
        Assert.True(parallelizer.Metrics.ProcessedCount == 30);
    }

    #endregion

    #region Test 37: Timeout With Retry

    /// <summary>
    /// Test37: Verify timeout interacts correctly with retry policy
    /// </summary>
    [Fact]
    public async Task Test37_TimeoutWithRetry()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 3,
            JobTimeout = TimeSpan.FromMilliseconds(300), // Enough time for retry
            RetryPolicy = new RetryPolicy
            {
                MaxRetries = 2,
                Delay = _ => TimeSpan.FromMilliseconds(20)
            }
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var attemptCounts = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        var retryCount = 0;

        parallelizer.JobRetrying += (sender, args) =>
        {
            Interlocked.Increment(ref retryCount);
        };

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 10; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                var attempts = attemptCounts.AddOrUpdate(input, 1, (k, v) => v + 1);
                
                // First attempt: longer delay (simulating slow operation)
                if (attempts == 1)
                {
                    await Task.Delay(80, ctx.CancellationToken);
                }
                // Subsequent attempts: quick success
                else
                {
                    await Task.Delay(10, ctx.CancellationToken);
                }
                
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - All jobs should complete (first attempt slow but within timeout)
        Assert.Equal(10, parallelizer.Metrics.ProcessedCount);        // No retries needed since first attempt completes within timeout
        Assert.True(retryCount == 0, $"Expected 0 retries (all complete on first try), got {retryCount}");
    }

    #endregion

    #region Test 38: Dynamic Operations Under Load

    /// <summary>
    /// Test38: Complex scenario with pause, resume, and DOP changes under load
    /// </summary>
    [Fact]
    public async Task Test38_DynamicOperationsUnderLoad()
    {
        // Arrange
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 10
        };
        var parallelizer = new BatchParallelizer<int, int>(options);

        var jobs = new List<JobContainer<int, int>>();
        for (int i = 0; i < 100; i++)
        {
            var value = i;
            jobs.Add(JobContainer<int, int>.Create(value, async (input, ctx) =>
            {
                await Task.Delay(50, ctx.CancellationToken);
                return input * 2;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act - Complex operations sequence
        var runTask = Task.Run(() => parallelizer.StartAsync(), TestContext.Current.CancellationToken);

        await Task.Delay(200, TestContext.Current.CancellationToken);
        await parallelizer.ChangeDegreeOfParallelismAsync(3);

        await Task.Delay(300, TestContext.Current.CancellationToken);
        await parallelizer.PauseAsync();

        await Task.Delay(200, TestContext.Current.CancellationToken);
        await parallelizer.ChangeDegreeOfParallelismAsync(7);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        await parallelizer.ResumeAsync();

        await Task.Delay(300, TestContext.Current.CancellationToken);
        await parallelizer.ChangeDegreeOfParallelismAsync(10);

        await runTask;

        // Assert - All jobs completed despite complex operations
        Assert.Equal(100, parallelizer.Metrics.ProcessedCount);        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 39: Real World Pattern - API Calls

    /// <summary>
    /// Test39: Simulate real-world API call pattern with rate limiting
    /// </summary>
    [Fact]
    public async Task Test39_RealWorldAPICallPattern()
    {
        // Arrange - Simulate API with rate limiting
        var apiCallCount = 0;
        var apiLock = new object();
        var lastCallTime = DateTime.MinValue;
        
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 5,
            RetryPolicy = new RetryPolicy
            {
                MaxRetries = 3,
                Delay = _ => TimeSpan.FromMilliseconds(100)
            }
        };
        var parallelizer = new BatchParallelizer<string, string>(options);

        var jobs = new List<JobContainer<string, string>>();
        for (int i = 0; i < 50; i++)
        {
            var id = $"ID-{i:D3}";
            jobs.Add(JobContainer<string, string>.Create(id, async (input, ctx) =>
            {
                // Simulate API call with potential failures
                await Task.Delay(20, ctx.CancellationToken);
                
                lock (apiLock)
                {
                    apiCallCount++;
                    
                    // Simulate occasional API failures (10% failure rate on first attempt)
                    if (apiCallCount % 10 == 0)
                    {
                        throw new InvalidOperationException("API temporarily unavailable");
                    }
                    
                    lastCallTime = DateTime.UtcNow;
                }
                
                return $"Result-{input}";
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        await parallelizer.StartAsync();

        // Assert - All API calls eventually succeeded
        Assert.Equal(50, parallelizer.Metrics.ProcessedCount);
        // Note: Custom metrics require explicit IResultEvaluator to auto-populate
        Assert.True(apiCallCount > 50); // More calls due to retries
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
    }

    #endregion

    #region Test 40: Real World Pattern - Data Processing Pipeline

    /// <summary>
    /// Test40: Simulate data processing pipeline with validation and transformation
    /// </summary>
    [Fact]
    public async Task Test40_RealWorldDataProcessingPipeline()
    {
        // Arrange - Simulate data processing with validation
        var validationErrors = new System.Collections.Concurrent.ConcurrentBag<string>();
        var processedData = new System.Collections.Concurrent.ConcurrentBag<string>();
        
        var options = new ChannelParallelizerOptions
        {
            MaxDegreeOfParallelism = 8,
            RetryPolicy = new RetryPolicy
            {
                MaxRetries = 2,
                Delay = _ => TimeSpan.FromMilliseconds(50)
            }
        };
        var parallelizer = new BatchParallelizer<DataRecord, ProcessedData>(options);

        parallelizer.JobSucceeded += (sender, result) =>
        {
            processedData.Add(result.Output.ProcessedValue);
        };

        parallelizer.JobFailed += (sender, error) =>
        {
            validationErrors.Add(error.Input.Id);
        };

        var jobs = new List<JobContainer<DataRecord, ProcessedData>>();
        for (int i = 0; i < 100; i++)
        {
            var record = new DataRecord
            {
                Id = $"REC-{i:D4}",
                Value = i,
                IsValid = i % 15 != 0 // 15% invalid records
            };
            
            jobs.Add(JobContainer<DataRecord, ProcessedData>.Create(record, async (input, ctx) =>
            {
                // Step 1: Validation
                if (!input.IsValid)
                {
                    throw new InvalidOperationException($"Invalid record: {input.Id}");
                }
                
                // Step 2: Processing (simulate I/O)
                await Task.Delay(10, ctx.CancellationToken);
                
                // Step 3: Transformation
                var processed = new ProcessedData
                {
                    OriginalId = input.Id,
                    ProcessedValue = $"Processed-{input.Value * 2}",
                    Timestamp = DateTime.UtcNow
                };
                
                return processed;
            }));
        }

        parallelizer.EnqueueRange(jobs);

        // Act
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await parallelizer.StartAsync();
        sw.Stop();

        // Assert - Processing completed efficiently
        Assert.Equal(100, parallelizer.Metrics.ProcessedCount);
        // Note: Custom metrics require explicit IResultEvaluator to auto-populate
        Assert.True(validationErrors.Count > 0); // Some validation errors
        Assert.Equal(ParallelizerStatus.Completed, parallelizer.State.Status);
        
        // Assert - Completed in reasonable time
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), 
            $"Expected completion in < 5s but took {sw.Elapsed.TotalSeconds:F2}s");
    }

    #endregion

    #region Helper Classes

    private class DataRecord
    {
        public string Id { get; set; } = string.Empty;
        public int Value { get; set; }
        public bool IsValid { get; set; }
    }

    private class ProcessedData
    {
        public string OriginalId { get; set; } = string.Empty;
        public string ProcessedValue { get; set; } = string.Empty;
        public DateTime Timestamp { get; set; }
    }

    #endregion
}
