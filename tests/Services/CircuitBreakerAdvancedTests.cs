using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Phase 3 Checkpoint 2: CircuitBreaker Advanced Tests (Tests 46-50)
/// Tests advanced circuit breaker scenarios, edge cases, and thread safety.
/// </summary>
public sealed class CircuitBreakerAdvancedTests
{
    #region Test 46: PauseExecution Action (No Exception)
    [Fact]
    public void Test46_PauseExecutionAction_DoesNotThrow()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 2,
            resetTimeout: TimeSpan.FromSeconds(1),
            actionOnOpen: CircuitBreakerAction.PauseExecution);

        var circuitBreaker = new CircuitBreaker(policy);

        // Act - Open circuit
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();

        // Assert
        Assert.True(circuitBreaker.IsOpen);
        Assert.Equal(CircuitBreakerAction.PauseExecution, circuitBreaker.ActionOnOpen);

        // Should NOT throw exception when PauseExecution is configured
        var exception = Record.Exception(() => circuitBreaker.EnsureOpenCircuits());
        Assert.Null(exception);
    }
    #endregion

    #region Test 47: Multiple Open/Close Cycles
    [Fact]
    public async Task Test47_MultipleOpenCloseCycles_WorkCorrectly()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 2,
            resetTimeout: TimeSpan.FromMilliseconds(200));

        var circuitBreaker = new CircuitBreaker(policy);
        var stateTransitions = new List<string>();

        // Cycle 1: Open → Wait → Close
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();
        stateTransitions.Add($"Cycle1-Open: {circuitBreaker.IsOpen}");
        Assert.True(circuitBreaker.IsOpen, "Cycle 1: Circuit should open");

        await Task.Delay(250, TestContext.Current.CancellationToken);
        stateTransitions.Add($"Cycle1-Reset: {circuitBreaker.IsOpen}");
        Assert.False(circuitBreaker.IsOpen, "Cycle 1: Circuit should close after timeout");

        // Record success to fully reset
        circuitBreaker.RecordSuccess();

        // Cycle 2: Open → Wait → Close
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();
        stateTransitions.Add($"Cycle2-Open: {circuitBreaker.IsOpen}");
        Assert.True(circuitBreaker.IsOpen, "Cycle 2: Circuit should open");

        await Task.Delay(250, TestContext.Current.CancellationToken);
        stateTransitions.Add($"Cycle2-Reset: {circuitBreaker.IsOpen}");
        Assert.False(circuitBreaker.IsOpen, "Cycle 2: Circuit should close after timeout");

        circuitBreaker.RecordSuccess();

        // Cycle 3: Open → Wait → Close
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();
        stateTransitions.Add($"Cycle3-Open: {circuitBreaker.IsOpen}");
        Assert.True(circuitBreaker.IsOpen, "Cycle 3: Circuit should open");

        await Task.Delay(250, TestContext.Current.CancellationToken);
        stateTransitions.Add($"Cycle3-Reset: {circuitBreaker.IsOpen}");
        Assert.False(circuitBreaker.IsOpen, "Cycle 3: Circuit should close after timeout");

        // Verify 6 state transitions (3 cycles × 2 states)
        Assert.Equal(6, stateTransitions.Count);
    }
    #endregion

    #region Test 48: GetRemainingResetTime Accuracy
    [Fact]
    public async Task Test48_GetRemainingResetTime_ReturnsAccurateValue()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 2,
            resetTimeout: TimeSpan.FromMilliseconds(2000));

        var circuitBreaker = new CircuitBreaker(policy);

        // Act - Open circuit
        var startTime = DateTime.UtcNow;
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();
        Assert.True(circuitBreaker.IsOpen);

        // Check immediately (should be ~2000ms)
        var remainingTime1 = circuitBreaker.GetRemainingResetTime();
        Assert.True(remainingTime1.TotalMilliseconds >= 1900 && remainingTime1.TotalMilliseconds <= 2100,
            $"Immediate check should be ~2000ms, got {remainingTime1.TotalMilliseconds}ms");

        // Wait until at least 1 second has passed
        await Task.Delay(1000, TestContext.Current.CancellationToken);
        var elapsed = (DateTime.UtcNow - startTime).TotalMilliseconds;
        
        // Check remaining time - should be (2000 - elapsed), allowing large tolerance
        var remainingTime2 = circuitBreaker.GetRemainingResetTime();
        var expectedRemaining = 2000 - elapsed;
        Assert.True(remainingTime2.TotalMilliseconds >= -500 && remainingTime2.TotalMilliseconds <= expectedRemaining + 100,
            $"After {elapsed}ms, expected ~{expectedRemaining}ms remaining, got {remainingTime2.TotalMilliseconds}ms");

        // Wait until full timeout has passed
        await Task.Delay(1200, TestContext.Current.CancellationToken);
        var remainingTime3 = circuitBreaker.GetRemainingResetTime();
        Assert.True(remainingTime3.TotalMilliseconds <= 100,
            $"After 2.2s should be ≤100ms, got {remainingTime3.TotalMilliseconds}ms");

        // Circuit should be closed now
        Assert.False(circuitBreaker.IsOpen, "Circuit should be closed after full timeout");
    }
    #endregion

    #region Test 49: Concurrent Failure Recording (Thread Safety)
    [Fact]
    public async Task Test49_ConcurrentFailureRecording_ThreadSafe()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 10,
            resetTimeout: TimeSpan.FromSeconds(5));

        var circuitBreaker = new CircuitBreaker(policy);
        var threadCount = 10;
        var barrier = new Barrier(threadCount);
        var exceptions = new List<Exception>();

        // Act - 10 threads simultaneously call RecordFailure()
        var tasks = Enumerable.Range(0, threadCount).Select(_ => Task.Run(() =>
        {
            try
            {
                barrier.SignalAndWait(); // Synchronize all threads
                circuitBreaker.RecordFailure();
            }
            catch (Exception ex)
            {
                lock (exceptions)
                {
                    exceptions.Add(ex);
                }
            }
        })).ToArray();

        await Task.WhenAll(tasks);

        // Assert
        Assert.Empty(exceptions); // No exceptions should occur
        Assert.True(circuitBreaker.IsOpen, "Circuit should be open after 10 concurrent failures (threshold=10)");
    }
    #endregion

    #region Test 50: Edge Cases
    [Fact]
    public async Task Test50_EdgeCases_HandleCorrectly()
    {
        // Edge Case 1: Threshold = 1 (immediate open on first failure)
        var policy1 = new CircuitBreakerPolicy(
            failureThreshold: 1,
            resetTimeout: TimeSpan.FromMilliseconds(100));

        var cb1 = new CircuitBreaker(policy1);
        cb1.RecordFailure(); // Should open immediately
        Assert.True(cb1.IsOpen, "Edge case 1: Circuit should open on first failure when threshold=1");

        // Edge Case 2: Success after 0 failures (no-op)
        var policy2 = new CircuitBreakerPolicy(
            failureThreshold: 3,
            resetTimeout: TimeSpan.FromMilliseconds(100));

        var cb2 = new CircuitBreaker(policy2);
        cb2.RecordSuccess(); // Should not throw or cause issues
        Assert.False(cb2.IsOpen, "Edge case 2: Circuit should remain closed after success with 0 failures");

        // Edge Case 3: Failure when already open (no double-open)
        var policy3 = new CircuitBreakerPolicy(
            failureThreshold: 2,
            resetTimeout: TimeSpan.FromMilliseconds(200));

        var cb3 = new CircuitBreaker(policy3);
        cb3.RecordFailure();
        cb3.RecordFailure(); // Opens circuit
        Assert.True(cb3.IsOpen, "Edge case 3: Circuit should be open");

        cb3.RecordFailure(); // Additional failure while open
        Assert.True(cb3.IsOpen, "Edge case 3: Circuit should remain open after additional failure");

        // Wait for reset
        await Task.Delay(250, TestContext.Current.CancellationToken);
        Assert.False(cb3.IsOpen, "Edge case 3: Circuit should close after timeout");

        // Edge Case 4: Multiple successes (should maintain closed state)
        var policy4 = new CircuitBreakerPolicy(
            failureThreshold: 3,
            resetTimeout: TimeSpan.FromMilliseconds(100));

        var cb4 = new CircuitBreaker(policy4);
        cb4.RecordSuccess();
        cb4.RecordSuccess();
        cb4.RecordSuccess();
        Assert.False(cb4.IsOpen, "Edge case 4: Multiple successes should keep circuit closed");
    }
    #endregion
}
