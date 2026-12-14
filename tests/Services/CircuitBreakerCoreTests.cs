using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Services;

/// <summary>
/// Phase 3 Checkpoint 1: CircuitBreaker Core Tests (Tests 41-45)
/// Validates basic circuit breaker state management, threshold behavior, and state transitions.
/// </summary>
public sealed class CircuitBreakerCoreTests
{
    #region Test 41: Basic Instantiation and Initial State
    [Fact]
    public void Test41_BasicInstantiation_ValidatesInitialState()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 3,
            resetTimeout: TimeSpan.FromSeconds(2),
            actionOnOpen: CircuitBreakerAction.ThrowException);

        // Act
        var circuitBreaker = new CircuitBreaker(policy);

        // Assert
        Assert.False(circuitBreaker.IsOpen, "Circuit should be closed initially");
        Assert.Equal(CircuitBreakerAction.ThrowException, circuitBreaker.ActionOnOpen);
    }
    #endregion

    #region Test 42: Record Failures Until Threshold Reached
    [Fact]
    public void Test42_RecordFailures_OpensAtThreshold()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 3,
            resetTimeout: TimeSpan.FromSeconds(2));

        var circuitBreaker = new CircuitBreaker(policy);

        // Act & Assert - Below threshold
        circuitBreaker.RecordFailure(); // 1st failure
        Assert.False(circuitBreaker.IsOpen, "Circuit should remain closed after 1 failure");

        circuitBreaker.RecordFailure(); // 2nd failure
        Assert.False(circuitBreaker.IsOpen, "Circuit should remain closed after 2 failures");

        circuitBreaker.RecordFailure(); // 3rd failure (at threshold)
        Assert.True(circuitBreaker.IsOpen, "Circuit should open at threshold (3 failures)");
    }
    #endregion

    #region Test 43: Circuit Opens and Throws Exception
    [Fact]
    public void Test43_OpenCircuit_ThrowsException()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 3,
            resetTimeout: TimeSpan.FromSeconds(2),
            actionOnOpen: CircuitBreakerAction.ThrowException);

        var circuitBreaker = new CircuitBreaker(policy);

        // Act - Trigger circuit open
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure(); // Opens circuit

        // Assert
        Assert.True(circuitBreaker.IsOpen);

        var exception = Assert.Throws<CircuitBreakerOpenException>(() =>
            circuitBreaker.EnsureOpenCircuits());

        Assert.NotNull(exception);
        Assert.Contains("circuit", exception.Message, StringComparison.OrdinalIgnoreCase);
    }
    #endregion

    #region Test 44: Circuit Resets After Timeout
    [Fact]
    public async Task Test44_CircuitReset_AfterTimeout()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 2,
            resetTimeout: TimeSpan.FromMilliseconds(300));

        var circuitBreaker = new CircuitBreaker(policy);

        // Act - Open circuit
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure(); // Opens circuit

        Assert.True(circuitBreaker.IsOpen, "Circuit should be open immediately after threshold");

        // Wait for reset timeout + buffer
        await Task.Delay(400, TestContext.Current.CancellationToken);

        // Assert - Circuit should transition to half-open (IsOpen returns false)
        Assert.False(circuitBreaker.IsOpen, "Circuit should be closed after reset timeout");
    }
    #endregion

    #region Test 45: Success Resets Failure Count
    [Fact]
    public void Test45_RecordSuccess_ResetsFailureCount()
    {
        // Arrange
        var policy = new CircuitBreakerPolicy(
            failureThreshold: 3,
            resetTimeout: TimeSpan.FromSeconds(2));

        var circuitBreaker = new CircuitBreaker(policy);

        // Act - Record 2 failures
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();
        Assert.False(circuitBreaker.IsOpen, "Circuit should remain closed after 2 failures");

        // Record success (resets count)
        circuitBreaker.RecordSuccess();

        // Record 2 more failures (should not open since count was reset)
        circuitBreaker.RecordFailure();
        circuitBreaker.RecordFailure();

        // Assert
        Assert.False(circuitBreaker.IsOpen, "Circuit should remain closed because success reset the count");

        // Now record 3rd failure to verify threshold still works
        circuitBreaker.RecordFailure();
        Assert.True(circuitBreaker.IsOpen, "Circuit should open after 3rd consecutive failure");
    }
    #endregion
}
