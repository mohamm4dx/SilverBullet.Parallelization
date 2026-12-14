namespace SilverBullet.Parallelization;

/// <summary>
/// Controls adaptive concurrency adjustments based on throughput and latency metrics.
/// Implements a feedback control algorithm to optimize parallelism dynamically.
/// </summary>
public sealed class AdaptiveConcurrencyController
{
    #region Constructor
    /// <summary>
    /// Initializes a new instance of the <see cref="AdaptiveConcurrencyController"/> class.
    /// </summary>
    /// <param name="policy">The policy governing adaptation behavior.</param>
    /// <param name="monitor">The throughput monitor providing performance metrics.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="policy"/> or <paramref name="monitor"/> is null.</exception>
    public AdaptiveConcurrencyController(AdaptiveConcurrencyPolicy policy, ThroughputMonitor monitor)
    {
        _policy = policy ?? throw new ArgumentNullException(nameof(policy));
        _monitor = monitor ?? throw new ArgumentNullException(nameof(monitor));

        policy.Validate();

        // Start with the minimum degree
        _currentDegree = policy.MinDegreeOfParallelism;
        _previousDegree = _currentDegree;
        _previousThroughput = 0.0;
    }
    #endregion

    #region Fields
    private readonly AdaptiveConcurrencyPolicy _policy;
    private readonly ThroughputMonitor _monitor;
    private int _currentDegree;
    private double _previousThroughput;
    private int _previousDegree;
    private bool _isIncreasing = true;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the current recommended degree of parallelism.
    /// </summary>
    public int CurrentDegree => _currentDegree;

    /// <summary>
    /// Gets the policy governing this controller.
    /// </summary>
    public AdaptiveConcurrencyPolicy Policy => _policy;
    #endregion

    #region Methods
    /// <summary>
    /// Evaluates current metrics and adjusts the degree of parallelism if needed.
    /// Uses a hill-climbing algorithm with throughput optimization and latency constraints.
    /// </summary>
    /// <returns>The new recommended degree of parallelism.</returns>
    public int Adapt()
    {
        // Check if we have enough samples to make a decision
        if (_monitor.CurrentSampleCount < _policy.MinSamplesBeforeAdaptation)
            return _currentDegree;

        var currentThroughput = _monitor.CalculateThroughput();
        var currentLatency = _monitor.CalculateAverageLatency();

        // Check latency constraint first
        if (_policy.MaxAverageLatency.HasValue && currentLatency > _policy.MaxAverageLatency.Value)
        {
            // Latency is too high, reduce parallelism
            DecreaseParallelism();
            _previousThroughput = currentThroughput;
            _previousDegree = _currentDegree;
            return _currentDegree;
        }

        // If we have a throughput target, check if we've reached it
        if (_policy.TargetThroughput.HasValue)
        {
            var targetReached = currentThroughput >= _policy.TargetThroughput.Value * 0.95; // 95% of target

            if (targetReached)
            {
                // Target reached, maintain current level
                _previousThroughput = currentThroughput;
                _previousDegree = _currentDegree;
                return _currentDegree;
            }
        }

        // Hill-climbing algorithm: compare current throughput with previous
        if (_previousThroughput > 0.0)
        {
            var throughputDelta = currentThroughput - _previousThroughput;
            var throughputImprovement = throughputDelta / _previousThroughput;

            // Threshold for considering improvement significant (1%)
            const double improvementThreshold = 0.01;

            if (throughputImprovement > improvementThreshold)
            {
                // Throughput improved, continue in the same direction
                if (_isIncreasing)
                    IncreaseParallelism();
                else
                    DecreaseParallelism();
            }
            else if (throughputImprovement < -improvementThreshold)
            {
                // Throughput degraded, reverse direction
                _isIncreasing = !_isIncreasing;

                if (_isIncreasing)
                    IncreaseParallelism();
                else
                    DecreaseParallelism();
            }
            // else: throughput is stable, no change needed
        }
        else
        {
            // First adaptation, try increasing
            IncreaseParallelism();
        }

        _previousThroughput = currentThroughput;
        _previousDegree = _currentDegree;

        return _currentDegree;
    }

    /// <summary>
    /// Resets the controller to its initial state.
    /// </summary>
    public void Reset()
    {
        _currentDegree = _policy.MinDegreeOfParallelism;
        _previousDegree = _currentDegree;
        _previousThroughput = 0.0;
        _isIncreasing = true;
    }

    /// <summary>
    /// Gets diagnostic information about the current controller state.
    /// </summary>
    /// <returns>A <see cref="ControllerState"/> struct containing current state information.</returns>
    public ControllerState GetState()
    {
        var snapshot = _monitor.GetSnapshot();

        return new ControllerState(
            _currentDegree,
            _previousDegree,
            snapshot.ThroughputPerSecond,
            _previousThroughput,
            snapshot.AverageLatency,
            _isIncreasing
        );
    }

    // --- Internal Adaptation Logic ---

    private void IncreaseParallelism()
    {
        var newDegree = _currentDegree + _policy.AdjustmentStep;
        _currentDegree = Math.Min(newDegree, _policy.MaxDegreeOfParallelism);
    }

    private void DecreaseParallelism()
    {
        var newDegree = _currentDegree - _policy.AdjustmentStep;
        _currentDegree = Math.Max(newDegree, _policy.MinDegreeOfParallelism);
    }
    #endregion

    #region Nested Types
    /// <summary>
    /// Represents the current state of the adaptive controller for diagnostics.
    /// </summary>
    public readonly struct ControllerState
    {
        #region Constructor
        /// <summary>
        /// Initializes a new instance of the <see cref="ControllerState"/> struct.
        /// </summary>
        /// <param name="currentDegree">Current degree of parallelism.</param>
        /// <param name="previousDegree">Previous degree of parallelism.</param>
        /// <param name="currentThroughput">Current measured throughput.</param>
        /// <param name="previousThroughput">Previous measured throughput.</param>
        /// <param name="currentLatency">Current average latency.</param>
        /// <param name="isIncreasing">Whether the controller is currently increasing parallelism.</param>
        public ControllerState(
            int currentDegree,
            int previousDegree,
            double currentThroughput,
            double previousThroughput,
            TimeSpan currentLatency,
            bool isIncreasing)
        {
            CurrentDegree = currentDegree;
            PreviousDegree = previousDegree;
            CurrentThroughput = currentThroughput;
            PreviousThroughput = previousThroughput;
            CurrentLatency = currentLatency;
            IsIncreasing = isIncreasing;
        }
        #endregion

        #region Properties
        /// <summary>
        /// Gets the current degree of parallelism.
        /// </summary>
        public int CurrentDegree { get; }

        /// <summary>
        /// Gets the previous degree of parallelism.
        /// </summary>
        public int PreviousDegree { get; }

        /// <summary>
        /// Gets the current measured throughput in operations per second.
        /// </summary>
        public double CurrentThroughput { get; }

        /// <summary>
        /// Gets the previous measured throughput in operations per second.
        /// </summary>
        public double PreviousThroughput { get; }

        /// <summary>
        /// Gets the current average latency.
        /// </summary>
        public TimeSpan CurrentLatency { get; }

        /// <summary>
        /// Gets a value indicating whether the controller is currently increasing parallelism.
        /// </summary>
        public bool IsIncreasing { get; }
        #endregion
    }
    #endregion
}