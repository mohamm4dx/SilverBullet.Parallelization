namespace SilverBullet.Parallelization;

/// <summary>
/// A thread-safe, lock-free dynamic metric for high-concurrency execution tracking.
/// </summary>
public sealed class DynamicMetric
{
    #region Fields
    // Storing double as raw bits (Int64) to allow fast Interlocked operations.
    private long _valueBits;
    private Action? _onChanged;
    #endregion

    #region Properties
    /// <summary>
    /// Gets the current metric value atomically.
    /// </summary>
    public double Value
    {
        get => BitConverter.Int64BitsToDouble(Volatile.Read(ref _valueBits));
        private set
        {
            long bits = BitConverter.DoubleToInt64Bits(value);
            Interlocked.Exchange(ref _valueBits, bits);
            _onChanged?.Invoke();
        }
    }
    #endregion

    #region Methods
    /// <summary>
    /// Sets a callback to be invoked when the metric value changes.
    /// </summary>
    internal void SetChangeCallback(Action callback) => _onChanged = callback;

    /// <summary>
    /// Atomically sets the metric to a specific value.
    /// </summary>
    public void SetValue(double newValue) => Value = newValue;

    /// <summary>
    /// Atomically increments the metric by the specified amount (Lock-Free CAS loop).
    /// </summary>
    public void Increment(double amount = 1.0)
    {
        double initialValue, computedValue;
        do
        {
            initialValue = Value;
            computedValue = initialValue + amount;
        }
        while (Interlocked.CompareExchange(
            ref _valueBits,
            BitConverter.DoubleToInt64Bits(computedValue),
            BitConverter.DoubleToInt64Bits(initialValue)) != BitConverter.DoubleToInt64Bits(initialValue));

        _onChanged?.Invoke();
    }

    /// <summary>
    /// Resets the metric to zero.
    /// </summary>
    public void Reset() => Value = 0;
    #endregion
}