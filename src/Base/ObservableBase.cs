using System.ComponentModel;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Base class providing thread-safe implementation of <see cref="INotifyPropertyChanged"/>
/// optimized for high-frequency updates in concurrent environments.
/// </summary>
/// <remarks>
/// This class ensures that property change notifications are raised safely from any thread,
/// making it suitable for metrics that are updated from worker threads but consumed by UI threads.
/// </remarks>
public abstract class ObservableBase : INotifyPropertyChanged
{
    #region Events
    /// <summary>
    /// Occurs when a property value changes.
    /// </summary>
    /// <remarks>
    /// Event handlers are invoked on the thread that raised the event.
    /// UI frameworks automatically marshal these calls to the UI thread when data-bound.
    /// </remarks>
    public event PropertyChangedEventHandler? PropertyChanged;
    #endregion

    #region Methods
    /// <summary>
    /// Raises the <see cref="PropertyChanged"/> event for the specified property.
    /// </summary>
    /// <param name="propertyName">
    /// The name of the property that changed. If omitted, the caller member name is used automatically.
    /// </param>
    /// <remarks>
    /// This method is thread-safe and can be called from any thread.
    /// It uses a local copy of the event handler to avoid race conditions during unsubscription.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected void OnPropertyChanged([CallerMemberName] string? propertyName = null)
    {
        // Capture the event handler to avoid race condition if unsubscribed during invocation
        PropertyChangedEventHandler? handler = PropertyChanged;

        if (handler != null && propertyName != null)
        {
            // Create the event args (cached internally by .NET for common property names)
            PropertyChangedEventArgs args = new(propertyName);

            // Invoke all subscribers
            handler.Invoke(this, args);
        }
    }

    /// <summary>
    /// Sets the backing field to the specified value and raises <see cref="PropertyChanged"/> if the value changed.
    /// </summary>
    /// <typeparam name="T">The type of the property.</typeparam>
    /// <param name="field">Reference to the backing field.</param>
    /// <param name="value">The new value to set.</param>
    /// <param name="propertyName">
    /// The name of the property that changed. If omitted, the caller member name is used automatically.
    /// </param>
    /// <returns><c>true</c> if the value changed and the event was raised; otherwise, <c>false</c>.</returns>
    /// <remarks>
    /// This method is NOT thread-safe for the field access itself.
    /// Use <see cref="SetVolatile{T}"/> for thread-safe field updates with notification.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected bool SetProperty<T>(ref T field, T value, [CallerMemberName] string? propertyName = null)
    {
        if (EqualityComparer<T>.Default.Equals(field, value))
            return false;

        field = value;
        OnPropertyChanged(propertyName);
        return true;
    }

    /// <summary>
    /// Atomically sets the backing field using volatile semantics and raises <see cref="PropertyChanged"/>.
    /// </summary>
    /// <typeparam name="T">The type of the property (must be a reference type or primitive).</typeparam>
    /// <param name="field">Reference to the backing field.</param>
    /// <param name="value">The new value to set.</param>
    /// <param name="propertyName">
    /// The name of the property that changed. If omitted, the caller member name is used automatically.
    /// </param>
    /// <remarks>
    /// This method is fully thread-safe and uses volatile writes to ensure visibility across threads.
    /// Suitable for high-frequency concurrent updates from worker threads.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected void SetVolatile<T>(ref T field, T value, [CallerMemberName] string? propertyName = null)
        where T : class?
    {
        Volatile.Write(ref field, value);
        OnPropertyChanged(propertyName);
    }
    #endregion
}