using System.Diagnostics;

namespace SilverBullet.Parallelization;

/// <summary>
/// Provides utility methods for time-related calculations.
/// Acts as a polyfill for newer <see cref="Stopwatch"/> methods (like GetElapsedTime) 
/// that are not available in .NET Standard 2.1.
/// </summary>
internal static class StopwatchUtils
{
    #region Methods
    /// <summary>
    /// Calculates and returns the elapsed time since a specified starting timestamp.
    /// </summary>
    /// <param name="startTimestamp">The starting timestamp recorded via <see cref="Stopwatch.GetTimestamp()"/>.</param>
    /// <returns>A <see cref="TimeSpan"/> representing the elapsed time.</returns>
    public static TimeSpan GetElapsedTime(long startTimestamp)
    {
        long endTimestamp = Stopwatch.GetTimestamp();

        // Calculate the elapsed ticks based on the high-resolution performance counter frequency
        long elapsedTicks = (long)((endTimestamp - startTimestamp) * TimeSpan.TicksPerSecond / (double)Stopwatch.Frequency);

        return TimeSpan.FromTicks(elapsedTicks);
    }
    #endregion
}