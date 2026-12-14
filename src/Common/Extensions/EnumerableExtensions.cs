using System.Collections;

namespace SilverBullet.Parallelization;

/// <summary>
/// Provides extension methods for <see cref="IEnumerable{T}"/> sequences.
/// </summary>
internal static class EnumerableExtensions
{
    #region Methods
    /// <summary>
    /// Attempts to determine the number of elements in a sequence without forcing an enumeration.
    /// </summary>
    /// <typeparam name="T">The element type of the sequence.</typeparam>
    /// <param name="source">The sequence to inspect.</param>
    /// <param name="count">When this method returns <c>true</c>, the number of elements; otherwise, <c>0</c>.</param>
    /// <returns><c>true</c> if the count is known without enumeration; otherwise, <c>false</c>.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="source"/> is <c>null</c>.</exception>
    internal static bool TryGetCountSafely<T>(this IEnumerable<T> source, out long count)
    {
        if (source is null) throw new ArgumentNullException(nameof(source));

        if (source is IReadOnlyCollection<T> readOnlyCollection)
        {
            count = readOnlyCollection.Count;
            return true;
        }

        if (source is ICollection<T> genericCollection)
        {
            count = genericCollection.Count;
            return true;
        }

        if (source is ICollection nonGenericCollection)
        {
            count = nonGenericCollection.Count;
            return true;
        }

        count = 0;
        return false;
    }
    #endregion
}