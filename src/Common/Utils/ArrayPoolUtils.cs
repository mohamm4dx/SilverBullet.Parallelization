using System.Buffers;
using System.Runtime.CompilerServices;

namespace SilverBullet.Parallelization;

/// <summary>
/// Helper class for efficient array pooling operations in performance-critical paths.
/// Provides wrapper methods for ArrayPool operations with safety guarantees.
/// </summary>
internal static class ArrayPoolUtils
{
    #region Methods
    /// <summary>
    /// Rents an array from the shared ArrayPool with a minimum size.
    /// The returned array may be larger than requested.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static T[] Rent<T>(int minimumLength)
    {
        return ArrayPool<T>.Shared.Rent(minimumLength);
    }

    /// <summary>
    /// Returns a rented array back to the shared ArrayPool.
    /// The array is optionally cleared before return.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void Return<T>(T[] array, bool clearArray = false)
    {
        if (array != null)
        {
            ArrayPool<T>.Shared.Return(array, clearArray);
        }
    }

    /// <summary>
    /// Creates a copy of items from a rented array into a new properly-sized array.
    /// Used when returning results from pooled arrays.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static T[] ToArray<T>(T[] rentedArray, int actualCount)
    {
        if (actualCount == 0)
            return Array.Empty<T>();

        var result = new T[actualCount];
        Array.Copy(rentedArray, 0, result, 0, actualCount);
        return result;
    }

    /// <summary>
    /// Copies items from a rented array into a List.
    /// More efficient than List.AddRange for pooled arrays.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void CopyToList<T>(T[] rentedArray, int actualCount, List<T> destination)
    {
        for (int i = 0; i < actualCount; i++)
        {
            destination.Add(rentedArray[i]);
        }
    }
    #endregion
}