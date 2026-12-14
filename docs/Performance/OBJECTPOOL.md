# Pooling objects and buffers

[All guides](../README.md) · [Project overview](../../README.md) · [API reference](../Engines/API_REFERENCE.md)

Pool objects when repeated allocations are a measured cost. Pooling is optional: the engines work without any pool setup. Give each rental to one caller and return it exactly once, after all work using it has finished.

## Temporary lists

Use `ListPool<T>.RentDisposable` to get a `PooledList<T>` that returns its buffer on disposal. Copy any data you need to keep.

```csharp
using System;
using SilverBullet.Parallelization;

int[] saved;
using (var buffer = ListPool<int>.RentDisposable(minimumCapacity: 32))
{
    buffer.Add(10);
    buffer.Add(20);
    saved = buffer.ToArray();
}
Console.WriteLine(string.Join(", ", saved));
```

For an API that requires a `List<T>`, use `ListPool<T>.Rent(minimumCapacity)` and `ListPool<T>.Return(list)` in `finally`. Lists with capacity above 1024 are not retained. Do not manually return a disposable wrapper's buffer.

## Custom objects

Provide a factory and a reset action. The reset action should remove any state the next caller must not see.

```csharp
using System;
using System.Text;
using SilverBullet.Parallelization;

var pool = new ObjectPool<StringBuilder>(
    factory: () => new StringBuilder(),
    reset: builder => builder.Clear(),
    maxPoolSize: 16,
    enableDiagnostics: true);

var builder = pool.Rent();
try
{
    Console.WriteLine(builder.Append("Job ").Append(42).ToString());
}
finally
{
    pool.Return(builder);
}

Console.WriteLine($"Returns: {pool.GetDiagnostics().ReturnCount}");
```

`maxPoolSize` controls how many objects the pool tries to retain, not how many can be rented at once. The default is 1024; `-1` removes the retention limit. A full pool can discard a return without calling `reset`. If `reset` throws, the pool discards that object instead of propagating the exception. Do not rely on `reset` for mandatory resource cleanup.

## Inspect and trim a pool

- `AvailableCount` counts objects ready to rent. `Trim(targetSize)` removes excess objects and `Clear()` removes all objects currently in the pool. Neither disposes them.
- Enable `enableDiagnostics` before collecting statistics. Otherwise `GetDiagnostics()` returns `ObjectPoolDiagnostics.Empty`.
- `RentCount`, `CreateCount`, `ReturnCount` and `DiscardCount` describe pool activity. `HitRate` is the fraction of rentals served without creating an object. For example, format it with `:P1` to display a percentage.

## Cancellation token sources

Use `CancellationTokenSourcePool.Rent()` and `Return(source)` only when you control the lifetime of all token users. Finish pending operations and dispose registrations before returning the source. Never keep a token from a previous rental.

- `RentWithTimeout(timeout)` schedules cancellation. In the `netstandard2.1` build, returning an uncanceled source does **not** clear a pending timer. It could cancel the next rental. Use a fresh `CancellationTokenSource` with `using` for timeouts on that target.
- `CreateLinkedTokenSource` creates a **new** source. Dispose it with `using` instead of returning it to the pool.
