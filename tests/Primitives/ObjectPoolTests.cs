using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Infrastructure;

public class ObjectPoolTests
{
    #region Helper
    private class TestObject
    {
        public int Value { get; set; }
    }
    #endregion

    #region Basic Functionality

    [Fact]
    public void Constructor_NullFactory_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => new ObjectPool<TestObject>(null!));
    }

    [Fact]
    public void Rent_ReturnsNonNullObject()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject());
        var obj = pool.Rent();
        Assert.NotNull(obj);
    }

    [Fact]
    public void Rent_EmptyPool_CreatesNewObject()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject());
        var obj = pool.Rent();
        Assert.NotNull(obj);
    }

    [Fact]
    public void Return_AndRent_ReusesObject()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject());
        
        var obj1 = pool.Rent();
        obj1.Value = 42;
        
        pool.Return(obj1);
        
        var obj2 = pool.Rent();
        
        Assert.Same(obj1, obj2);
    }

    [Fact]
    public void Return_WithReset_ResetsObject()
    {
        var pool = new ObjectPool<TestObject>(
            () => new TestObject(),
            reset: obj => obj.Value = 0);
        
        var obj = pool.Rent();
        obj.Value = 100;
        
        pool.Return(obj);
        
        var reused = pool.Rent();
        Assert.Equal(0, reused.Value);
    }

    [Fact]
    public void Return_NullItem_ThrowsArgumentNullException()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject());
        Assert.Throws<ArgumentNullException>(() => pool.Return(null!));
    }

    #endregion

    #region Advanced Features

    [Fact]
    public void Constructor_WithMaxPoolSize_EnforcesLimit()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject(), maxPoolSize: 2);
        
        var obj1 = pool.Rent();
        var obj2 = pool.Rent();
        var obj3 = pool.Rent();
        
        // Return all
        pool.Return(obj1);
        pool.Return(obj2);
        pool.Return(obj3); // Should be discarded
        
        Assert.Equal(2, pool.AvailableCount);
    }

    [Fact]
    public void Constructor_InvalidMaxPoolSize_ThrowsArgumentOutOfRangeException()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => 
            new ObjectPool<TestObject>(() => new TestObject(), maxPoolSize: 0));
        
        Assert.Throws<ArgumentOutOfRangeException>(() => 
            new ObjectPool<TestObject>(() => new TestObject(), maxPoolSize: -5));
    }

    [Fact]
    public void Constructor_UnlimitedPoolSize_AllowsUnboundedGrowth()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject(), maxPoolSize: -1);
        
        var items = new List<TestObject>();
        for (int i = 0; i < 100; i++)
        {
            items.Add(pool.Rent());
        }
        
        foreach (var item in items)
        {
            pool.Return(item);
        }
        
        Assert.Equal(100, pool.AvailableCount);
    }

    [Fact]
    public void GetDiagnostics_WithoutDiagnosticsEnabled_ReturnsEmpty()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject(), enableDiagnostics: false);
        
        var obj = pool.Rent();
        pool.Return(obj);
        
        var diag = pool.GetDiagnostics();
        
        Assert.Equal(0, diag.RentCount);
        Assert.Equal(0, diag.ReturnCount);
        Assert.Equal(0, diag.CreateCount);
    }

    [Fact]
    public void GetDiagnostics_WithDiagnosticsEnabled_TracksOperations()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject(), enableDiagnostics: true);
        
        var obj1 = pool.Rent();
        var obj2 = pool.Rent();
        pool.Return(obj1);
        var obj3 = pool.Rent(); // Should reuse obj1
        pool.Return(obj2);
        pool.Return(obj3);
        
        var diag = pool.GetDiagnostics();
        
        Assert.Equal(3, diag.RentCount);
        Assert.Equal(3, diag.ReturnCount);
        Assert.Equal(2, diag.CreateCount); // Only obj1 and obj2 were created
        Assert.Equal(2, diag.AvailableCount);
    }

    [Fact]
    public void GetDiagnostics_CalculatesHitRate()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject(), enableDiagnostics: true);
        
        var obj1 = pool.Rent(); // Create
        pool.Return(obj1);
        var obj2 = pool.Rent(); // Hit
        var obj3 = pool.Rent(); // Create
        
        var diag = pool.GetDiagnostics();
        
        Assert.Equal(3, diag.RentCount);
        Assert.Equal(2, diag.CreateCount);
        Assert.Equal(0.333, diag.HitRate, 2); // 1 hit out of 3 rents
    }

    [Fact]
    public void Return_WithFailingReset_DiscardsObject()
    {
        int resetCallCount = 0;
        var pool = new ObjectPool<TestObject>(
            () => new TestObject(),
            reset: obj => 
            {
                resetCallCount++;
                throw new InvalidOperationException("Reset failed");
            },
            enableDiagnostics: true);
        
        var obj = pool.Rent();
        pool.Return(obj); // Should catch exception and discard
        
        var diag = pool.GetDiagnostics();
        
        Assert.Equal(1, resetCallCount);
        Assert.Equal(0, pool.AvailableCount);
        Assert.Equal(1, diag.DiscardCount);
    }

    [Fact]
    public void Clear_RemovesAllItems()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject());
        
        var items = new List<TestObject>();
        for (int i = 0; i < 10; i++)
        {
            items.Add(pool.Rent());
        }
        
        foreach (var item in items)
        {
            pool.Return(item);
        }
        
        Assert.Equal(10, pool.AvailableCount);
        
        pool.Clear();
        
        Assert.Equal(0, pool.AvailableCount);
    }

    [Fact]
    public void Trim_ReducesPoolSize()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject(), enableDiagnostics: true);
        
        var items = new List<TestObject>();
        for (int i = 0; i < 20; i++)
        {
            items.Add(pool.Rent());
        }
        
        foreach (var item in items)
        {
            pool.Return(item);
        }
        
        Assert.Equal(20, pool.AvailableCount);
        
        pool.Trim(5);
        
        Assert.Equal(5, pool.AvailableCount);
        
        var diag = pool.GetDiagnostics();
        Assert.Equal(15, diag.DiscardCount);
    }

    [Fact]
    public void Trim_NegativeTarget_ThrowsArgumentOutOfRangeException()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject());
        
        Assert.Throws<ArgumentOutOfRangeException>(() => pool.Trim(-1));
    }

    [Fact]
    public void Trim_TargetLargerThanCurrent_DoesNothing()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject());
        
        var obj = pool.Rent();
        pool.Return(obj);
        
        Assert.Equal(1, pool.AvailableCount);
        
        pool.Trim(10);
        
        Assert.Equal(1, pool.AvailableCount);
    }

    [Fact]
    public void ObjectPoolDiagnostics_ToString_FormatsCorrectly()
    {
        var diag = new ObjectPoolDiagnostics
        {
            RentCount = 100,
            ReturnCount = 95,
            CreateCount = 10,
            DiscardCount = 5,
            AvailableCount = 8,
            HitRate = 0.90
        };
        
        var str = diag.ToString();
        
        Assert.Contains("100", str);
        Assert.Contains("95", str);
        Assert.Contains("10", str);
        Assert.Contains("5", str);
        Assert.Contains("8", str);
        Assert.Contains("90", str); // Hit rate percentage
    }

    [Fact]
    public async Task RentAndReturn_HighConcurrency_ThreadSafe()
    {
        var pool = new ObjectPool<TestObject>(() => new TestObject(), enableDiagnostics: true);
        const int parallelism = 100;
        const int iterations = 50;
        
        var tasks = Enumerable.Range(0, parallelism).Select(async _ =>
        {
            for (int i = 0; i < iterations; i++)
            {
                var obj = pool.Rent();
                await Task.Delay(1);
                pool.Return(obj);
            }
        });
        
        await Task.WhenAll(tasks);
        
        var diag = pool.GetDiagnostics();
        
        Assert.Equal(parallelism * iterations, diag.RentCount);
        Assert.Equal(parallelism * iterations, diag.ReturnCount);
    }

    [Fact]
    public void Diagnostics_Empty_HasZeroValues()
    {
        var empty = ObjectPoolDiagnostics.Empty;
        
        Assert.Equal(0, empty.RentCount);
        Assert.Equal(0, empty.ReturnCount);
        Assert.Equal(0, empty.CreateCount);
        Assert.Equal(0, empty.DiscardCount);
        Assert.Equal(0, empty.AvailableCount);
        Assert.Equal(0.0, empty.HitRate);
    }

    #endregion
}
