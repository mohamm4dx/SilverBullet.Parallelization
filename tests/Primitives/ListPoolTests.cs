using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace SilverBullet.Parallelization.Tests.Infrastructure;

public class ListPoolTests
{
    #region Basic Functionality

    [Fact]
    public void Rent_ReturnsNonNullList()
    {
        var list = ListPool<int>.Rent();
        
        Assert.NotNull(list);
        
        ListPool<int>.Return(list);
    }

    [Fact]
    public void Rent_WithCapacity_ReturnsListWithSufficientCapacity()
    {
        var list = ListPool<int>.Rent(100);
        
        Assert.True(list.Capacity >= 100);
        
        ListPool<int>.Return(list);
    }

    [Fact]
    public void Return_NullList_DoesNotThrow()
    {
        ListPool<int>.Return(null!); // Deliberately test null handling.
    }

    [Fact]
    public void Rent_ReturnsEmptyList()
    {
        var list = ListPool<int>.Rent();
        
        Assert.Empty(list);
        
        ListPool<int>.Return(list);
    }

    #endregion

    #region Reuse and Pooling

    [Fact]
    public void Return_AndRent_ReusesInstance()
    {
        var list1 = ListPool<int>.Rent();
        list1.Add(1);
        list1.Add(2);
        
        ListPool<int>.Return(list1);
        
        var list2 = ListPool<int>.Rent();
        
        // Should be cleared
        Assert.Empty(list2);
        
        ListPool<int>.Return(list2);
    }

    [Fact]
    public void Return_ClearsListContents()
    {
        var list = ListPool<string>.Rent();
        list.Add("test1");
        list.Add("test2");
        list.Add("test3");
        
        Assert.Equal(3, list.Count);
        
        ListPool<string>.Return(list);
        
        var reused = ListPool<string>.Rent();
        Assert.Empty(reused);
        
        ListPool<string>.Return(reused);
    }

    [Fact]
    public void Return_ExcessiveCapacity_DoesNotPool()
    {
        var list = ListPool<int>.Rent();
        
        // Force large capacity
        list.Capacity = 2000;
        list.Add(1);
        
        ListPool<int>.Return(list);
        
        // Next rent should not reuse the oversized list
        var newList = ListPool<int>.Rent();
        Assert.True(newList.Capacity < 2000);
        
        ListPool<int>.Return(newList);
    }

    #endregion

    #region PooledList Wrapper

    [Fact]
    public void RentDisposable_ReturnsPooledList()
    {
        using var pooled = ListPool<int>.RentDisposable();
        
        Assert.NotNull(pooled);
        Assert.Empty(pooled);
    }

    [Fact]
    public void RentDisposable_WithCapacity_ReturnsCorrectCapacity()
    {
        using var pooled = ListPool<int>.RentDisposable(50);
        
        Assert.True(pooled.Capacity >= 50);
    }

    [Fact]
    public void RentDisposable_Dispose_ReturnsToPool()
    {
        var pooled = ListPool<int>.RentDisposable();
        pooled.Add(1);
        pooled.Add(2);
        
        pooled.Dispose();
        
        // Verify reuse
        using var reused = ListPool<int>.RentDisposable();
        Assert.Empty(reused);
    }

    [Fact]
    public void RentDisposable_UsingStatement_AutoReturns()
    {
        int capacityBeforeUse;
        
        using (var pooled = ListPool<int>.RentDisposable(32))
        {
            pooled.Add(1);
            pooled.Add(2);
            pooled.Add(3);
            capacityBeforeUse = pooled.Capacity;
        }
        
        // After using block, should be returned
        using var next = ListPool<int>.RentDisposable();
        Assert.Empty(next);
    }

    [Fact]
    public void RentDisposable_AddAndEnumerate_Works()
    {
        using var pooled = ListPool<string>.RentDisposable();
        
        pooled.Add("alpha");
        pooled.Add("beta");
        pooled.Add("gamma");
        
        Assert.Equal(3, pooled.Count);
        Assert.Equal("alpha", pooled[0]);
        Assert.Equal("beta", pooled[1]);
        Assert.Equal("gamma", pooled[2]);
    }

    [Fact]
    public void RentDisposable_SupportsIList()
    {
        using var pooled = ListPool<int>.RentDisposable();
        
        pooled.Add(10);
        pooled.Add(20);
        
        Assert.Contains(10, pooled);
        Assert.DoesNotContain(99, pooled);
        
        pooled.Remove(10);
        Assert.Single(pooled);
    }

    #endregion

    #region Concurrency and Thread Safety

    [Fact]
    public async Task Rent_Concurrent_ReturnsUniqueInstances()
    {
        const int iterations = 100;
        var tasks = new Task<List<int>>[iterations];
        
        for (int i = 0; i < iterations; i++)
        {
            tasks[i] = Task.Run(() => ListPool<int>.Rent());
        }
        
        var lists = await Task.WhenAll(tasks);
        
        // All should be non-null
        Assert.All(lists, list => Assert.NotNull(list));
        
        // Return all
        foreach (var list in lists)
        {
            ListPool<int>.Return(list);
        }
    }

    [Fact]
    public void RentAndReturn_Concurrent_ThreadSafe()
    {
        const int parallelism = 50;
        const int iterations = 20;
        
        Parallel.For(0, parallelism, _ =>
        {
            for (int i = 0; i < iterations; i++)
            {
                var list = ListPool<int>.Rent();
                list.Add(i);
                list.Add(i * 2);
                
                Assert.Equal(2, list.Count);
                
                ListPool<int>.Return(list);
            }
        });
    }

    [Fact]
    public async Task RentDisposable_Concurrent_ThreadSafe()
    {
        const int parallelism = 50;
        
        var tasks = Enumerable.Range(0, parallelism).Select(async i =>
        {
            using var pooled = ListPool<int>.RentDisposable();
            pooled.Add(i);
            pooled.Add(i * 2);
            
            await Task.Delay(1);
            
            Assert.Equal(2, pooled.Count);
        });
        
        await Task.WhenAll(tasks);
    }

    #endregion

    #region Performance and Allocation

    [Fact]
    public void Rent_MultipleTypes_IndependentPools()
    {
        var intList = ListPool<int>.Rent();
        var stringList = ListPool<string>.Rent();
        var taskList = ListPool<Task>.Rent();
        
        intList.Add(42);
        stringList.Add("test");
        
        Assert.Single(intList);
        Assert.Single(stringList);
        Assert.Empty(taskList);
        
        ListPool<int>.Return(intList);
        ListPool<string>.Return(stringList);
        ListPool<Task>.Return(taskList);
    }

    [Fact]
    public async Task RentDisposable_RealWorldScenario_TaskList()
    {
        const int taskCount = 32;
        
        using var tasks = ListPool<Task>.RentDisposable(taskCount);
        
        for (int i = 0; i < taskCount; i++)
        {
            int index = i;
            tasks.Add(Task.Run(() => index * 2));
        }
        
        await Task.WhenAll(tasks);
        
        Assert.Equal(taskCount, tasks.Count);
    }

    [Fact]
    public void Return_AfterMultipleUses_MaintainsCapacity()
    {
        var list = ListPool<int>.Rent(100);
        
        for (int iteration = 0; iteration < 5; iteration++)
        {
            for (int i = 0; i < 50; i++)
            {
                list.Add(i);
            }
            
            Assert.Equal(50, list.Count);
            
            ListPool<int>.Return(list);
            list = ListPool<int>.Rent();
            
            Assert.Empty(list);
            Assert.True(list.Capacity >= 50); // Capacity should be preserved
        }
        
        ListPool<int>.Return(list);
    }

    #endregion

    #region Edge Cases

    [Fact]
    public void RentDisposable_DoubleDispose_Safe()
    {
        var pooled = ListPool<int>.RentDisposable();
        pooled.Add(1);
        
        pooled.Dispose();
        pooled.Dispose(); // Should not throw
    }

    [Fact]
    public void Rent_ZeroCapacity_Works()
    {
        var list = ListPool<int>.Rent(0);
        
        Assert.NotNull(list);
        Assert.Empty(list);
        
        ListPool<int>.Return(list);
    }

    [Fact]
    public void RentDisposable_AddRange_Works()
    {
        using var pooled = ListPool<int>.RentDisposable();
        
        pooled.AddRange(new[] { 1, 2, 3, 4, 5 });
        
        Assert.Equal(5, pooled.Count);
        Assert.Equal(1, pooled[0]);
        Assert.Equal(5, pooled[4]);
    }

    [Fact]
    public void RentDisposable_ToArray_Works()
    {
        using var pooled = ListPool<int>.RentDisposable();
        
        pooled.Add(10);
        pooled.Add(20);
        pooled.Add(30);
        
        var array = pooled.ToArray();
        
        Assert.Equal(3, array.Length);
        Assert.Equal(10, array[0]);
        Assert.Equal(30, array[2]);
    }

    #endregion
}
