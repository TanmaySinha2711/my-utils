using NUnit.Framework;
using System.Collections.Concurrent;
using Utils.ManagedQueue;

namespace MyUtils.Tests;

// Helper extension for async enumerables used in all tests
public static class AsyncEnumerableExtensions
{
    public static async Task<T> FirstAsync<T>(this IAsyncEnumerable<T> source, CancellationToken cancellationToken = default)
    {
        await foreach (var item in source.WithCancellation(cancellationToken))
        {
            return item;
        }

        throw new InvalidOperationException("Sequence contains no elements");
    }
}

public class ManagedQueueTests
{
    [Test]
    public async Task EnqueueAndAck_MessageIsProcessed()
    {
        // Arrange
        await using var queue = new ManagedQueue<string>(new QueueOptions { MaxSize = 10, PrefetchCount = 1 });

        // Act
        await queue.EnqueueAsync("test");

        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using (var lease = await queue.DequeueAsync(cts.Token).FirstAsync(cts.Token))
        {
            lease.Ack();
            // Assert
            Assert.That(lease.Message, Is.EqualTo("test"));
        }

        Assert.That(queue.TotalEnqueued, Is.EqualTo(1));
        Assert.That(queue.TotalAcknowledged, Is.EqualTo(1));
        Assert.That(queue.Count, Is.EqualTo(0));
        Assert.That(queue.InProgressCount, Is.EqualTo(0));
    }

    [Test]
    public async Task NackAndRequeue_ReachesMaxRedeliveryAndDrops()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 10, PrefetchCount = 1, MaxRedeliveryCount = 2 };
        await using var queue = new ManagedQueue<string>(options);
        var droppedMessages = new ConcurrentBag<MessageEventArgs<string>>();
        queue.MessageDropped += (_, args) => droppedMessages.Add(args);

        // Act
        await queue.EnqueueAsync("test");

        // First attempt
        var cts1 = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using (var lease1 = await queue.DequeueAsync(cts1.Token).FirstAsync(cts1.Token))
        {
            Assert.That(lease1.RedeliveryCount, Is.EqualTo(0));
            await lease1.NackAsync(requeue: true);
        }

        // Second attempt
        var cts2 = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using (var lease2 = await queue.DequeueAsync(cts2.Token).FirstAsync(cts2.Token))
        {
            Assert.That(lease2.RedeliveryCount, Is.EqualTo(1));
            await lease2.NackAsync(requeue: true);
        }

        // Third attempt (final)
        var cts3 = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using (var lease3 = await queue.DequeueAsync(cts3.Token).FirstAsync(cts3.Token))
        {
            Assert.That(lease3.RedeliveryCount, Is.EqualTo(2));
            await lease3.NackAsync(requeue: true); // This should exceed max redelivery and drop
        }

        // Assert
        await Task.Delay(100, cts3.Token); // Give time for the drop event to fire
        Assert.That(queue.Count, Is.EqualTo(0));
        Assert.That(queue.TotalDropped, Is.EqualTo(1));
        Assert.That(droppedMessages, Has.Count.EqualTo(1));
        var droppedArg = droppedMessages.First();
        Assert.That(droppedArg.Message, Is.EqualTo("test"));
        Assert.That(droppedArg.Reason, Is.EqualTo(MessageDropReason.MaxRedeliveryExceeded));
        Assert.That(droppedArg.RedeliveryCount, Is.EqualTo(2));
    }

    [Test]
    public async Task MessageId_IsStableAcrossRetries()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 10, PrefetchCount = 1, MaxRedeliveryCount = 2 };
        await using var queue = new ManagedQueue<string>(options);

        // Act
        await queue.EnqueueAsync("test");
        Guid id1, id2;

        var cts1 = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using (var lease1 = await queue.DequeueAsync(cts1.Token).FirstAsync(cts1.Token))
        {
            id1 = lease1.MessageId;
            await lease1.NackAsync(requeue: true);
        }

        var cts2 = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using (var lease2 = await queue.DequeueAsync(cts2.Token).FirstAsync(cts2.Token))
        {
            id2 = lease2.MessageId;
            lease2.Ack();
        }

        // Assert
        Assert.That(id2, Is.EqualTo(id1));
    }

    [Test]
    public async Task DropOldestBehavior_OnFull()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 1, PrefetchCount = 1 };
        await using var queue = new ManagedQueue<string>(options);
        var droppedMessages = new ConcurrentBag<MessageEventArgs<string>>();
        queue.MessageDropped += (_, args) => droppedMessages.Add(args);

        // Act
        await queue.EnqueueAsync("first");
        await queue.EnqueueAsync("second"); // Should push "first" out

        await Task.Delay(100); // give drop time to fire

        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using var lease = await queue.DequeueAsync(cts.Token).FirstAsync(cts.Token);
        lease.Ack();

        // Assert
        Assert.That(lease.Message, Is.EqualTo("second")); // We should get the second message
        Assert.That(queue.TotalDropped, Is.EqualTo(1)); // The first message should be dropped
        Assert.That(droppedMessages, Has.Count.EqualTo(1));
        var droppedArg = droppedMessages.First();
        Assert.That(droppedArg.Message, Is.EqualTo("first"));
        Assert.That(droppedArg.Reason, Is.EqualTo(MessageDropReason.QueueFull));
        Assert.That(queue.Count, Is.EqualTo(0));
    }

    [Test]
    public async Task Dispose_WithoutAckOrNack_AutoNacks()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 10, PrefetchCount = 1 };
        long rejectedCount = 0;

        await using (var queue = new ManagedQueue<string>(options))
        {
            // Act
            await queue.EnqueueAsync("test");
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await using (var lease = await queue.DequeueAsync(cts.Token).FirstAsync(cts.Token))
            {
                // Don't do anything with the lease, just let it be disposed at the end of the using block
            }
            rejectedCount = queue.TotalRejected;
        }

        // Assert
        Assert.That(1, Is.EqualTo(rejectedCount));
    }

    [Test]
    public async Task LeaseTimeout_DropsMessageWhenLeaseExpires()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 10, PrefetchCount = 1, LeaseTimeout = TimeSpan.FromMilliseconds(200) };
        await using var queue = new ManagedQueue<string>(options);
        var tcs = new TaskCompletionSource<MessageEventArgs<string>>();
        queue.MessageDropped += (_, args) =>
        {
            if (args.Reason == MessageDropReason.LeaseExpired && args.Message == "timeout-test")
            {
                tcs.TrySetResult(args);
            }
        };

        // Act
        await queue.EnqueueAsync("timeout-test");
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using var lease = await queue.DequeueAsync(cts.Token).FirstAsync(cts.Token);
        var droppedArg = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // Assert
        Assert.That(droppedArg.Message, Is.EqualTo("timeout-test"));
        Assert.That(droppedArg.Reason, Is.EqualTo(MessageDropReason.LeaseExpired));
        Assert.That(queue.TotalDropped, Is.EqualTo(1));
        Assert.That(queue.Count, Is.EqualTo(0));
        Assert.That(queue.InProgressCount, Is.EqualTo(0));
    }

    [Test]
    public async Task LeaseTimeout_AckBeforeExpiry_DoesNotDrop()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 10, PrefetchCount = 1, LeaseTimeout = TimeSpan.FromMilliseconds(200) };
        await using var queue = new ManagedQueue<string>(options);
        var dropped = false;
        var tcs = new TaskCompletionSource();
        queue.MessageDropped += (_, args) =>
        {
            if (args.Message == "ack-test")
            {
                dropped = true;
            }

            tcs.TrySetResult();
        };

        // Act
        await queue.EnqueueAsync("ack-test");
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await using var lease = await queue.DequeueAsync(cts.Token).FirstAsync(cts.Token);
        lease.Ack(); // Ack before timeout
        try
        {
            // Wait for a drop event, which should never happen for this message (timeout less than Acks)
            await tcs.Task.WaitAsync(TimeSpan.FromMilliseconds(400));
        }
        catch (TimeoutException) { /* expected */ }

        // Assert
        Assert.That(lease.Message, Is.EqualTo("ack-test"));
        Assert.That(queue.TotalAcknowledged, Is.EqualTo(1));
        Assert.That(dropped, Is.False);
        Assert.That(queue.Count, Is.EqualTo(0));
        Assert.That(queue.InProgressCount, Is.EqualTo(0));
    }

    [Test]
    public async Task DequeueBatchAsync_FillsBatch()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 20, PrefetchCount = 10 };
        await using var queue = new ManagedQueue<int>(options);
        for (var i = 0; i < 10; i++)
        {
            await queue.EnqueueAsync(i);
        }

        // Act
        var batch = await queue.DequeueBatchAsync(5, TimeSpan.FromSeconds(2));

        // Assert
        Assert.That(batch, Has.Count.EqualTo(5));
        Assert.That(queue.InProgressCount, Is.EqualTo(5));
        Assert.That(queue.Count, Is.EqualTo(5));

        // Cleanup
        foreach (var lease in batch)
        {
            lease.Ack();
        }
        Assert.That(queue.InProgressCount, Is.EqualTo(0));
        Assert.That(queue.TotalAcknowledged, Is.EqualTo(5));
    }

    [Test]
    public async Task DequeueBatchAsync_ReturnsPartialBatch_OnTimeout()
    {
        // Arrange
        var options = new QueueOptions { MaxSize = 20, PrefetchCount = 10 };
        await using var queue = new ManagedQueue<int>(options);
        await queue.EnqueueAsync(1);
        await queue.EnqueueAsync(2);

        // Act
        // Request a batch of 5 but only 2 are available, so it should wait and then return the partial batch.
        var batch = await queue.DequeueBatchAsync(5, TimeSpan.FromMilliseconds(100));

        // Assert
        Assert.That(batch, Has.Count.EqualTo(2));
        Assert.That(queue.InProgressCount, Is.EqualTo(2));

        // Cleanup
        foreach (var lease in batch)
        {
            lease.Ack();
        }
    }
}

