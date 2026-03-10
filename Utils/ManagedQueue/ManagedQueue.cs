using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace Utils.ManagedQueue;

/// <summary>
/// A thread-safe, in-process queue with backpressure handling, message acknowledgment, and redelivery semantics.
/// </summary>
/// <typeparam name="T">The type of message in the queue.</typeparam>
public sealed class ManagedQueue<T> : IAsyncDisposable
{
    private const int _initialRedeliveryCount = 0;
    private const double _shutdownTimeoutSeconds = 5;
    private const int _shutdownDelayMilliseconds = 25;

    private readonly Channel<(T Message, Guid MessageId, int RedeliveryCount)> _channel;
    private readonly SemaphoreSlim _prefetchSemaphore;
    private readonly QueueOptions _options;
    private readonly ConcurrentDictionary<Guid, (T Message, Guid MessageId, int RedeliveryCount)> _inProgress = new();
    private readonly CancellationTokenSource _disposeCts = new();

    private long _totalEnqueued;
    private long _totalAcknowledged;
    private long _totalRejected;
    private long _totalDropped;

    /// <summary>
    /// Raised when a message is dropped from the queue, either due to the queue being full or exceeding the max redelivery count.
    /// </summary>
    public event EventHandler<MessageEventArgs<T>>? MessageDropped;

    public ManagedQueue(QueueOptions options)
    {
        _options = options;
        _channel = Channel.CreateBounded<(T Message, Guid MessageId, int RedeliveryCount)>(
            new BoundedChannelOptions(options.MaxSize)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = false, // Allow multiple concurrent consumers
                SingleWriter = false
            });
        _prefetchSemaphore = new SemaphoreSlim(options.PrefetchCount, options.PrefetchCount);
    }

    /// <summary>
    /// Gets the current number of messages waiting in the queue.
    /// </summary>
    public int Count => _channel.Reader.Count;

    /// <summary>
    /// Gets the number of messages currently being processed.
    /// </summary>
    public int InProgressCount => _options.PrefetchCount - _prefetchSemaphore.CurrentCount;

    /// <summary>
    /// Gets the total number of messages that have been successfully enqueued.
    /// </summary>
    public long TotalEnqueued => Interlocked.Read(ref _totalEnqueued);

    /// <summary>
    /// Gets the total number of messages that have been acknowledged.
    /// </summary>
    public long TotalAcknowledged => Interlocked.Read(ref _totalAcknowledged);

    /// <summary>
    /// Gets the total number of messages that have been rejected (nacked without requeue).
    /// </summary>
    public long TotalRejected => Interlocked.Read(ref _totalRejected);

    /// <summary>
    /// Gets the total number of messages that have been dropped.
    /// </summary>
    public long TotalDropped => Interlocked.Read(ref _totalDropped);

    /// <summary>
    /// Enqueues a message. If the queue is full, the oldest message is dropped.
    /// </summary>
    /// <param name="message">The message to enqueue.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    public async ValueTask EnqueueAsync(T message, CancellationToken cancellationToken = default)
    {
        if (_channel.Reader.Count >= _options.MaxSize)
        {
            if (_channel.Reader.TryRead(out var dropped))
            {
                Interlocked.Increment(ref _totalDropped);
                MessageDropped?.Invoke(this, new MessageEventArgs<T>(dropped.Message, MessageDropReason.QueueFull, dropped.RedeliveryCount));
            }
        }

        await _channel.Writer.WriteAsync((message, Guid.NewGuid(), _initialRedeliveryCount), cancellationToken);
        Interlocked.Increment(ref _totalEnqueued);
    }

    /// <summary>
    /// Dequeues messages from the queue as an asynchronous enumerable.
    /// </summary>
    /// <param name="cancellationToken">A cancellation token to signal the end of consumption.</param>
    /// <returns>An <see cref="IAsyncEnumerable{T}"/> of message leases.</returns>
    public async IAsyncEnumerable<MessageLease<T>> DequeueAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(_disposeCts.Token, cancellationToken);
        while (!linkedCts.Token.IsCancellationRequested)
        {
            await _prefetchSemaphore.WaitAsync(linkedCts.Token).ConfigureAwait(false);
            (T, Guid, int) item;
            try
            {
                item = await _channel.Reader.ReadAsync(linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                _prefetchSemaphore.Release();
                yield break;
            }

            var deliveryTag = Guid.NewGuid();
            var lease = new MessageLease<T>(this, item, deliveryTag, _options.LeaseTimeout);

            if (!_inProgress.TryAdd(deliveryTag, item))
            {
                // This should be exceptionally rare. If it happens, release the slot and requeue the item.
                _prefetchSemaphore.Release();
                await RequeueAsync(item);
                continue;
            }
            yield return lease;
        }
    }

    internal void Ack(Guid deliveryTag)
    {
        if (_inProgress.TryRemove(deliveryTag, out _))
        {
            Interlocked.Increment(ref _totalAcknowledged);
            _prefetchSemaphore.Release();
        }
    }

    internal async Task NackAsync(Guid deliveryTag, bool requeue)
    {
        if (!_inProgress.TryRemove(deliveryTag, out var item))
        {
            return;
        }
        _prefetchSemaphore.Release();

        if (requeue && item.RedeliveryCount < _options.MaxRedeliveryCount)
        {
            await RequeueAsync(item);
        }
        else
        {
            Interlocked.Increment(ref _totalRejected);
            if (requeue)
            {
                Interlocked.Increment(ref _totalDropped);
                MessageDropped?.Invoke(this, new MessageEventArgs<T>(item.Message, MessageDropReason.MaxRedeliveryExceeded, item.RedeliveryCount));
            }
        }
    }

    internal void ExpireLease(Guid deliveryTag)
    {
        if (_inProgress.TryRemove(deliveryTag, out var item))
        {
            _prefetchSemaphore.Release();
            Interlocked.Increment(ref _totalDropped);
            MessageDropped?.Invoke(this, new MessageEventArgs<T>(item.Message, MessageDropReason.LeaseExpired, item.RedeliveryCount));
        }
    }

    private async ValueTask RequeueAsync((T Message, Guid MessageId, int RedeliveryCount) item)
    {
        try
        {
            await _channel.Writer.WriteAsync((item.Message, item.MessageId, item.RedeliveryCount + 1), _disposeCts.Token);
        }
        catch (ChannelClosedException)
        {
            // Ignore if channel is closed during shutdown.
        }
    }

    /// <summary>
    /// Signals the queue to complete and waits for all processing to finish.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        await _disposeCts.CancelAsync();
        _channel.Writer.TryComplete();

        using var shutdownTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(_shutdownTimeoutSeconds));
        try
        {
            while (InProgressCount > 0)
            {
                await Task.Delay(_shutdownDelayMilliseconds, shutdownTimeout.Token);
            }
        }
        catch (OperationCanceledException)
        {
            // Timeout reached, in-progress items at this point will be abandoned.
        }
        while (_channel.Reader.TryRead(out _)) { }
        await _channel.Reader.Completion;

        _prefetchSemaphore.Dispose();
        _disposeCts.Dispose();
    }
}