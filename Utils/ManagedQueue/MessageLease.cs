namespace Utils.ManagedQueue;

/// <summary>
/// Represents a lease on a message from the <see cref="ManagedQueue{T}"/>.
/// The lease must be completed by calling <see cref="Ack"/> or <see cref="NackAsync"/>.
/// </summary>
/// <typeparam name="T">The type of message.</typeparam>
public sealed class MessageLease<T> : IAsyncDisposable
{
    private readonly ManagedQueue<T> _queue;
    private readonly (T Message, Guid MessageId, int RedeliveryCount) _messageDetails;
    private readonly Guid _deliveryTag;
    private int _completed; // Use Interlocked for thread safety
    private readonly CancellationTokenSource? _ttlCts;

    internal MessageLease(ManagedQueue<T> queue, (T Message, Guid MessageId, int RedeliveryCount) messageDetails, Guid deliveryTag, TimeSpan? leaseTimeout)
    {
        _queue = queue;
        _messageDetails = messageDetails;
        _deliveryTag = deliveryTag;
        if (leaseTimeout.HasValue)
        {
            _ttlCts = new CancellationTokenSource();
            Task.Run(async () =>
            {
                try
                {
                    await Task.Delay(leaseTimeout.Value, _ttlCts.Token);
                    if (Interlocked.CompareExchange(ref _completed, 1, 0) == 0)
                    {
                        // Timer won the race, expire the lease and take responsibility for cleanup
                        _queue.ExpireLease(_deliveryTag);
                        _ttlCts.Dispose();
                    }
                    // If we're here, Ack/Nack/Dispose won the race. They are responsible for cleanup.
                }
                catch (OperationCanceledException)
                {
                    // This is the normal path when Ack/Nack/Dispose cancel the timer.
                    // The one who cancelled is responsible for cleanup.
                }
            });
        }
    }

    /// <summary>
    /// Gets the message content.
    /// </summary>
    public T Message => _messageDetails.Message;

    /// <summary>
    /// Gets the stable identifier for this message.
    /// </summary>
    public Guid MessageId => _messageDetails.MessageId;

    /// <summary>
    /// Gets the number of times this message has been redelivered.
    /// </summary>
    public int RedeliveryCount => _messageDetails.RedeliveryCount;

    /// <summary>
    /// Acknowledges the message, confirming successful processing.
    /// </summary>
    public void Ack()
    {
        // Only allow one completion path: if it wasn't already completed, we proceed
        if (Interlocked.CompareExchange(ref _completed, 1, 0) != 0)
        {
            return;
        }

        if (_ttlCts != null)
        {
            _ttlCts.Cancel();
            _ttlCts.Dispose();
        }
        _queue.Ack(_deliveryTag);
    }

    /// <summary>
    /// Negatively acknowledges the message, indicating it was not processed successfully.
    /// </summary>
    /// <param name="requeue">If true, the message will be requeued for another attempt.</param>
    public async Task NackAsync(bool requeue = false)
    {
        // Only allow one completion path: if it wasn't already completed, we proceed
        if (Interlocked.CompareExchange(ref _completed, 1, 0) != 0)
        {
            return;
        }

        if (_ttlCts != null)
        {
            await _ttlCts.CancelAsync();
            _ttlCts.Dispose();
        }
        await _queue.NackAsync(_deliveryTag, requeue);
    }

    /// <summary>
    /// Disposes the lease, automatically nacking the message if it hasn't been completed.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.CompareExchange(ref _completed, 1, 0) != 0)
        {
            return;
        }

        if (_ttlCts != null)
        {
            await _ttlCts.CancelAsync();
            _ttlCts.Dispose();
        }
        await _queue.NackAsync(_deliveryTag, requeue: false);
    }
}
