namespace Utils.ManagedQueue;

/// <summary>
///     Represents configuration options for the thread-safe queue.
/// </summary>
public class QueueOptions
{
    /// <summary>
    ///     Gets or sets the maximum number of messages that can be in the queue.
    /// </summary>
    public int MaxSize { get; init; } = 10000;

    /// <summary>
    ///     Gets or sets the maximum number of unacknowledged messages allowed.
    /// </summary>
    public int PrefetchCount { get; init; } = 10;

    /// <summary>
    ///     Gets or sets the maximum number of redeliveries allowed before dropping.
    /// </summary>
    public int MaxRedeliveryCount { get; init; } = 3;

    /// <summary>
    /// Gets or sets the lease timeout, after which a leased message is automatically dropped if not Acked or Nacked.
    /// </summary>
    public TimeSpan? LeaseTimeout { get; init; } = null;
}