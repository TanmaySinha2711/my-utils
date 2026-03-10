namespace Utils.ManagedQueue;

/// <summary>
/// Specifies the reason a message was dropped from the queue.
/// </summary>
public enum MessageDropReason
{
    /// <summary>
    /// The message was dropped because the queue was full.
    /// </summary>
    QueueFull,
    /// <summary>
    /// The message was dropped because it exceeded the maximum redelivery count.
    /// </summary>
    MaxRedeliveryExceeded,
    /// <summary>
    /// The message was dropped because its lease expired while held by a consumer.
    /// </summary>
    LeaseExpired
}
