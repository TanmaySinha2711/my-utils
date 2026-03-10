namespace Utils.ManagedQueue;

/// <summary>
///     Represents event arguments for a dropped message.
/// </summary>
/// <typeparam name="T">The type of message.</typeparam>
public class MessageEventArgs<T> : EventArgs
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessageEventArgs{T}"/> class.
    /// </summary>
    /// <param name="message">The message that was dropped.</param>
    /// <param name="reason">The reason the message was dropped.</param>
    /// <param name="redeliveryCount">The redelivery count of the message when it was dropped.</param>
    public MessageEventArgs(T message, MessageDropReason reason, int redeliveryCount)
    {
        Message = message;
        Reason = reason;
        RedeliveryCount = redeliveryCount;
    }

    /// <summary>
    ///     Gets the message that was dropped.
    /// </summary>
    public T Message { get; }

    /// <summary>
    ///     Gets the reason the message was dropped.
    /// </summary>
    public MessageDropReason Reason { get; }

    /// <summary>
    ///     Gets the number of times this message had been redelivered.
    /// </summary>
    public int RedeliveryCount { get; }
}