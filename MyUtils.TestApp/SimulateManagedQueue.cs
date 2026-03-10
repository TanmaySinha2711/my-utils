using Utils.ManagedQueue;

namespace MyUtils.TestApp;

internal class SimulateManagedQueue
{
    public static async Task Run()
    {
        await using var queue = new ManagedQueue<string>(new QueueOptions
        {
            MaxSize = 100,
            PrefetchCount = 10,
            MaxRedeliveryCount = 3
        });

        queue.MessageDropped += (sender, args) =>
        {
            Console.WriteLine($"DROPPED: {args.Message} (Reason: {args.Reason}, Redeliveries: {args.RedeliveryCount})");
        };

        // Producer
        _ = Task.Run(async () =>
        {
            for (var i = 0; i < 150; i++)
            {
                await queue.EnqueueAsync($"Message {i}");
                await Task.Delay(100); // Simulate fast arrival
            }
        });

        // Consumer
        _ = Task.Run(async () =>
        {
            await foreach (var lease in queue.DequeueAsync())
            {
                Console.WriteLine($"Dequeued: {lease.Message} (ID: {lease.MessageId}, Redelivery: {lease.RedeliveryCount})");
                try
                {
                    await Task.Delay(250); // Simulate work
                    if (Random.Shared.Next(10) < 8) // 80% chance of success
                    {
                        lease.Ack();
                        Console.WriteLine($"ACKED: {lease.Message}");
                    }
                    else
                    {
                        lease.NackAsync(true);
                        Console.WriteLine($"NACKED/REQUEUE: {lease.Message}");
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Processing Error: {ex.Message}");
                    lease.NackAsync(true);
                }
            }
        });


        // Stats Loop
        while (true)
        {
            Console.WriteLine(
                $"Queue Stats:\n" +
                $"  In Queue: {queue.Count}\n" +
                $"  In Progress: {queue.InProgressCount}\n" +
                $"  Total Enqueued: {queue.TotalEnqueued}\n" +
                $"  Total Acknowledged: {queue.TotalAcknowledged}\n" +
                $"  Total Rejected (Final): {queue.TotalRejected}\n" +
                $"  Total Dropped: {queue.TotalDropped}\n" +
                $"---------------------------------");
            await Task.Delay(1000);
        }
    }
}
