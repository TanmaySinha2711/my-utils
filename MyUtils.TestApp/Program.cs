namespace MyUtils.TestApp;

internal static class Program
{
    private static void Main(string[] args)
    {
        SimulateManagedQueue.Run().Wait();
    }
}