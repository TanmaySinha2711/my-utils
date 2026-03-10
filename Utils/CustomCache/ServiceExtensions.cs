using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
namespace Utils.CustomCache;

public static class ServiceExtensions
{
    /// <summary>
    ///     Registers an LruMemoryCache as a singleton IObjectCache<T> in the DI container.
    /// </summary>
    /// <typeparam name="T">Type of objects to cache</typeparam>
    /// <param name="services">The IServiceCollection</param>
    /// <param name="capacity">Maximum number of items in the cache</param>
    /// <param name="ttl">Time-to-live for cache entries</param>
    /// <param name="onEvicted">Optional eviction callback</param>
    /// <returns>The IServiceCollection for chaining</returns>
    public static IServiceCollection AddLruObjectCache<T>(
        this IServiceCollection services,
        int capacity,
        TimeSpan ttl,
        Action<string, T> onEvicted = null)
    {
        services.AddSingleton<IObjectCache<T>>(provider => new LruMemoryCache<T>(
            capacity,
            ttl,
            onEvicted
        ));
        return services;
    }

    /// <summary>
    ///     Registers an LruMemoryCache as a singleton IObjectCache
    ///     <T>
    ///         in the DI container,
    ///         with an eviction callback that uses ILogger<T>.
    /// </summary>
    public static IServiceCollection AddLruObjectCacheWithLogging<T>(
        this IServiceCollection services,
        int capacity,
        TimeSpan ttl)
    {
        services.AddSingleton<IObjectCache<T>>(provider =>
        {
            var logger = provider.GetRequiredService<ILogger<T>>();
            return new LruMemoryCache<T>(
                capacity,
                ttl,
                (key, obj) => logger.LogDebug("Evicted cache key {Key}", key)
            );
        });
        return services;
    }
}