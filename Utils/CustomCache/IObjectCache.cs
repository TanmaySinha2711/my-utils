namespace Utils.CustomCache;

public interface IObjectCache<T>
{
    /// <summary>
    /// Gets the current number of items in the cache
    /// </summary>
    int Count { get; }

    /// <summary>
    /// Gets the maximum capacity of the cache
    /// </summary>
    int Capacity { get; }

    /// <summary>
    /// Gets an item from the cache or adds it using the provided factory function
    /// </summary>
    /// <param name="key">The cache key</param>
    /// <param name="factory">Factory function to create the item if not found in cache</param>
    /// <returns>The cached or newly created item</returns>
    Task<T> GetOrAddAsync(string key, Func<Task<T>> factory);

    /// <summary>
    /// Sets an item in the cache
    /// </summary>
    /// <param name="key">The cache key</param>
    /// <param name="value">The value to cache</param>
    void SetEntry(string key, T value);

    /// <summary>
    /// Tries to get a value from the cache
    /// </summary>
    /// <param name="key">The cache key</param>
    /// <param name="value">The cached value if found</param>
    /// <returns>True if the key was found, false otherwise</returns>
    bool TryGetValue(string key, out T value);

    /// <summary>
    /// Checks if a key exists in the cache
    /// </summary>
    /// <param name="key">The cache key</param>
    /// <returns>True if the key exists, false otherwise</returns>
    bool ContainsKey(string key);

    /// <summary>
    /// Removes an item from the cache
    /// </summary>
    /// <param name="key">The cache key</param>
    /// <returns>True if the item was removed, false if it wasn't found</returns>
    bool RemoveEntry(string key);
}