using Microsoft.Extensions.Caching.Memory;
using System.Collections.Concurrent;

namespace Utils.CustomCache;

public class LruMemoryCache<T> : IObjectCache<T>, IDisposable
{
    private readonly LinkedList<string> _lruList = [];
    private readonly ReaderWriterLockSlim _lruLock = new();
    private readonly ConcurrentDictionary<string, LinkedListNode<string>> _lruMap = new();
    private readonly MemoryCache _memoryCache;
    private readonly Action<string, T> _onEvicted;
    private readonly TimeSpan _ttl;
    private volatile bool _disposed;

    public LruMemoryCache(int capacity, TimeSpan ttl, Action<string, T> onEvicted = null)
    {
        if (capacity <= 0)
        {
            throw new ArgumentException("Capacity must be positive", nameof(capacity));
        }

        if (ttl <= TimeSpan.Zero)
        {
            throw new ArgumentException("TTL must be positive", nameof(ttl));
        }

        Capacity = capacity;
        _ttl = ttl;
        _onEvicted = onEvicted;
        _memoryCache = new(new MemoryCacheOptions
        {
            SizeLimit = capacity * 2
        });
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        if (_disposed)
        {
            return;
        }

        _lruLock.EnterWriteLock();
        try
        {
            _memoryCache.Dispose();
            _lruMap.Clear();
            _lruList.Clear();
        }
        finally
        {
            _lruLock.ExitWriteLock();
            _lruLock.Dispose();
            _disposed = true;
        }
    }

    public async Task<T> GetOrAddAsync(string key, Func<Task<T>> factory)
    {
        ThrowIfDisposed();

        // Fast path - try to get from cache first
        if (_memoryCache.TryGetValue(key, out T cachedValue))
        {
            UpdateLruPosition(key);
            return cachedValue;
        }

        // Slow path - create new value
        var newValue = await factory().ConfigureAwait(false);
        SetEntry(key, newValue);
        return newValue;
    }

    public void SetEntry(string key, T value)
    {
        ThrowIfDisposed();

        _lruLock.EnterWriteLock();
        try
        {
            if (_lruMap.TryGetValue(key, out var existingNode))
            {
                MoveToFrontUnsafe(key);
                _memoryCache.Set(key, value, CreateCacheOptions());
                return;
            }

            // Enforce capacity limit
            EvictIfNeededUnsafe();

            // Add new entry
            var node = _lruList.AddFirst(key);
            _lruMap[key] = node;
            _memoryCache.Set(key, value, CreateCacheOptions());
        }
        finally
        {
            _lruLock.ExitWriteLock();
        }
    }

    public bool TryGetValue(string key, out T value)
    {
        ThrowIfDisposed();

        if (_memoryCache.TryGetValue(key, out value!))
        {
            UpdateLruPosition(key);
            return true;
        }

        value = default!;
        return false;
    }

    public bool ContainsKey(string key)
    {
        ThrowIfDisposed();
        return _memoryCache.TryGetValue(key, out _);
    }

    public bool RemoveEntry(string key)
    {
        ThrowIfDisposed();

        _lruLock.EnterWriteLock();
        try
        {
            if (_lruMap.TryRemove(key, out var node))
            {
                _lruList.Remove(node);

                if (_memoryCache.TryGetValue(key, out T value))
                {
                    _memoryCache.Remove(key);
                    _onEvicted?.Invoke(key, value);
                    return true;
                }
            }

            return false;
        }
        finally
        {
            _lruLock.ExitWriteLock();
        }
    }

    public int Count => _lruMap.Count;

    public int Capacity { get; }

    private void UpdateLruPosition(string key)
    {
        // Use read lock first for common case
        _lruLock.EnterReadLock();
        try
        {
            if (!_lruMap.ContainsKey(key))
            {
                return;
            }
        }
        finally
        {
            _lruLock.ExitReadLock();
        }

        // Upgrade to write lock to actually move
        _lruLock.EnterWriteLock();
        try
        {
            MoveToFrontUnsafe(key);
        }
        finally
        {
            _lruLock.ExitWriteLock();
        }
    }

    private void MoveToFrontUnsafe(string key)
    {
        if (_lruMap.TryGetValue(key, out var node))
        {
            _lruList.Remove(node);
            _lruList.AddFirst(node);
        }
    }

    private void EvictIfNeededUnsafe()
    {
        while (_lruList.Count >= Capacity)
        {
            var oldestKey = _lruList.Last!.Value;
            _lruList.RemoveLast();

            if (_lruMap.TryRemove(oldestKey, out _))
            {
                if (_memoryCache.TryGetValue(oldestKey, out T evictedValue))
                {
                    _memoryCache.Remove(oldestKey);
                    try
                    {
                        _onEvicted?.Invoke(oldestKey, evictedValue);
                    }
                    catch
                    {
                        // Swallow eviction callback exceptions to prevent cache corruption
                    }
                }
            }
        }
    }

    private MemoryCacheEntryOptions CreateCacheOptions()
    {
        return new()
        {
            AbsoluteExpirationRelativeToNow = _ttl,
            Size = 1,
            PostEvictionCallbacks =
            {
                new()
                {
                    EvictionCallback = OnCacheEviction
                }
            }
        };
    }

    private void OnCacheEviction(object key, object value, EvictionReason reason, object state)
    {
        if (key is not string guid || value is not T typedValue)
        {
            return;
        }

        // Only handle TTL evictions here - LRU evictions are handled manually
        if (reason == EvictionReason.Expired)
        {
            _lruLock.EnterWriteLock();
            try
            {
                if (_lruMap.TryRemove(guid, out var node))
                {
                    _lruList.Remove(node);
                }
            }
            finally
            {
                _lruLock.ExitWriteLock();
            }

            try
            {
                _onEvicted?.Invoke(guid, typedValue);
            }
            catch
            {
                // Swallow eviction callback exceptions
            }
        }
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(nameof(LruMemoryCache<T>));
        }
    }
}