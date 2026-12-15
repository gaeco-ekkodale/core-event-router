// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using System.Collections;
using System.Diagnostics.CodeAnalysis;

namespace Gaeco.EventRouter.Api.Graph;

/// <summary>
/// A map from a string to a value for a handful of entries, in one array: a node's properties and
/// existence, a property's contributions. A dictionary costs about 200 bytes before its first entry;
/// this costs 56 bytes plus 8 to 24 per entry, and the graph holds over a million of them.
/// </summary>
/// <remarks>
/// Keys are mostly pooled strings, so a lookup compares references before it compares ordinally;
/// linear search beats hashing at this size. Entries keep the order they were added in; removing one
/// moves the later ones up. Not thread-safe; the graph's lock guards it.
/// </remarks>
public sealed class SmallMap<TValue> : IEnumerable<KeyValuePair<string, TValue>>
{
    private KeyValuePair<string, TValue>[] _entries;
    private int _count;

    public SmallMap() => _entries = [];

    /// <param name="capacity">Room for this many entries, e.g. the number a document holds.</param>
    public SmallMap(int capacity) => _entries = capacity == 0 ? [] : new KeyValuePair<string, TValue>[capacity];

    /// <summary>A copy with the same entries in the same order.</summary>
    public SmallMap(SmallMap<TValue> other)
    {
        _entries = other._count == 0 ? [] : other._entries.AsSpan(0, other._count).ToArray();
        _count = other._count;
    }

    public int Count => _count;

    public TValue this[string key]
    {
        get
        {
            var index = IndexOf(key);
            return index >= 0 ? _entries[index].Value : throw new KeyNotFoundException($"The key '{key}' is not in the map.");
        }
        set
        {
            var index = IndexOf(key);
            if (index >= 0)
                _entries[index] = new KeyValuePair<string, TValue>(_entries[index].Key, value);
            else
                Append(key, value);
        }
    }

    public IEnumerable<string> Keys => this.Select(e => e.Key);
    public IEnumerable<TValue> Values => this.Select(e => e.Value);

    public bool ContainsKey(string key) => IndexOf(key) >= 0;

    public bool TryGetValue(string key, [MaybeNullWhen(false)] out TValue value)
    {
        var index = IndexOf(key);
        if (index < 0)
        {
            value = default;
            return false;
        }
        value = _entries[index].Value;
        return true;
    }

    public TValue? GetValueOrDefault(string key) => TryGetValue(key, out var value) ? value : default;

    /// <summary>Adds the entry unless the key is there already.</summary>
    public bool TryAdd(string key, TValue value)
    {
        if (IndexOf(key) >= 0)
            return false;
        Append(key, value);
        return true;
    }

    public bool Remove(string key)
    {
        var index = IndexOf(key);
        if (index < 0)
            return false;
        _count--;
        Array.Copy(_entries, index + 1, _entries, index, _count - index);
        _entries[_count] = default;
        return true;
    }

    public Enumerator GetEnumerator() => new(this);
    IEnumerator<KeyValuePair<string, TValue>> IEnumerable<KeyValuePair<string, TValue>>.GetEnumerator() => GetEnumerator();
    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private int IndexOf(string key)
    {
        var entries = _entries;
        for (var i = 0; i < _count; i++)
        {
            if (ReferenceEquals(entries[i].Key, key))
                return i;
        }
        for (var i = 0; i < _count; i++)
        {
            if (string.Equals(entries[i].Key, key, StringComparison.Ordinal))
                return i;
        }
        return -1;
    }

    private void Append(string key, TValue value)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (_count == _entries.Length)
            Array.Resize(ref _entries, _count == 0 ? 1 : _count * 2);
        _entries[_count++] = new KeyValuePair<string, TValue>(key, value);
    }

    /// <summary>Walks the entries in order; the map must not change meanwhile.</summary>
    public struct Enumerator(SmallMap<TValue> map) : IEnumerator<KeyValuePair<string, TValue>>
    {
        private int _index = -1;

        public readonly KeyValuePair<string, TValue> Current => map._entries[_index];
        readonly object IEnumerator.Current => Current;

        public bool MoveNext() => ++_index < map._count;
        public void Reset() => _index = -1;
        public readonly void Dispose()
        {
        }
    }
}

/// <summary>
/// A set of a handful of strings in one array, e.g. the sources asserting a relation; as
/// <see cref="SmallMap{TValue}"/>, with the order they were added in.
/// </summary>
public sealed class SmallSet : IReadOnlyCollection<string>
{
    private string[] _items;
    private int _count;

    public SmallSet() => _items = [];

    public SmallSet(SmallSet other)
    {
        _items = other._count == 0 ? [] : other._items.AsSpan(0, other._count).ToArray();
        _count = other._count;
    }

    public int Count => _count;

    public bool Contains(string item) => IndexOf(item) >= 0;

    public bool Add(string item)
    {
        ArgumentNullException.ThrowIfNull(item);
        if (IndexOf(item) >= 0)
            return false;
        if (_count == _items.Length)
            Array.Resize(ref _items, _count == 0 ? 1 : _count * 2);
        _items[_count++] = item;
        return true;
    }

    public bool Remove(string item)
    {
        var index = IndexOf(item);
        if (index < 0)
            return false;
        _count--;
        Array.Copy(_items, index + 1, _items, index, _count - index);
        _items[_count] = null!;
        return true;
    }

    public IEnumerator<string> GetEnumerator()
    {
        for (var i = 0; i < _count; i++)
            yield return _items[i];
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private int IndexOf(string item)
    {
        for (var i = 0; i < _count; i++)
        {
            if (ReferenceEquals(_items[i], item) || string.Equals(_items[i], item, StringComparison.Ordinal))
                return i;
        }
        return -1;
    }
}
