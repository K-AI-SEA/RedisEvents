using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using RedisEvents.Errors;
using StackExchange.Redis;
using ZstdSharp;

namespace RedisEvents.Wire;

/// <summary>
/// zstd compression of message bodies (<c>WIRE.md</c> section 14). A compressed entry carries <c>z</c> = <c>zstd</c>
/// and <c>b</c> is one zstd frame; its dictionary, if any, is named by the frame header and lives in the hash
/// <c>zd:{topic}</c>. Writers opt in per topic; readers need no configuration.
/// </summary>
internal static class BodyCompression
{
    internal const string Zstd = "zstd";
    internal const string CurrentField = "current";
    internal const int Level = 3;
    internal const int MinBodyBytes = 128;
    internal const int MaxBodyBytes = 16 * 1024 * 1024;

    private const uint FrameMagic = 0xFD2FB528;
    private const uint DictionaryMagic = 0xEC30A437;

    /// <summary>The dictionary id a frame names; 0 when it was compressed without one, or is not a frame.</summary>
    internal static uint FrameDictionaryId(ReadOnlySpan<byte> frame)
    {
        // RFC 8878 section 3.1.1.1: magic, descriptor, optional window descriptor, dictionary id.
        if (frame.Length < 6 || BinaryPrimitives.ReadUInt32LittleEndian(frame) != FrameMagic)
        {
            return 0;
        }

        var descriptor = frame[4];
        var size = (descriptor & 3) switch { 0 => 0, 1 => 1, 2 => 2, _ => 4 };
        var at = (descriptor & 0x20) != 0 ? 5 : 6;
        if (size == 0 || frame.Length < at + size)
        {
            return 0;
        }

        uint id = 0;
        for (var i = size - 1; i >= 0; i--)
        {
            id = (id << 8) | frame[at + i];
        }

        return id;
    }

    /// <summary>The id stored in a trained dictionary; 0 for bytes that are not one.</summary>
    internal static uint DictionaryId(ReadOnlySpan<byte> dictionary)
        => dictionary.Length >= 8 && BinaryPrimitives.ReadUInt32LittleEndian(dictionary) == DictionaryMagic
            ? BinaryPrimitives.ReadUInt32LittleEndian(dictionary[4..])
            : 0;

    /// <summary>Expands one frame. <paramref name="dictionary"/> must be the one the frame names.</summary>
    /// <exception cref="StreamTransportException">The frame is corrupt, declares no size, or declares more than the limit.</exception>
    internal static byte[] Decompress(ReadOnlySpan<byte> frame, ZstdReader? dictionary)
    {
        // Unknown is ulong.MaxValue and an error is MaxValue - 1: both fail the limit.
        ulong size;
        try
        {
            size = Decompressor.GetDecompressedSize(frame);
        }
        catch (ZstdException ex)
        {
            throw new StreamTransportException("zstd: the compressed bytes are not a readable frame.", ex);
        }

        if (size > MaxBodyBytes)
        {
            throw new StreamTransportException(
                $"zstd: the frame declares no content size, or more than the {MaxBodyBytes} byte limit.");
        }

        try
        {
            if (dictionary is not null)
            {
                return dictionary.Unwrap(frame, (int)size);
            }

            using var decompressor = new Decompressor();
            var body = new byte[(int)size];
            var written = decompressor.Unwrap(frame, body);
            return written == body.Length ? body : throw new StreamTransportException("zstd: the frame is truncated.");
        }
        catch (ZstdException ex)
        {
            throw new StreamTransportException("zstd: could not decompress.", ex);
        }
    }
}

/// <summary>A dictionary prepared for reading. Preparing one costs far more than expanding a body.</summary>
internal sealed class ZstdReader
{
    private readonly Decompressor decompressor = new();
    private readonly object gate = new();

    internal ZstdReader(byte[] dictionary) => this.decompressor.LoadDictionary(dictionary);

    internal byte[] Unwrap(ReadOnlySpan<byte> frame, int size)
    {
        var body = new byte[size];
        lock (this.gate)
        {
            return this.decompressor.Unwrap(frame, body) == size
                ? body
                : throw new StreamTransportException("zstd: the frame is truncated.");
        }
    }
}

/// <summary>A writer's prepared compressor: level 3, with or without a dictionary.</summary>
internal sealed class ZstdWriter
{
    private readonly Compressor compressor = new(BodyCompression.Level);
    private readonly object gate = new();

    internal ZstdWriter(byte[]? dictionary)
    {
        if (dictionary is not null)
        {
            this.compressor.LoadDictionary(dictionary);
        }
    }

    /// <summary>The frame to write for <paramref name="body"/>, or <see langword="null"/> to write it plain.</summary>
    internal byte[]? Compress(ReadOnlySpan<byte> body)
    {
        if (body.Length is < BodyCompression.MinBodyBytes or > BodyCompression.MaxBodyBytes)
        {
            return null;
        }

        var frame = this.Frame(body);
        return frame.Length < body.Length ? frame : null;
    }

    /// <summary><paramref name="body"/> as one frame, whatever its size and whether or not that is smaller.</summary>
    internal byte[] Frame(ReadOnlySpan<byte> body)
    {
        lock (this.gate)
        {
            return this.compressor.Wrap(body).ToArray();
        }
    }
}

/// <summary>
/// The writer's side for one topic: keeps it at codec version 2 and follows the current dictionary.
/// </summary>
/// <remarks>
/// Only the first load is awaited. Later refreshes run behind the publishes, so a publisher that is
/// loaded never takes an asynchronous detour that could reorder two publishes of one key.
/// </remarks>
internal sealed class TopicCompressor
{
    internal static readonly TimeSpan Refresh = TimeSpan.FromSeconds(60);

    private static readonly ConditionalWeakTable<IConnectionMultiplexer, ConcurrentDictionary<string, TopicCompressor>> Known = new();

    private readonly IConnectionMultiplexer redis;
    // Null for values, which have no topic version to stamp.
    private readonly RedisKey? metaKey;
    private readonly RedisKey dictionariesKey;
    private readonly object gate = new();
    private volatile State? state;
    private Task? loading;

    private TopicCompressor(IConnectionMultiplexer redis, RedisKey? metaKey, RedisKey dictionariesKey)
    {
        this.redis = redis;
        this.metaKey = metaKey;
        this.dictionariesKey = dictionariesKey;
    }

    /// <summary>The one compressor for a topic on a connection.</summary>
    internal static TopicCompressor For(IConnectionMultiplexer redis, string topic)
        => Known.GetOrCreateValue(redis).GetOrAdd(
            (string)StreamKeys.TopicMeta(topic)!,
            _ => new TopicCompressor(redis, StreamKeys.TopicMeta(topic), StreamKeys.Dictionaries(topic)));

    /// <summary>The one compressor for a value dictionaries hash on a connection.</summary>
    internal static TopicCompressor ForValues(IConnectionMultiplexer redis, RedisKey dictionariesKey)
        => Known.GetOrCreateValue(redis).GetOrAdd(
            (string)dictionariesKey!,
            _ => new TopicCompressor(redis, metaKey: null, dictionariesKey));

    internal bool Loaded => this.state is not null;

    /// <summary>The compressor to write with. Only valid once <see cref="Loaded"/>.</summary>
    internal ZstdWriter Current
    {
        get
        {
            var current = this.state ?? throw new InvalidOperationException("The topic compressor is not loaded.");
            if (Stopwatch.GetElapsedTime(current.LoadedAt) >= Refresh)
            {
                _ = this.StartLoad();
            }

            return current.Writer;
        }
    }

    /// <summary>
    /// Loads once. Must complete before a compressed entry is written: the version stamp it sets is what keeps
    /// an older library off the topic.
    /// </summary>
    internal Task LoadAsync() => this.Loaded ? Task.CompletedTask : this.StartLoad();

    private Task StartLoad()
    {
        lock (this.gate)
        {
            return this.loading is { IsCompleted: false } running ? running : this.loading = this.ReadAsync();
        }
    }

    private async Task ReadAsync()
    {
        await Task.Yield();
        try
        {
            var db = this.redis.GetDatabase();
            if (this.metaKey is { } meta)
            {
                await db.HashSetAsync(meta, Admin.StreamAdmin.MetaVersionField, EntryCodec.CompressedCodecVersion).ConfigureAwait(false);
            }

            var id = await db.HashGetAsync(this.dictionariesKey, BodyCompression.CurrentField).ConfigureAwait(false);
            var bytes = id.IsNull ? RedisValue.Null : await db.HashGetAsync(this.dictionariesKey, id).ConfigureAwait(false);
            // A dictionary stored under another id would write frames no reader can resolve.
            if (!bytes.IsNull
                && BodyCompression.DictionaryId((byte[])bytes!).ToString(System.Globalization.CultureInfo.InvariantCulture) != (string?)id)
            {
                bytes = RedisValue.Null;
            }

            var held = bytes.IsNull ? null : (string?)id;
            var previous = this.state;
            var writer = previous is not null && previous.Id == held
                ? previous.Writer
                : new ZstdWriter(bytes.IsNull ? null : (byte[]?)bytes);
            this.state = new State(held, writer, Stopwatch.GetTimestamp());
        }
        catch (Exception) when (this.state is not null)
        {
            // A dictionary confirmed once stays usable: the library never deletes one. Try again next interval.
            this.state = this.state with { LoadedAt = Stopwatch.GetTimestamp() };
        }
    }

    private sealed record State(string? Id, ZstdWriter Writer, long LoadedAt);
}

/// <summary>The reader's side: dictionaries by id, fetched once, and expansion of fetched entries.</summary>
internal static class EntryExpander
{
    private static readonly ConditionalWeakTable<IConnectionMultiplexer, ConcurrentDictionary<(string, uint), ZstdReader>> Known = new();

    internal static bool NeedsExpansion(StreamEntry[] entries, int count)
    {
        for (var i = 0; i < count; i++)
        {
            var values = entries[i].Values;
            for (var f = 0; values is not null && f < values.Length; f++)
            {
                if (values[f].Name == EntryCodec.CompressionField)
                {
                    return true;
                }
            }
        }

        return false;
    }

    /// <summary>
    /// Replaces every compressed entry in <paramref name="entries"/> with its plain form, so nothing past the
    /// read sees <c>z</c>. Safe to call again after a failure.
    /// </summary>
    /// <exception cref="StreamTransportException">An unknown <c>z</c>, a bad frame or a missing dictionary.</exception>
    internal static async ValueTask ExpandAsync(IDatabase db, string topic, StreamEntry[] entries, int count)
    {
        for (var i = 0; i < count; i++)
        {
            var entry = entries[i];
            var values = entry.Values;
            var z = -1;
            var b = -1;
            for (var f = 0; values is not null && f < values.Length; f++)
            {
                if (values[f].Name == EntryCodec.CompressionField)
                {
                    z = f;
                }
                else if (values[f].Name == EntryCodec.BodyField)
                {
                    b = f;
                }
            }

            if (z < 0)
            {
                continue;
            }

            if (values![z].Value != BodyCompression.Zstd || b < 0)
            {
                throw new StreamTransportException(
                    $"Entry {entry.Id} is compressed with '{values[z].Value}', which this build does not understand; upgrade the service.");
            }

            ReadOnlyMemory<byte> frame = values[b].Value;
            var id = BodyCompression.FrameDictionaryId(frame.Span);
            var reader = id == 0 ? null : await ReaderAsync(db, StreamKeys.Dictionaries(topic), id).ConfigureAwait(false);
            var body = BodyCompression.Decompress(frame.Span, reader);

            var plain = new NameValueEntry[values.Length - 1];
            var at = 0;
            for (var f = 0; f < values.Length; f++)
            {
                if (f != z)
                {
                    plain[at++] = f == b ? new NameValueEntry(EntryCodec.BodyField, body) : values[f];
                }
            }

            entries[i] = new StreamEntry(entry.Id, plain);
        }
    }

    /// <summary>The dictionary <paramref name="id"/> of the hash <paramref name="key"/>, fetched once per connection.</summary>
    internal static async ValueTask<ZstdReader> ReaderAsync(IDatabase db, RedisKey key, uint id)
    {
        var cache = Known.GetOrCreateValue(db.Multiplexer);
        if (cache.TryGetValue(((string)key!, id), out var known))
        {
            return known;
        }

        var bytes = await db.HashGetAsync(key, id).ConfigureAwait(false);
        if (bytes.IsNull)
        {
            throw new StreamTransportException(
                $"Compression dictionary {id} is not in '{key}'. What was compressed with it cannot be read until it is restored.");
        }

        return cache.GetOrAdd(((string)key!, id), new ZstdReader((byte[])bytes!));
    }
}
