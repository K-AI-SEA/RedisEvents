using RedisEvents.Config;
using RedisEvents.Errors;
using RedisEvents.Wire;
using StackExchange.Redis;
using ZstdSharp.Unsafe;

namespace RedisEvents.Values;

/// <summary>
/// zstd compression of ordinary Redis values: strings and hash field values (<c>WIRE.md</c> section 15).
/// </summary>
/// <remarks>
/// A stored value is one zstd frame or the caller's own bytes, told apart by the zstd magic, so
/// <b>every write to a compressed key family must go through <see cref="EncodeAsync"/></b>. The caller
/// keeps its own Redis commands and passes only value bytes through the codec.
/// </remarks>
public sealed class ValueCodec
{
    /// <summary>Values shorter than this are stored as they are.</summary>
    public const int MinValueBytes = 64;

    private static ReadOnlySpan<byte> Magic => [0x28, 0xB5, 0x2F, 0xFD];

    private static readonly ZstdWriter NoDictionary = new(null);

    private readonly Compression compression;
    private readonly IConnectionMultiplexer? redis;
    private readonly RedisKey dictionariesKey;

    /// <summary>A codec for one key family.</summary>
    /// <param name="redis">The connection to the store that holds the values.</param>
    /// <param name="name">Names the dictionaries; starts with the environment that owns the values, as a topic does.</param>
    /// <param name="compression">What <see cref="EncodeAsync"/> does. It never changes what <see cref="DecodeAsync"/> accepts.</param>
    public ValueCodec(IConnectionMultiplexer redis, string name, Compression compression)
    {
        ArgumentNullException.ThrowIfNull(redis);
        ArgumentException.ThrowIfNullOrEmpty(name);
        this.redis = redis;
        this.compression = compression;
        this.dictionariesKey = StreamKeys.ValueDictionaries(name);
    }

    private ValueCodec(Compression compression) => this.compression = compression;

    /// <summary>A codec with no connection, for in-memory fakes: no dictionary, and a frame naming one is refused.</summary>
    public static ValueCodec Offline(Compression compression) => new(compression);

    /// <summary>
    /// The bytes to store for <paramref name="value"/>: a frame when that is smaller, otherwise the value
    /// itself. A value that starts with the zstd magic is always framed, under either setting, so that
    /// <see cref="DecodeAsync"/> can never mistake it for a frame.
    /// </summary>
    /// <exception cref="ArgumentException">A value that starts with the magic is over the size limit.</exception>
    public async ValueTask<ReadOnlyMemory<byte>> EncodeAsync(ReadOnlyMemory<byte> value)
    {
        var mustFrame = StartsWithMagic(value.Span);
        if (mustFrame && value.Length > BodyCompression.MaxBodyBytes)
        {
            throw new ArgumentException(
                $"A value over {BodyCompression.MaxBodyBytes} bytes cannot start with the zstd magic.", nameof(value));
        }

        var worthTrying = this.compression == Compression.Zstd
            && value.Length is >= MinValueBytes and <= BodyCompression.MaxBodyBytes;
        if (!mustFrame && !worthTrying)
        {
            return value;
        }

        var writer = NoDictionary;
        // With compression off a frame is only an escape, and takes no dictionary.
        if (this.redis is not null && this.compression == Compression.Zstd)
        {
            var compressor = TopicCompressor.ForValues(this.redis, this.dictionariesKey);
            await compressor.LoadAsync().ConfigureAwait(false);
            writer = compressor.Current;
        }

        var frame = writer.Frame(value.Span);
        return mustFrame || frame.Length < value.Length ? frame : value;
    }

    /// <summary>
    /// The value that was given to <see cref="EncodeAsync"/>. Bytes that do not start with the zstd magic
    /// are returned as they are.
    /// </summary>
    /// <remarks>An error means the value is there but cannot be read: never treat it as a missing key.</remarks>
    /// <exception cref="StreamTransportException">
    /// The frame is truncated, corrupt, too large or followed by other bytes, or names a dictionary that is not there.
    /// </exception>
    public async ValueTask<ReadOnlyMemory<byte>> DecodeAsync(ReadOnlyMemory<byte> stored)
    {
        if (!StartsWithMagic(stored.Span))
        {
            return stored;
        }

        if (!IsExactlyOneFrame(stored.Span))
        {
            throw new StreamTransportException("zstd: the value is not exactly one frame.");
        }

        var id = BodyCompression.FrameDictionaryId(stored.Span);
        ZstdReader? dictionary = null;
        if (id != 0)
        {
            if (this.redis is null)
            {
                throw new StreamTransportException(
                    $"zstd: the value needs dictionary {id} and this codec has no connection.");
            }

            dictionary = await EntryExpander.ReaderAsync(this.redis.GetDatabase(), this.dictionariesKey, id)
                .ConfigureAwait(false);
        }

        return BodyCompression.Decompress(stored.Span, dictionary);
    }

    private static bool StartsWithMagic(ReadOnlySpan<byte> value) => value.StartsWith(Magic);

    private static unsafe bool IsExactlyOneFrame(ReadOnlySpan<byte> stored)
    {
        fixed (byte* bytes = stored)
        {
            // An error code is close to nuint.MaxValue, so it never equals the length.
            return Methods.ZSTD_findFrameCompressedSize(bytes, (nuint)stored.Length) == (nuint)stored.Length;
        }
    }
}
