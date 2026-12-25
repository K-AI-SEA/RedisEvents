using RedisEvents.Config;
using RedisEvents.Errors;
using RedisEvents.Wire;
using StackExchange.Redis;
using ZstdSharp;

namespace RedisEvents.Admin;

/// <summary>How to train a compression dictionary.</summary>
public sealed record DictionaryTrainingOptions
{
    /// <summary>The newest entries to sample, across all partitions.</summary>
    public int Samples { get; init; } = 10_000;

    /// <summary>The largest dictionary, in bytes.</summary>
    public int MaxSize { get; init; } = 64 * 1024;
}

/// <summary>What a training run found. Ratios are written size over plain size on bodies not trained on.</summary>
/// <param name="DictionaryId">The trained dictionary's id.</param>
/// <param name="Samples">Bodies sampled, half for training and half for measuring.</param>
/// <param name="Ratio">The trained dictionary's ratio.</param>
/// <param name="CurrentRatio">The ratio of what writers use now: the current dictionary, or zstd alone.</param>
/// <param name="Installed">Whether the new dictionary was made current. It is not when it is no better.</param>
public sealed record DictionaryTrainingReport(uint DictionaryId, int Samples, double Ratio, double CurrentRatio, bool Installed);

public static partial class StreamAdmin
{
    /// <summary>Fewer sampled bodies than this cannot train a useful dictionary.</summary>
    private const int MinTrainingSamples = 100;

    /// <summary>
    /// Trains a dictionary from the newest entries of <paramref name="topic"/> and makes it current if it beats
    /// what writers use now. Run by a person: nothing retrains on its own. Writers pick it up within a minute, and
    /// old dictionaries stay.
    /// </summary>
    /// <param name="redis">The shared multiplexer of the topic's server.</param>
    /// <param name="topic">The topic.</param>
    /// <param name="options">The topic's options, for its partitions.</param>
    /// <param name="training">Sample count and dictionary size.</param>
    /// <param name="ct">Cancels between round trips.</param>
    /// <exception cref="ArgumentException">Too few bodies long enough to be compressed.</exception>
    /// <exception cref="StreamTransportException">Training failed, or the id is taken by different bytes.</exception>
    public static async Task<DictionaryTrainingReport> TrainDictionaryAsync(
        IConnectionMultiplexer redis,
        string topic,
        TopicOptions options,
        DictionaryTrainingOptions? training = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(redis);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.Partitions, 1);
        training ??= new DictionaryTrainingOptions();

        var db = redis.GetDatabase();
        var bodies = await SampleBodiesAsync(db, topic, options, training.Samples, ct).ConfigureAwait(false);
        if (bodies.Count < MinTrainingSamples)
        {
            throw new ArgumentException(
                $"Topic '{topic}' gave {bodies.Count} bodies of at least {BodyCompression.MinBodyBytes} bytes; training needs {MinTrainingSamples}.",
                nameof(topic));
        }

        var dictionary = DictBuilder.TrainFromBuffer(bodies.Where((_, i) => i % 2 == 0), training.MaxSize);
        var id = BodyCompression.DictionaryId(dictionary);
        if (id == 0)
        {
            throw new StreamTransportException("zstd: could not train a dictionary from the sampled bodies.");
        }

        var key = StreamKeys.Dictionaries(topic);
        var current = await db.HashGetAsync(key, BodyCompression.CurrentField).ConfigureAwait(false);
        var inUse = current.IsNull ? RedisValue.Null : await db.HashGetAsync(key, current).ConfigureAwait(false);

        var heldOut = bodies.Where((_, i) => i % 2 == 1).ToList();
        var ratio = Ratio(new ZstdWriter(dictionary), heldOut);
        var currentRatio = Ratio(new ZstdWriter(inUse.IsNull ? null : (byte[]?)inUse), heldOut);
        var installed = ratio < currentRatio;
        if (installed)
        {
            ct.ThrowIfCancellationRequested();
            await db.HashSetAsync(key, id, dictionary, When.NotExists).ConfigureAwait(false);
            var stored = (byte[]?)await db.HashGetAsync(key, id).ConfigureAwait(false);
            if (stored is null || !stored.AsSpan().SequenceEqual(dictionary))
            {
                throw new StreamTransportException(
                    $"'{key}' already holds a different dictionary under id {id}; nothing was changed. Sample again later.");
            }

            await db.HashSetAsync(key, BodyCompression.CurrentField, id).ConfigureAwait(false);
        }

        return new DictionaryTrainingReport(id, bodies.Count, ratio, currentRatio, installed);
    }

    /// <summary>The newest plain bodies of every partition that are long enough to be compressed.</summary>
    private static async Task<List<byte[]>> SampleBodiesAsync(
        IDatabase db, string topic, TopicOptions options, int samples, CancellationToken ct)
    {
        var perPartition = (samples + options.Partitions - 1) / options.Partitions;
        var bodies = new List<byte[]>();
        for (var partition = 0; partition < options.Partitions; partition++)
        {
            ct.ThrowIfCancellationRequested();
            var entries = await db.StreamRangeAsync(
                    StreamKeys.Stream(topic, partition, options.CoLocatePartitions),
                    count: perPartition,
                    messageOrder: Order.Descending)
                .ConfigureAwait(false);
            await EntryExpander.ExpandAsync(db, topic, entries, entries.Length).ConfigureAwait(false);
            foreach (var entry in entries)
            {
                var body = EntryCodec.Decode(entry, partition).Body;
                if (body.Length >= BodyCompression.MinBodyBytes)
                {
                    bodies.Add(body.ToArray());
                }
            }
        }

        return bodies;
    }

    private static double Ratio(ZstdWriter writer, List<byte[]> bodies)
    {
        long plain = 0;
        long written = 0;
        foreach (var body in bodies)
        {
            plain += body.Length;
            written += writer.Compress(body)?.Length ?? body.Length;
        }

        return (double)written / Math.Max(plain, 1);
    }
}
