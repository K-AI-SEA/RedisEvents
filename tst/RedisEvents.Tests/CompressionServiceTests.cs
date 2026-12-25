using System.Text;

using FluentAssertions;

using Microsoft.Extensions.Logging.Abstractions;

using RedisEvents.Admin;
using RedisEvents.Config;
using RedisEvents.Consumer;
using RedisEvents.Errors;
using RedisEvents.Extensions;
using RedisEvents.Producer;
using RedisEvents.Wire;

using StackExchange.Redis;

namespace RedisEvents.Tests;

/// <summary>zstd body compression against a real Redis (<c>WIRE.md</c> section 14).</summary>
[Collection(RedisStreamsCollection.Name)]
[Trait("TestType", "ServiceTest")]
public sealed class CompressionServiceTests(RedisStreamsFixture fixture)
{
    private static readonly TopicOptions Zstd = new() { Partitions = 1, Trim = TrimMode.None, Compression = Compression.Zstd };

    private static byte[] Json(int i)
    {
        var h = unchecked((uint)i * 2_654_435_761u);
        return Encoding.UTF8.GetBytes(
            $$"""{"eventId":"evt-{{h}}","marketId":"mkt-{{h % 977}}","selectionName":"Runner number {{h % 24}}","price":{{h % 40}}.{{h % 100}},"status":"open","updatedUtc":"2026-03-04T10:{{h % 60:00}}:{{h % 59:00}}Z","source":"exchange-feed"}""");
    }

    private async Task<StreamEntry[]> EntriesAsync(string topic)
        => await fixture.Db.StreamRangeAsync(StreamKeys.Stream(topic, 0));

    [Fact]
    [Trait("TestType", "ServiceTest")]
    public async Task Publisher_and_outbox_compress_the_topic_but_never_the_state()
    {
        var topic = fixture.NewTopic();
        var publisher = new StreamPublisher(fixture.Db, topic, Zstd);
        await publisher.PublishAsync("k", Json(1), "t");
        await publisher.PublishBatchAsync("k", new ReadOnlyMemory<byte>[] { Json(2), "{}"u8.ToArray() }, "t");
        var store = new StreamStore(fixture.Db, topic, Zstd);
        await store.AppendAndPublishAsync("a", expectedLength: 0, "k", [new StateEvent(Json(3), "t")]);

        var entries = await this.EntriesAsync(topic);
        entries.Select(e => !e["z"].IsNull).Should().Equal(true, true, false, true);
        var state = await fixture.Db.StreamRangeAsync(Outbox.StateKey(topic, "a"));
        state.Should().OnlyContain(e => e["z"].IsNull);
        ((string?)await fixture.Db.HashGetAsync(StreamKeys.TopicMeta(topic), "v")).Should().Be("2");

        await EntryExpander.ExpandAsync(fixture.Db, topic, entries, entries.Length);
        entries.Select(e => (byte[])e["b"]!).Should().BeEquivalentTo(
            new[] { Json(1), Json(2), "{}"u8.ToArray(), Json(3) }, o => o.WithStrictOrdering());
    }

    [Fact]
    [Trait("TestType", "ServiceTest")]
    public async Task A_trained_dictionary_is_used_and_resolved_by_readers()
    {
        var topic = fixture.NewTopic();
        var seed = new StreamPublisher(fixture.Db, topic, Zstd);
        await seed.PublishBatchAsync("k", Enumerable.Range(0, 2000).Select(i => (ReadOnlyMemory<byte>)Json(i)).ToArray(), "t");

        var training = new DictionaryTrainingOptions { MaxSize = 8 * 1024 };
        var report = await StreamAdmin.TrainDictionaryAsync(fixture.Db.Multiplexer, topic, Zstd, training);
        report.Installed.Should().BeTrue(report.ToString());
        report.Ratio.Should().BeLessThan(report.CurrentRatio);

        // The compressor is shared per topic and already loaded, so read the dictionary key the way a new process would.
        var writer = new ZstdWriter((byte[]?)await fixture.Db.HashGetAsync(StreamKeys.Dictionaries(topic), report.DictionaryId));
        var body = Json(5000);
        await fixture.Db.StreamAddAsync(StreamKeys.Stream(topic, 0), EntryCodec.Encode(writer.Compress(body), "t", "k", compressed: true));

        var entries = await this.EntriesAsync(topic);
        BodyCompression.FrameDictionaryId((byte[])entries[^1]["b"]!).Should().Be(report.DictionaryId);
        await EntryExpander.ExpandAsync(fixture.Db, topic, entries, entries.Length);
        ((byte[])entries[^1]["b"]!).Should().Equal(body);
    }

    [Fact]
    [Trait("TestType", "ServiceTest")]
    public async Task A_missing_dictionary_is_refused()
    {
        var topic = fixture.NewTopic();
        using var doc = System.Text.Json.JsonDocument.Parse(await File.ReadAllTextAsync(VectorPath()));
        var frame = doc.RootElement.GetProperty("cases")[1].GetProperty("frame_b64").GetBytesFromBase64();
        var entries = new[] { new StreamEntry("1-0", EntryCodec.Encode(frame, "t", "k", compressed: true)) };

        var act = async () => await EntryExpander.ExpandAsync(fixture.Db, topic, entries, 1);

        await act.Should().ThrowAsync<StreamTransportException>().WithMessage("*dictionary*");
    }

    [Fact]
    [Trait("TestType", "ServiceTest")]
    public async Task A_consumer_receives_the_published_bytes()
    {
        var topic = fixture.NewTopic();
        var publisher = new StreamPublisher(fixture.Db, topic, Zstd);
        await publisher.PublishBatchAsync("k", Enumerable.Range(0, 500).Select(i => (ReadOnlyMemory<byte>)Json(i)).ToArray(), "t");

        var root = new StreamOptions { ConnectionString = fixture.ConnectionString, Topics = { [topic] = new TopicOptions { Partitions = 1, Trim = TrimMode.None } } };
        await using var connection = new StreamsConnectionProvider(root, services: null, logger: null);
        var received = new System.Collections.Concurrent.ConcurrentQueue<byte[]>();
        var consumer = new ConsumerOptions { Topic = topic, BatchSize = 100, BlockMs = 250, StartFrom = StartFrom.Beginning };
        var host = new StreamConsumerHost(
            root,
            consumer,
            fixture.NewConsumer(),
            (batch, _) =>
            {
                foreach (var message in batch.Span)
                {
                    received.Enqueue(message.Body.ToArray());
                }

                return ValueTask.CompletedTask;
            },
            connection,
            NullLogger.Instance);

        try
        {
            await host.StartAsync(CancellationToken.None);
            await RedisStreamsFixture.WaitUntilAsync(() => received.Count >= 500, TimeSpan.FromSeconds(60), "all compressed entries");
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }

        received.Should().BeEquivalentTo(Enumerable.Range(0, 500).Select(Json), o => o.WithStrictOrdering());
    }

    private static string VectorPath()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "RedisEvents.slnx")))
        {
            dir = dir.Parent;
        }

        return Path.Combine(dir!.FullName, "tst", "vectors", "zstd.json");
    }
}
