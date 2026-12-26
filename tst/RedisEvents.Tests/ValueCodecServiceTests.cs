using System.Text;
using System.Text.Json;

using FluentAssertions;

using RedisEvents.Admin;
using RedisEvents.Config;
using RedisEvents.Errors;
using RedisEvents.Producer;
using RedisEvents.Values;
using RedisEvents.Wire;

using StackExchange.Redis;

namespace RedisEvents.Tests;

/// <summary>Value compression dictionaries against a real Redis (<c>WIRE.md</c> section 15).</summary>
[Collection(RedisStreamsCollection.Name)]
[Trait("TestType", "ServiceTest")]
public sealed class ValueCodecServiceTests(RedisStreamsFixture fixture)
{
    private static byte[] Json(int i)
    {
        var h = unchecked((uint)i * 2_654_435_761u);
        return Encoding.UTF8.GetBytes(
            $$"""{"eventId":"evt-{{h}}","marketId":"mkt-{{h % 977}}","selectionName":"Runner number {{h % 24}}","price":{{h % 40}}.{{h % 100}},"status":"open","source":"exchange-feed"}""");
    }

    private static string VectorsFile()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "RedisEvents.slnx")))
        {
            dir = dir.Parent;
        }

        return Path.Combine(dir!.FullName, "tst", "vectors", "values.json");
    }

    /// <summary>Trains a stream dictionary and installs a copy of it as the value dictionary of <paramref name="name"/>.</summary>
    private async Task<uint> InstallAsync(string name, int seed)
    {
        var topic = fixture.NewTopic();
        var options = new TopicOptions { Partitions = 1, Trim = TrimMode.None };
        var publisher = new StreamPublisher(fixture.Db, topic, options);
        for (var i = seed; i < seed + 600; i++)
        {
            await publisher.PublishAsync("k", Json(i), "t");
        }

        var report = await StreamAdmin.TrainDictionaryAsync(
            fixture.Db.Multiplexer, topic, options, new DictionaryTrainingOptions { MaxSize = 4096 });
        var bytes = await fixture.Db.HashGetAsync(StreamKeys.Dictionaries(topic), report.DictionaryId);
        var key = StreamKeys.ValueDictionaries(name);
        await fixture.Db.HashSetAsync(key, report.DictionaryId, bytes);
        await fixture.Db.HashSetAsync(key, BodyCompression.CurrentField, report.DictionaryId);
        return report.DictionaryId;
    }

    [Fact]
    [Trait("TestType", "ServiceTest")]
    public async Task The_current_dictionary_is_used_and_no_topic_version_is_written()
    {
        var name = fixture.NewTopic();
        var id = await this.InstallAsync(name, 0);
        var codec = new ValueCodec(fixture.Db.Multiplexer, name, Compression.Zstd);

        var stored = await codec.EncodeAsync(Json(99_999));

        BodyCompression.FrameDictionaryId(stored.Span).Should().Be(id);
        var reader = new ValueCodec(fixture.Db.Multiplexer, name, Compression.None);
        (await reader.DecodeAsync(stored)).ToArray().Should().Equal(Json(99_999));
        (await fixture.Db.KeyExistsAsync(StreamKeys.TopicMeta(name))).Should().BeFalse();
    }

    [Fact]
    [Trait("TestType", "ServiceTest")]
    public async Task The_dictionary_vector_reads_and_an_unknown_dictionary_is_an_error()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(VectorsFile()));
        var root = doc.RootElement;
        var name = fixture.NewTopic();
        await fixture.Db.HashSetAsync(
            StreamKeys.ValueDictionaries(name),
            root.GetProperty("dictionaryId").GetUInt32(),
            root.GetProperty("dictionary_b64").GetBytesFromBase64());
        var codec = new ValueCodec(fixture.Db.Multiplexer, name, Compression.None);

        foreach (var vector in root.GetProperty("cases").EnumerateArray())
        {
            (await codec.DecodeAsync(vector.GetProperty("stored_b64").GetBytesFromBase64())).ToArray()
                .Should().Equal(vector.GetProperty("value_b64").GetBytesFromBase64());
        }

        var withDictionary = root.GetProperty("cases")[2].GetProperty("stored_b64").GetBytesFromBase64();
        var elsewhere = new ValueCodec(fixture.Db.Multiplexer, fixture.NewTopic(), Compression.None);
        var act = async () => await elsewhere.DecodeAsync(withDictionary);
        await act.Should().ThrowAsync<StreamTransportException>();
    }

    [Fact]
    [Trait("TestType", "ServiceTest")]
    public async Task A_dictionary_under_the_wrong_field_is_not_written_with()
    {
        var name = fixture.NewTopic();
        var id = await this.InstallAsync(name, 10_000);
        var key = StreamKeys.ValueDictionaries(name);
        await fixture.Db.HashSetAsync(key, 7, await fixture.Db.HashGetAsync(key, id));
        await fixture.Db.HashSetAsync(key, BodyCompression.CurrentField, 7);

        var stored = await new ValueCodec(fixture.Db.Multiplexer, name, Compression.Zstd).EncodeAsync(Json(5));

        BodyCompression.FrameDictionaryId(stored.Span).Should().Be(0u);
    }
}
