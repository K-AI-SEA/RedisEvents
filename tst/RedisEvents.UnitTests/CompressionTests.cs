using System.Text;
using System.Text.Json;
using FluentAssertions;
using RedisEvents.Errors;
using RedisEvents.Wire;
using StackExchange.Redis;

namespace RedisEvents.UnitTests;

public sealed class CompressionTests
{
    /// <summary>The frames in <c>vectors/zstd.json</c> were written by the Rust port.</summary>
    [Fact]
    [Trait("TestType", "UnitTest")]
    public void Zstd_vectors_expand_to_their_bodies()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(GoldenVectorFiles.VectorsDirectory, "zstd.json")));
        var root = doc.RootElement;
        var bytes = root.GetProperty("dictionary_b64").GetBytesFromBase64();
        var dictionaryId = root.GetProperty("dictionaryId").GetUInt32();
        BodyCompression.DictionaryId(bytes).Should().Be(dictionaryId);
        var dictionary = new ZstdReader(bytes);

        foreach (var vector in root.GetProperty("cases").EnumerateArray())
        {
            var frame = vector.GetProperty("frame_b64").GetBytesFromBase64();
            var id = BodyCompression.FrameDictionaryId(frame);
            id.Should().Be(vector.GetProperty("dictionaryId").GetUInt32());
            BodyCompression.Decompress(frame, id == 0 ? null : dictionary)
                .Should().Equal(vector.GetProperty("body_b64").GetBytesFromBase64());
        }

        foreach (var refused in root.GetProperty("refused_b64").EnumerateArray())
        {
            var act = () => BodyCompression.Decompress(refused.GetBytesFromBase64(), null);
            act.Should().Throw<StreamTransportException>();
        }
    }

    [Fact]
    [Trait("TestType", "UnitTest")]
    public void A_compressed_entry_decodes_to_the_published_bytes()
    {
        var body = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("the same words again ", 20)));
        var frame = new ZstdWriter(null).Compress(body)!;
        var entry = EntryCodec.Encode(frame, "T", "k", compressed: true);

        entry[^1].Should().Be(new NameValueEntry("z", "zstd"));
        EntryCodec.Decode(StreamId.Min, entry, 0).Body.ToArray().Should().Equal(body);
    }

    [Fact]
    [Trait("TestType", "UnitTest")]
    public void Small_and_incompressible_bodies_stay_plain()
    {
        var writer = new ZstdWriter(null);
        writer.Compress(new byte[BodyCompression.MinBodyBytes - 1]).Should().BeNull();
        var noise = new byte[200];
        new Random(1).NextBytes(noise);
        writer.Compress(noise).Should().BeNull();
    }

    [Fact]
    [Trait("TestType", "UnitTest")]
    public void An_unknown_compression_is_refused_not_passed_through()
    {
        var entry = EntryCodec.Encode("x"u8.ToArray(), "T").Append(new NameValueEntry("z", "brotli")).ToArray();

        var act = () => EntryCodec.Decode(StreamId.Min, entry, 0);

        act.Should().Throw<StreamTransportException>().WithMessage("*brotli*");
    }
}
