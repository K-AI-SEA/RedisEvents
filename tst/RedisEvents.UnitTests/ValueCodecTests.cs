using System.Text;
using System.Text.Json;
using FluentAssertions;
using RedisEvents.Config;
using RedisEvents.Errors;
using RedisEvents.Values;

namespace RedisEvents.UnitTests;

public sealed class ValueCodecTests
{
    private static readonly byte[] Magic = [0x28, 0xB5, 0x2F, 0xFD];
    private static readonly byte[] Long = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("the same words again ", 20)));

    /// <summary>The cases in <c>vectors/values.json</c> that need no dictionary hash; the rest run against Redis.</summary>
    [Fact]
    [Trait("TestType", "UnitTest")]
    public async Task Value_vectors_without_a_dictionary_read_or_are_refused()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(GoldenVectorFiles.VectorsDirectory, "values.json")));
        var codec = ValueCodec.Offline(Compression.None);

        foreach (var vector in doc.RootElement.GetProperty("cases").EnumerateArray())
        {
            var stored = vector.GetProperty("stored_b64").GetBytesFromBase64();
            var read = async () => (await codec.DecodeAsync(stored)).ToArray();
            if (vector.GetProperty("dictionaryId").GetUInt32() == 0)
            {
                (await read()).Should().Equal(vector.GetProperty("value_b64").GetBytesFromBase64());
            }
            else
            {
                await read.Should().ThrowAsync<StreamTransportException>();
            }
        }

        foreach (var vector in doc.RootElement.GetProperty("refused").EnumerateArray())
        {
            var act = async () => await codec.DecodeAsync(vector.GetProperty("stored_b64").GetBytesFromBase64());
            await act.Should().ThrowAsync<StreamTransportException>();
        }
    }

    [Fact]
    [Trait("TestType", "UnitTest")]
    public async Task Values_that_gain_nothing_are_stored_as_given()
    {
        var on = ValueCodec.Offline(Compression.Zstd);
        var shortValue = new byte[ValueCodec.MinValueBytes - 1];
        var noise = new byte[200];
        new Random(1).NextBytes(noise);

        (await on.EncodeAsync(shortValue)).ToArray().Should().Equal(shortValue);
        (await on.EncodeAsync(noise)).ToArray().Should().Equal(noise);
        (await on.EncodeAsync(new byte[ValueCodec.MinValueBytes])).Length.Should().BeLessThan(ValueCodec.MinValueBytes);
        (await ValueCodec.Offline(Compression.None).EncodeAsync(Long)).ToArray().Should().Equal(Long);
    }

    [Theory]
    [InlineData(Compression.None)]
    [InlineData(Compression.Zstd)]
    [Trait("TestType", "UnitTest")]
    public async Task A_value_starting_with_the_magic_is_always_framed(Compression compression)
    {
        var codec = ValueCodec.Offline(compression);
        byte[] value = [.. Magic, .. "short"u8];

        var stored = await codec.EncodeAsync(value);

        stored.Length.Should().BeGreaterThan(value.Length);
        (await codec.DecodeAsync(stored)).ToArray().Should().Equal(value);
    }

    [Fact]
    [Trait("TestType", "UnitTest")]
    public async Task A_frame_followed_by_other_bytes_is_refused()
    {
        var codec = ValueCodec.Offline(Compression.Zstd);
        var stored = (await codec.EncodeAsync(Long)).ToArray();

        foreach (byte[] bad in new byte[][] { [.. stored, .. stored], [.. stored, (byte)'x'] })
        {
            var act = async () => await codec.DecodeAsync(bad);
            await act.Should().ThrowAsync<StreamTransportException>();
        }
    }
}
