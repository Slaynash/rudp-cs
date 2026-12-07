namespace rudpLib.rudp;

public struct Packet
{
    private byte[] rawPayload;
    private int headerDataSize = -1;

    internal readonly byte[] Raw => rawPayload;
    public readonly byte Id => rawPayload[0];
    public ref byte LayerFlags => ref rawPayload[1];
    public readonly Span<byte> HeaderData => rawPayload.AsSpan(2, headerDataSize);
    public readonly ReadOnlySpan<byte> Payload => rawPayload.AsSpan(2 + headerDataSize);

    internal int HeaderWritePointer { get; set; }

    internal Packet(byte[] data, int headerDataSize)
    {
        rawPayload = data;
        this.headerDataSize = headerDataSize;
        HeaderWritePointer = headerDataSize;
    }

    internal Packet(byte[] data, RUDPClient client)
    {
        rawPayload = data;
        this.headerDataSize = client.GetHeaderDataSize(this);
        HeaderWritePointer = headerDataSize;
    }

    public void SetPayload(ReadOnlySpan<byte> payload)
    {
        if (payload.Length + headerDataSize + 2 > rawPayload.Length)
            rawPayload = new byte[payload.Length + headerDataSize + 2];

        payload.CopyTo(rawPayload.AsSpan(2 + headerDataSize));
    }
}
