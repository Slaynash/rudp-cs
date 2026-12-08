namespace rudpLib.rudp;

public struct Packet
{
    private byte[] rawPayload;
    private int headerDataSize = -1;

    internal readonly byte[] Raw => rawPayload;
    public readonly byte Id => rawPayload[0];
    public ref byte LayerFlags => ref rawPayload[1];
    public readonly Span<byte> HeaderData => rawPayload.AsSpan(RUDPConstants.ROOT_HEADER_SIZE, headerDataSize);
    public readonly ReadOnlySpan<byte> Payload => rawPayload.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + headerDataSize);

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
        if (payload.Length + headerDataSize + RUDPConstants.ROOT_HEADER_SIZE > rawPayload.Length)
            rawPayload = new byte[payload.Length + headerDataSize + RUDPConstants.ROOT_HEADER_SIZE];

        payload.CopyTo(rawPayload.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + headerDataSize));
    }
}
