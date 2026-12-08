namespace rudpLib.rudp;

public struct Packet : IDisposable
{
    private byte[] data;
    private int allocatedLayerHeaderSize;
    private int originalLayerHeaderPointer;
    internal int LayerHeaderPointer { get; private set; }
    internal int UsedPayload { get; private set;}
    internal readonly int UsedLayerHeaderSize => Math.Abs(originalLayerHeaderPointer - LayerHeaderPointer);
    private RUDPClient Client { get; init; }
    private bool isOutgoing;
    private bool hasRentedBuffer;
    private Action<byte[], bool>? onDispose;

    internal readonly byte[] Raw => data;
    public readonly byte Id => data[0];
    public readonly ref byte LayerFlags => ref data[1];
    public readonly Span<byte> HeaderRaw => data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE, allocatedLayerHeaderSize);
    public readonly ReadOnlySpan<byte> Payload => data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + allocatedLayerHeaderSize, UsedPayload);

    public static Packet AllocateOutgoing(RUDPClient client)
    {
        int headerSize = client.MaxHeaderSize + RUDPConstants.ROOT_HEADER_SIZE;
        return new Packet
        {
            isOutgoing = true,
            data = client.RentPacketBuffer(),
            allocatedLayerHeaderSize = headerSize,
            LayerHeaderPointer = headerSize,
            originalLayerHeaderPointer = headerSize,
            Client = client,
            hasRentedBuffer = true,
            UsedPayload = 0,
        };
    }

    public static Packet AllocateOutgoing(ReliableProtocolLayerBase layer, byte[]? buffer = null, int headerSize = -1)
    {
        RUDPClient client = layer.Client;
        if (headerSize == -1)
            headerSize = client.MaxHeaderSize;
        headerSize += RUDPConstants.ROOT_HEADER_SIZE;
        return new Packet
        {
            isOutgoing = true,
            data = buffer ?? client.RentPacketBuffer(),
            allocatedLayerHeaderSize = headerSize,
            LayerHeaderPointer = headerSize,
            originalLayerHeaderPointer = headerSize,
            Client = client,
            hasRentedBuffer = buffer == null,
            LayerFlags = (byte)(1 << layer.depth),
            UsedPayload = 0
        };
    }

    public static Packet AllocateIncoming(RUDPClient client, byte[] data)
    {
        int headerSize = client.GetHeaderDataSize(data);
        return new Packet
        {
            isOutgoing = false,
            data = data,
            allocatedLayerHeaderSize = headerSize,
            LayerHeaderPointer = 0,
            originalLayerHeaderPointer = 0,
            Client = client,
            hasRentedBuffer = false,
            UsedPayload = data.Length - headerSize - RUDPConstants.ROOT_HEADER_SIZE
        };
    }

    public readonly Span<byte> PeekReadHeader(int size)
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read header from an outgoing packet.");
        if (LayerHeaderPointer + size > allocatedLayerHeaderSize)
            throw new InvalidOperationException("Layer header pointer exceeds allocated layer header size.");
        return data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + LayerHeaderPointer, size);
    }

    public readonly Span<byte> PeekWriteHeader(int size)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write header to an incoming packet.");
        if (LayerHeaderPointer - size < 0)
            throw new InvalidOperationException("Layer header pointer cannot move before the start of the allocated layer header.");
        return data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + LayerHeaderPointer - size, size);
    }

    public Span<byte> PullReadHeader(int size)
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read header from an outgoing packet.");
        if (LayerHeaderPointer + size > allocatedLayerHeaderSize)
            throw new InvalidOperationException("Layer header pointer exceeds allocated layer header size.");
        Span<byte> span = data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + LayerHeaderPointer, size);
        LayerHeaderPointer += size;
        return span;
    }

    public Span<byte> PullWriteHeader(int size)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write header to an incoming packet.");  
        if (LayerHeaderPointer - size < 0)
            throw new InvalidOperationException("Layer header pointer cannot move before the start of the allocated layer header.");
        Span<byte> span = data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + LayerHeaderPointer - size, size);
        LayerHeaderPointer -= size;
        return span;
    }

    public void ResetWritePointer()
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot reset write pointer on an incoming packet.");
        LayerHeaderPointer = originalLayerHeaderPointer;
    }

    public void SetPayload(ReadOnlySpan<byte> payload)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot set payload on an incoming packet.");
        
        if (payload.Length + allocatedLayerHeaderSize + RUDPConstants.ROOT_HEADER_SIZE > data.Length)
            throw new InvalidOperationException("Payload is too large.");

        payload.CopyTo(data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + allocatedLayerHeaderSize));
    }

    public void Dispose()
    {
        if (hasRentedBuffer && data != null)
        {
            if (onDispose != null)
                onDispose(data, false);
            else
                Client.ReturnPacketBuffer(data);
            data = null!;
        }
    }

    public readonly void Send()
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot send an incoming packet.");
        Client.DispatchOutgoingPacket(this, null);
    }

    public readonly Packet Clone(byte[] targetBuffer, Action<byte[], bool>? onDispose)
    {
        Packet packet = this;
        packet.data.AsSpan().CopyTo(targetBuffer);
        packet.data = targetBuffer;
        packet.onDispose = onDispose;
        packet.hasRentedBuffer = onDispose != null;
        return packet;
    }
}
