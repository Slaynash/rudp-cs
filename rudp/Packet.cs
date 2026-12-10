using System.Buffers.Binary;
using System.Text;
using rudpLib.handlers;

namespace rudpLib.rudp;

public struct Packet : IDisposable
{
    private byte[] data;
    private int allocatedLayerHeaderSize;
    private int originalLayerHeaderPointer;
    internal int receiveUsablePayload;
    internal int LayerHeaderPointer { get; private set; }
    internal int PayloadPointer { get; private set; }
    internal readonly int UsedLayerHeaderSize => Math.Abs(originalLayerHeaderPointer - LayerHeaderPointer);
    public RUDPClient Client { get; init; }
    private bool isOutgoing;
    private bool hasRentedBuffer;
    private Action<byte[], bool>? onDispose;

    internal readonly byte[] Raw => data;
    public readonly byte Id { get => data[0]; init => data[0] = value; }
    public readonly ref byte LayerFlags => ref data[1];
    public readonly Span<byte> HeaderRaw => data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE, allocatedLayerHeaderSize);
    public readonly ReadOnlySpan<byte> Payload => data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + allocatedLayerHeaderSize, isOutgoing ? PayloadPointer : receiveUsablePayload);

    private readonly Span<byte> PayloadRaw => data.AsSpan(RUDPConstants.ROOT_HEADER_SIZE + allocatedLayerHeaderSize);

    public static Packet AllocateOutgoing(byte id, RUDPClient client)
    {
        int headerSize = client.MaxHeaderSize + RUDPConstants.ROOT_HEADER_SIZE;
        return new Packet
        {
            isOutgoing = true,
            Id = id,
            data = client.RentPacketBuffer(),
            allocatedLayerHeaderSize = headerSize,
            LayerHeaderPointer = headerSize,
            originalLayerHeaderPointer = headerSize,
            Client = client,
            hasRentedBuffer = true,
            PayloadPointer = 0,
            receiveUsablePayload = 0
        };
    }
    public static Packet AllocateOutgoing(byte id, PacketHandler client) => AllocateOutgoing(id, client.Client);

    public static Packet AllocateOutgoing(byte id, ReliableProtocolLayerBase layer, byte[]? buffer = null, int headerSize = -1)
    {
        RUDPClient client = layer.Client;
        if (headerSize == -1)
            headerSize = client.MaxHeaderSize;
        headerSize += RUDPConstants.ROOT_HEADER_SIZE;
        return new Packet
        {
            isOutgoing = true,
            Id = id,
            data = buffer ?? client.RentPacketBuffer(),
            allocatedLayerHeaderSize = headerSize,
            LayerHeaderPointer = headerSize,
            originalLayerHeaderPointer = headerSize,
            Client = client,
            hasRentedBuffer = buffer == null,
            LayerFlags = (byte)(1 << layer.depth),
            PayloadPointer = 0,
            receiveUsablePayload = 0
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
            PayloadPointer = 0,
            receiveUsablePayload = data.Length - headerSize - RUDPConstants.ROOT_HEADER_SIZE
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

    public void ResetHeaderWritePointer()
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
        PayloadPointer = payload.Length;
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


    public byte ReadByte()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read byte from an outgoing packet.");
        if (PayloadPointer >= Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        return Payload[PayloadPointer++];
    }

    public bool ReadBoolean()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read bool from an outgoing packet.");
        if (PayloadPointer >= Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        bool value = Payload[PayloadPointer++] != 0;
        return value;
    }

    public ushort ReadUInt16()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read ushort from an outgoing packet.");
        if (PayloadPointer + 2 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        ushort value = BinaryPrimitives.ReadUInt16LittleEndian(Payload.Slice(PayloadPointer, 2));
        PayloadPointer += 2;
        return value;
    }

    public short ReadInt16()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read short from an outgoing packet.");
        if (PayloadPointer + 2 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        short value = BinaryPrimitives.ReadInt16LittleEndian(Payload.Slice(PayloadPointer, 2));
        PayloadPointer += 2;
        return value;
    }

    public char ReadChar()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read char from an outgoing packet.");
        if (PayloadPointer + 2 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        char value = BitConverter.ToChar(Payload.Slice(PayloadPointer, 2));
        PayloadPointer += 2;
        return value;
    }

    public uint ReadUInt32()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read uint from an outgoing packet.");
        if (PayloadPointer + 4 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        uint value = BinaryPrimitives.ReadUInt32LittleEndian(Payload.Slice(PayloadPointer, 4));
        PayloadPointer += 4;
        return value;
    }

    public int ReadInt32()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read int from an outgoing packet.");
        if (PayloadPointer + 4 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        int value = BinaryPrimitives.ReadInt32LittleEndian(Payload.Slice(PayloadPointer, 4));
        PayloadPointer += 4;
        return value;
    }

    public ulong ReadUInt64()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read ulong from an outgoing packet.");
        if (PayloadPointer + 8 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        ulong value = BinaryPrimitives.ReadUInt64LittleEndian(Payload.Slice(PayloadPointer, 8));
        PayloadPointer += 8;
        return value;
    }

    public long ReadInt64()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read long from an outgoing packet.");
        if (PayloadPointer + 8 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        long value = BinaryPrimitives.ReadInt64LittleEndian(Payload.Slice(PayloadPointer, 8));
        PayloadPointer += 8;
        return value;
    }

    public float ReadSingle()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read float from an outgoing packet.");
        if (PayloadPointer + 4 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        float value = BitConverter.ToSingle(Payload.Slice(PayloadPointer, 4));
        PayloadPointer += 4;
        return value;
    }

    public double ReadDouble()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read double from an outgoing packet.");
        if (PayloadPointer + 8 > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        double value = BitConverter.ToDouble(Payload.Slice(PayloadPointer, 8));
        PayloadPointer += 8;
        return value;
    }

    public string ReadString()
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read string from an outgoing packet.");
        uint stringLength = ReadUInt32();
        if (PayloadPointer + stringLength > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        string value = Encoding.UTF8.GetString(Payload.Slice(PayloadPointer, (int)stringLength));
        PayloadPointer += (int)stringLength;
        return value;
    }

    public ReadOnlySpan<byte> ReadBytes(int length)
    {
        if (isOutgoing)
            throw new InvalidOperationException("Cannot read bytes from an outgoing packet.");
        if (PayloadPointer + length > Payload.Length)
            throw new InvalidOperationException("No more bytes to read from payload.");
        ReadOnlySpan<byte> value = Payload.Slice(PayloadPointer, length);
        PayloadPointer += length;
        return value;
    }


    public void WriteByte(byte value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write byte to an incoming packet.");
        if (PayloadPointer + 1 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        PayloadRaw[PayloadPointer] = value;
        PayloadPointer += 1;
    }

    public void WriteBoolean(bool value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write boolean to an incoming packet.");
        if (PayloadPointer + 1 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        PayloadRaw[PayloadPointer] = (byte)(value ? 1 : 0);
        PayloadPointer += 1;
    }

    public void WriteUInt16(ushort value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write ushort to an incoming packet.");
        if (PayloadPointer + 2 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteUInt16LittleEndian(PayloadRaw.Slice(PayloadPointer, 2), value);
        PayloadPointer += 2;
    }

    public void WriteInt16(short value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write short to an incoming packet.");
        if (PayloadPointer + 2 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteInt16LittleEndian(PayloadRaw.Slice(PayloadPointer, 2), value);
        PayloadPointer += 2;
    }

    public void WriteUInt32(uint value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write uint to an incoming packet.");
        if (PayloadPointer + 4 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteUInt32LittleEndian(PayloadRaw.Slice(PayloadPointer, 4), value);
        PayloadPointer += 4;
    }
    
    public void WriteInt32(int value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write int to an incoming packet.");
        if (PayloadPointer + 4 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteInt32LittleEndian(PayloadRaw.Slice(PayloadPointer, 4), value);
        PayloadPointer += 4;
    }

    public void WriteUInt64(ulong value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write ulong to an incoming packet.");
        if (PayloadPointer + 8 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteUInt64LittleEndian(PayloadRaw.Slice(PayloadPointer, 8), value);
        PayloadPointer += 8;
    }
    
    public void WriteInt64(long value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write long to an incoming packet.");
        if (PayloadPointer + 8 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteInt64LittleEndian(PayloadRaw.Slice(PayloadPointer, 8), value);
        PayloadPointer += 8;
    }

    public void WriteSingle(float value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write float to an incoming packet.");
        if (PayloadPointer + 4 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteSingleLittleEndian(PayloadRaw.Slice(PayloadPointer, 4), value);
        PayloadPointer += 4;
    }

    public void WriteDouble(double value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write double to an incoming packet.");
        if (PayloadPointer + 8 > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteDoubleLittleEndian(PayloadRaw.Slice(PayloadPointer, 8), value);
        PayloadPointer += 8;
    }

    public void WriteString(string value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write string to an incoming packet.");
        var bytes = Encoding.UTF8.GetBytes(value);
        if (PayloadPointer + bytes.Length + sizeof(int) > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        BinaryPrimitives.WriteInt32LittleEndian(PayloadRaw.Slice(PayloadPointer, sizeof(int)), bytes.Length);
        PayloadPointer += sizeof(int);
        bytes.CopyTo(PayloadRaw.Slice(PayloadPointer, bytes.Length));
        PayloadPointer += bytes.Length;
    }

    public void WriteBytes(ReadOnlySpan<byte> value)
    {
        if (!isOutgoing)
            throw new InvalidOperationException("Cannot write bytes to an incoming packet.");
        if (PayloadPointer + value.Length > Payload.Length)
            throw new InvalidOperationException("No more space to write to payload.");
        value.CopyTo(PayloadRaw.Slice(PayloadPointer, value.Length));
        PayloadPointer += value.Length;
    }
}
