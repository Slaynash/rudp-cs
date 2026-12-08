namespace rudpLib.rudp;

public abstract class ProtocolLayerBase
{
    // public enum MultiplexMode { None, In, Out, Bidirectional }

    protected internal RUDPClient Client {get; internal set; } = null!;
    internal ProtocolLayerBase? parentLayer;
    internal ProtocolLayerBase? defaultChildLayer;
    internal int depth = 0;

    protected internal abstract bool ShouldIncludeInPacket(Packet packet);
    protected internal abstract int HeaderDataSize { get; }
    protected internal int MaxPayloadMTUWorseCase { get; private set; }
    protected internal virtual int ComputeMaxPayloadMTUWorseCase() => (parentLayer?.MaxPayloadMTUWorseCase ?? RUDPConstants.ROOT_HEADER_SIZE) - HeaderDataSize;
    protected internal virtual ProtocolLayerBase? DefaultChildLayer => defaultChildLayer ??= InstantiateChildLayer();
    protected internal virtual ProtocolLayerBase? GetChildUnfilteredProtocolLayerFor(Packet packet) => DefaultChildLayer;

    protected internal abstract void ProcessReceive(byte packetType, ReadOnlySpan<byte> headerData, ReadOnlySpan<byte> payload);
    protected internal abstract void ProcessSend(Span<byte> headerData, ReadOnlySpan<byte> payload);

    protected internal virtual void Tick()
    {
        defaultChildLayer?.Tick();
    }

    protected internal ProtocolLayerBase? InstantiateChildLayer()
    {
        Type childType = Client.GetChildProtocolLayerType(this);
        if (childType == null)
            return null;
        ProtocolLayerBase childLayer = (ProtocolLayerBase)Activator.CreateInstance(childType)!;
        childLayer.SetupLayer(this, Client, depth + 1);
        return childLayer;
    }

    internal void SetupLayer(ProtocolLayerBase? parent, RUDPClient client, int depth)
    {
        this.parentLayer = parent;
        this.Client = client;
        this.depth = depth;
        MaxPayloadMTUWorseCase = ComputeMaxPayloadMTUWorseCase();
    }

    protected internal Packet GetRawPacket()
    {
        return Client.GetCurrentPacket();
    }

    protected internal void DispatchIncomingPacket(Packet? packet = null)
    {
        if (packet == null)
            packet = Client.GetCurrentPacket();
        
        ProtocolLayerBase? targetLayer = GetChildUnfilteredProtocolLayerFor((Packet)packet);

        if (packet == null)
            throw new Exception(nameof(packet) + " is null");

        Client.DispatchIncomingPacket((Packet)packet, targetLayer);
    }

    protected internal void DispatchOutgoingPacket(Packet packet)
    {
        Client.DispatchOutgoingPacket(packet, this);
    }

    protected internal void DispatchOutgoingPacket()
    {
        DispatchOutgoingPacket(GetRawPacket());
    }

    protected internal void DispatchOutgoingPacket(ReadOnlySpan<byte> payload)
    {
        if (GetRawPacket().Payload != payload)
        {
            GetRawPacket().SetPayload(payload);
        }

        DispatchOutgoingPacket();
    }
}