namespace rudpLib.rudp;

public abstract class ProtocolLayerBase
{
    protected internal RUDPClient Client {get; internal set; } = null!;
    internal ProtocolLayerBase? parentLayer;
    internal ProtocolLayerBase? defaultChildLayer;
    internal int depth = 0;

    protected internal abstract bool ShouldIncludeInPacket(Packet packet);
    protected internal abstract int HeaderDataSize { get; }
    protected internal int HeaderDataSizeIncludingParents => (parentLayer?.HeaderDataSizeIncludingParents ?? 0) + HeaderDataSize;
    protected internal int MaxPayloadMTUWorseCase { get; private set; }
    protected internal virtual int ComputeMaxPayloadMTUWorseCase() => (parentLayer?.MaxPayloadMTUWorseCase ?? (RUDPConstants.MTU - RUDPConstants.ROOT_HEADER_SIZE)) - HeaderDataSize;
    protected internal virtual ProtocolLayerBase? DefaultChildLayer => defaultChildLayer ??= InstantiateChildLayer();
    protected internal virtual ProtocolLayerBase? GetChildUnfilteredProtocolLayerFor(byte packetId) => DefaultChildLayer;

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
        packet ??= Client.GetCurrentPacket();
        if (packet == null)
            throw new Exception("Failed to dispatch incoming packet: packet is null.");
        
        ProtocolLayerBase? targetLayer = GetChildUnfilteredProtocolLayerFor(((Packet)packet).Id);

        Client.DispatchIncomingPacket((Packet)packet, targetLayer);
    }

    protected internal void DispatchOutgoingPacket(Packet? packet = null)
    {
        packet ??= Client.GetCurrentPacket();
        if (packet == null)
            throw new Exception("Failed to dispatch outgoing packet: packet is null.");

        Client.DispatchOutgoingPacket((Packet)packet, this);
    }

    // protected internal void DispatchOutgoingPacket(ReadOnlySpan<byte> payload)
    // {
    //     if (GetRawPacket().Payload != payload)
    //     {
    //         GetRawPacket().SetPayload(payload);
    //     }

    //     DispatchOutgoingPacket();
    // }
}