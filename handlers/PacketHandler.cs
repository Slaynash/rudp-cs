using rudpLib.rudp;

namespace rudpLib.handlers;

public abstract class PacketHandler
{
    /* Fields */
    protected internal RUDPClient Client { get; internal set; } = null!;

    /* Methods */
    protected internal abstract void OnConnection();

    protected internal abstract void OnDisconnectedByLocal(string reason);

    protected internal abstract void OnDisconnectedByRemote(string reason);

    protected internal abstract void OnPacketReceived(byte id, ReadOnlySpan<byte> payload);
}
