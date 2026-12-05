using rudpLib.rudp;

namespace rudpLib.handlers;

public abstract class PacketHandler
{
    /* Fields */
    public RUDPClient rudp = null!;

    /* Methods */
    public abstract void OnConnection();

    public abstract void OnDisconnectedByLocal(String reason);

    public abstract void OnDisconnectedByRemote(String reason);

    public abstract void OnPacketReceived(byte[] data);

    public abstract void OnReliablePacketReceived(byte[] data);

    public abstract void OnRemoteStatsReturned(int sentRemote, int sentRemoteR, int receivedRemote, int receivedRemoteR);
}
