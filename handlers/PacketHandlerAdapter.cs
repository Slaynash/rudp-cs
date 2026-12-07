namespace rudpLib.handlers;

class PacketHandlerAdapter : PacketHandler
{
    public override void OnConnection() {}

    public override void OnDisconnectedByLocal(string reason) {}

    public override void OnDisconnectedByRemote(string reason) {}

    public override void OnPacketReceived(byte[] data) {}
}
