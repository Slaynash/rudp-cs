using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib.handlers
{
    class PacketHandlerAdapter : PacketHandler
    {
        public override void onConnection() {}

        public override void onDisconnectedByLocal(string reason) {}

        public override void onDisconnectedByRemote(string reason) {}

        public override void onPacketReceived(byte[] data) {}

        public override void onReliablePacketReceived(byte[] data) {}

        public override void onRemoteStatsReturned(int sentRemote, int sentRemoteR, int receivedRemote, int receivedRemoteR) {}
    }
}
