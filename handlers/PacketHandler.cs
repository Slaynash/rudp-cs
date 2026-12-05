using rudpLib.rudp;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib.handlers
{
    public abstract class PacketHandler
    {
        /* Fields */
        public RUDPClient rudp;

        /* Methods */
        public abstract void onConnection();

        public abstract void onDisconnectedByLocal(String reason);

        public abstract void onDisconnectedByRemote(String reason);

        public abstract void onPacketReceived(byte[] data);

        public abstract void onReliablePacketReceived(byte[] data);

        public abstract void onRemoteStatsReturned(int sentRemote, int sentRemoteR, int receivedRemote, int receivedRemoteR);
    }
}
