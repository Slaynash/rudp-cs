using System.Collections.Immutable;

namespace rudpLib
{
    public sealed class RUDPConstants
    {
        public const int MTU = 1200;
        public const int ROOT_HEADER_SIZE = 2; // PacketType:1 and Layers:1

        /**
         * maximum time between ping packets before disconnecting client
         */
        public const int CLIENT_TIMEOUT_TIME_MILLISECONDS = 5000;

        public const int VERSION_MAJOR = 2;
        public const int VERSION_MINOR = 0;

        public const long REAP_INTERVAL = 1000L;
        public const int PING_INTERVAL = 1000;

        public enum PacketType : byte
        {
            HANDSHAKE = 0,
            PING = 1,
            DISCONNECT = 2,
            ACK = 3
        }

        public static readonly ImmutableArray<bool> ReliablePacketMap = [false, false, false, false];

        public const int RESERVED_PACKET_COUNT = 8;

        public static bool IsPacketReliable(byte packetType) => packetType < ReliablePacketMap.Length && ReliablePacketMap[packetType];
    }
}
