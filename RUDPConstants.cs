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

        public static class PacketType
        {
            public static readonly byte HANDSHAKE             = CreatePacketType( 0, false);
            public static readonly byte PING                  = CreatePacketType( 1, false);
            public static readonly byte DISCONNECT            = CreatePacketType( 2, false);
            public static readonly byte ACK                   = CreatePacketType( 3, false);
        }

        public const int RESERVED_PACKET_COUNT = 6;

        private static byte CreatePacketType(byte id, bool reliable)
        {
            if ((id & 0b1000_0000) == 0b1000_0000)
                throw new ArgumentOutOfRangeException(nameof(id), "Packet id too big for adding the reliability bit");
            if (reliable)
                return (byte)(id | (1 << 7));
            return id;
        }

        public static bool IsPacketReliable(byte packetType)
        {
            return (packetType & 0b1000_0000) == 0b1000_0000;
        }
    }
}
