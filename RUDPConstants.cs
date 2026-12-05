using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib
{
    public sealed class RUDPConstants
    {
        public static readonly int RECEIVE_MAX_SIZE = 4096;
        public static readonly int CLIENT_TIMEOUT_TIME = 5000;

        /**
         * maximum time between ping packets before disconnecting client
         */
        public static readonly long CLIENT_TIMEOUT_TIME_MILLISECONDS = 5000L;

        /**
         * Packet's time before dropping it
         */
        public static readonly long PACKET_TIMEOUT_TIME_MILLISECONDS = 5000L;

        /**
         * Packet's seq store time after being received (used to avoid duplicate packets)
         */
        public static readonly long PACKET_STORE_TIME_MILLISECONDS = 2000L;

        public static readonly int VERSION_MAJOR = 1;
        public static readonly int VERSION_MINOR = 0;

        public static readonly int PING_INTERVAL = 1000;

        public static class PacketType
        {
            public static readonly byte UNRELIABLE = CreatePacketType((byte)0, false);
            public static readonly byte RELIABLE = CreatePacketType((byte)1, true);
            public static readonly byte HANDSHAKE_START = CreatePacketType((byte)2, false);
            public static readonly byte HANDSHAKE_OK = CreatePacketType((byte)3, false);
            public static readonly byte HANDSHAKE_ERROR = CreatePacketType((byte)4, false);
            public static readonly byte PING_REQUEST = CreatePacketType((byte)5, false);
            public static readonly byte PING_RESPONSE = CreatePacketType((byte)6, false);
            public static readonly byte DISCONNECT_FROMCLIENT = CreatePacketType((byte)7, false);
            public static readonly byte DISCONNECT_FROMSERVER = CreatePacketType((byte)8, true);
            public static readonly byte RELY = CreatePacketType((byte)9, false);
            public static readonly byte PACKETSSTATS_REQUEST = CreatePacketType((byte)10, false);
            public static readonly byte PACKETSSTATS_RESPONSE = CreatePacketType((byte)11, false);
        }

        private static byte CreatePacketType(byte id, bool reliable)
        {
            if ((id & 0b1000_0000) == 0b1000_0000)
                throw new ArgumentOutOfRangeException("Packet id too big for adding the reliability bit");
            if (reliable)
                return (byte)(id | (1 << 7));
            return id;
        }

        public static bool IsPacketReliable(int packetType)
        {
            return (packetType & 0b1000_0000) == 0b1000_0000;
        }
    }
}
