using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib
{
    public sealed class RUDPConstants
    {
        public static readonly int RECEIVE_MAX_SIZE = 1200;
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
            public static readonly byte UNRELIABLE            = CreatePacketType( 0, false);
            public static readonly byte RELIABLE              = CreatePacketType( 1, true );
            public static readonly byte HANDSHAKE_START       = CreatePacketType( 2, false);
            public static readonly byte HANDSHAKE_OK          = CreatePacketType( 3, false);
            public static readonly byte HANDSHAKE_ERROR       = CreatePacketType( 4, false);
            public static readonly byte PING_REQUEST          = CreatePacketType( 5, false);
            public static readonly byte PING_RESPONSE         = CreatePacketType( 6, false);
            public static readonly byte DISCONNECT_FROMCLIENT = CreatePacketType( 7, false);
            public static readonly byte DISCONNECT_FROMSERVER = CreatePacketType( 8, true );
            public static readonly byte RELY                  = CreatePacketType( 9, false);
            public static readonly byte PACKETSSTATS_REQUEST  = CreatePacketType(10, false);
            public static readonly byte PACKETSSTATS_RESPONSE = CreatePacketType(11, false);
        }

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
