using rudpLib.utils;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib.rudp
{
    public abstract class Packet
    {
        public static readonly int HEADER_SIZE = 3; //bytes

        public class PacketHeader
        {
            public bool isReliable = false;
            public short sequenceNum;

            public bool IsReliable()
            {
                return isReliable;
            }

            public short GetSequenceNo()
            {
                return sequenceNum;
            }
            
            public override string ToString()
            {
                StringBuilder sb = new StringBuilder();
                sb.Append("Reliable:" + isReliable + ", ");
                sb.Append("SequenceNo:" + sequenceNum);
                return sb.ToString();
            }
        }

        /* Fields*/
        private PacketHeader header = new PacketHeader();
        private byte[] rawPayload;

        /* Constructor */
        public Packet(byte[] data)
        {
            //Parse header
            header.isReliable = RUDPConstants.IsPacketReliable(data[0]);
            header.sequenceNum = NetUtils.AsShort(data, 1);

            //Parse payload
            rawPayload = new byte[data.Length - HEADER_SIZE];
            Array.Copy(data, HEADER_SIZE, rawPayload, 0, rawPayload.Length);
        }

        /* Getter and Setters */
        public PacketHeader getHeader()
        {
            return header;
        }

        public byte[] getRawPayload()
        {
            return rawPayload;
        }

        /* Overrides */
        public override string ToString()
        {
            StringBuilder sb = new StringBuilder();
            sb.Append("h{");
            sb.Append(header);
            sb.Append("} p{");
            sb.Append(NetUtils.AsHexString(rawPayload));
            sb.Append("}");
            return sb.ToString();
        }
    }
}
