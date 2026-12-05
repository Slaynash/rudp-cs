using System.Buffers.Binary;
using System.Text;

namespace rudpLib.rudp;

public abstract class Packet
{
    public static readonly int HEADER_SIZE = 3;

    private class PacketHeader(bool isReliable, short sequanceNo)
    {
        public bool IsReliable { get; init; } = isReliable;
        public short SequanceNo { get; init; } = sequanceNo;

        public override string ToString()
        {
            StringBuilder sb = new StringBuilder();
            sb.Append("Reliable:" + IsReliable + ", ");
            sb.Append("SequenceNo:" + SequanceNo);
            return sb.ToString();
        }
    }

    /* Fields*/
    private PacketHeader Header { get; init; }
    private readonly byte[] payload;

    /* Constructor */
    public Packet(byte[] data)
    {
        Header = new PacketHeader(RUDPConstants.IsPacketReliable(data[0]), BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]));
        payload = data;
    }

    public ReadOnlySpan<byte> GetPayload() => payload.AsSpan(HEADER_SIZE, payload.Length - HEADER_SIZE);

    /* Overrides */
    public override string ToString()
    {
        StringBuilder sb = new StringBuilder();
        sb.Append("h{");
        sb.Append(Header);
        sb.Append("} p{");
        sb.Append(BitConverter.ToString(payload, HEADER_SIZE));
        sb.Append("}");
        return sb.ToString();
    }
}
