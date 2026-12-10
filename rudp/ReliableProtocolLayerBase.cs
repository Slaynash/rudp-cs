using System.Buffers;
using System.Buffers.Binary;
using rudpLib.utils;

namespace rudpLib.rudp;

public class ReliableProtocolLayerBase : ProtocolLayerBase
{
    private const int MIN_RESEND_INTERVAL = 5;

	private class ReliablePacket(short seq, long originalSendTimeMS, Packet packet, int currentLatency)
    {
		internal long nextResendTime = originalSendTimeMS + (currentLatency * 2) + MIN_RESEND_INTERVAL;
		internal Packet packet = packet;
		internal short seq = seq;
    }

    private const int MAX_PENDING_PACKETS = 1024; // 2.4MB w/ MTU 1200, per channel

    private short sentSequenceNumber = 0;
    private short lastDispatchedSequenceNumber = -1;

    private readonly ArrayPool<byte> receiveBufferPool = ArrayPool<byte>.Create(RUDPConstants.MTU, MAX_PENDING_PACKETS);
    private readonly ArrayPool<byte> sendBufferPool = ArrayPool<byte>.Create(RUDPConstants.MTU, MAX_PENDING_PACKETS);

    private readonly SortedList<int, Packet> pendingPackets = [];
    private readonly List<ReliablePacket> packetsWaitingForAck = [];

    private Packet? ackPacket = null;


    protected internal override bool ShouldIncludeInPacket(Packet packet) => RUDPConstants.IsPacketReliable(packet.Id);
    protected internal override int HeaderDataSize => sizeof(short);

    protected internal override void ProcessReceive(byte packetType, ReadOnlySpan<byte> headerData, ReadOnlySpan<byte> payload)
    {
        if (packetType == (byte)RUDPConstants.PacketType.ACK)
        {
            short ackSeq = BinaryPrimitives.ReadInt16LittleEndian(headerData);
            for (int i = 0; i < packetsWaitingForAck.Count; i++)
            {
                ReliablePacket reliablePacket = packetsWaitingForAck[i];
                if (reliablePacket.seq <= ackSeq)
                {
                    packetsWaitingForAck.RemoveAt(i);
                    reliablePacket.packet.Dispose();
                    i--;
                }
            }

            return;
        }

        short seq = BinaryPrimitives.ReadInt16LittleEndian(headerData);
        if (seq == lastDispatchedSequenceNumber + 1)
        {
            lastDispatchedSequenceNumber++;
            try
            {
                DispatchIncomingPacket();
            }
            catch (Exception e)
            {
                LogSystem.WriteException(new IOException("Exception while dispatching packet from " + nameof(ReliableProtocolLayerBase), e));
            }

            while (pendingPackets.TryGetValue(lastDispatchedSequenceNumber + 1, out Packet nextPacket))
            {
                pendingPackets.Remove(lastDispatchedSequenceNumber + 1);
                lastDispatchedSequenceNumber++;
                try
                {
                    DispatchIncomingPacket(nextPacket);
                    nextPacket.Dispose();
                }
                catch (Exception e)
                {
                    LogSystem.WriteException(new IOException("Exception while dispatching packet from " + nameof(ReliableProtocolLayerBase), e));
                }
            }

            AcknowledgePacket(lastDispatchedSequenceNumber);
        }
        else if (NetUtils.SequenceGreaterThan(seq, lastDispatchedSequenceNumber))
        {
            if (pendingPackets.Count >= MAX_PENDING_PACKETS)
                throw new OverflowException("Too many pending packets");
            pendingPackets.Add(seq, GetRawPacket().Clone(receiveBufferPool.Rent(MaxPayloadMTUWorseCase), receiveBufferPool.Return));
        }
        else
        {
            AcknowledgePacket(seq);
        }
    }

    protected internal override void ProcessSend(Span<byte> headerData, ReadOnlySpan<byte> payload)
    {
        if (packetsWaitingForAck.Count >= MAX_PENDING_PACKETS)
            throw new OverflowException("Too many pending packets");
        short seq = sentSequenceNumber++;
        BinaryPrimitives.WriteInt16LittleEndian(headerData, seq);
        packetsWaitingForAck.Add(new ReliablePacket(seq, NetUtils.GetTimeMilliseconds(), GetRawPacket().Clone(sendBufferPool.Rent(RUDPConstants.MTU), sendBufferPool.Return), Client.Latency));
        DispatchOutgoingPacket();
    }

    private void AcknowledgePacket(short seq)
    {
        Packet packet = ackPacket ??= Packet.AllocateOutgoing((byte)RUDPConstants.PacketType.ACK, this, new byte[HeaderDataSizeIncludingParents]);
        packet.ResetHeaderWritePointer();
        BinaryPrimitives.WriteInt16LittleEndian(packet.PullWriteHeader(sizeof(short)), seq);
        DispatchOutgoingPacket(packet);
    }

    protected internal override void Tick()
    {
        base.Tick();

        long currentTime = NetUtils.GetTimeMilliseconds();
        long nextResendTime = currentTime + (Client.Latency * 2) + MIN_RESEND_INTERVAL;
        for (int i = 0; i < packetsWaitingForAck.Count; i++)
        {
            ReliablePacket rpacket = packetsWaitingForAck[i];

            if (rpacket.nextResendTime <= currentTime)
            {
                rpacket.nextResendTime = nextResendTime;
                DispatchOutgoingPacket(rpacket.packet);
            }
        }
    }

}