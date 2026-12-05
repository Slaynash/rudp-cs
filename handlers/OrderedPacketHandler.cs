using System.Buffers.Binary;
using rudpLib.utils;

namespace rudpLib.handlers;

public abstract class OrderedPacketHandler : PacketHandler
{
    protected PacketQueue reliableQueue = new();
    protected short lastHandledSeq = -1;

    public override void OnDisconnectedByRemote(String reason)
    {
        reliableQueue = new PacketQueue();
        lastHandledSeq = short.MaxValue;
    }

    public override void OnDisconnectedByLocal(String reason)
    {
        reliableQueue = new PacketQueue();
        lastHandledSeq = short.MaxValue;
    }

    public override void OnReliablePacketReceived(byte[] data)
    {
        short sequenceNum = BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]);
        short expectedSeq = unchecked((short)(lastHandledSeq + 1)); //last + 1

        if (NetUtils.SequenceGreaterThan(lastHandledSeq, sequenceNum))
        { // (last > received) == (received < last)
            return; // Drop the packet, because we already handled it
        }

        //Received an unexpected packet? Enqueue and pass
        if (sequenceNum != expectedSeq)
        {
            reliableQueue.Enqueue(data, sequenceNum);
            return;
        }

        try
        {
            // Handle expected packet
            OnReliablePacketReceivedOrdered(data);
        }
        catch (Exception ex)
        {
            LogSystem.WriteErrorLine("Exception while handling reliable packet: " + ex.Message);
        }

        lastHandledSeq = sequenceNum;
        expectedSeq = unchecked((short)(lastHandledSeq + 1));

        // Handle every waiting packet
        while (!reliableQueue.IsEmpty() && reliableQueue.Peek()!.sequenceNum == expectedSeq)
        {
            byte[] data_ = reliableQueue.Dequeue()!.data;

            try
            {
                // Handle expected packet
                OnReliablePacketReceivedOrdered(data_);
            }
            catch (Exception ex)
            {
                LogSystem.WriteErrorLine("Exception while handling reliable packet: " + ex.Message);
            }

            lastHandledSeq = expectedSeq;
            expectedSeq = unchecked((short)(lastHandledSeq + 1));
        }
    }

    public abstract void OnReliablePacketReceivedOrdered(byte[] data);
}
