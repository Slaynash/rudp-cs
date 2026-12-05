using rudpLib.rudp;
using rudpLib.utils;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib.handlers
{
    public abstract class OrderedPacketHandler : PacketHandler
    {

        protected PacketQueue reliableQueue = new PacketQueue();
        protected short lastHandledSeq = -1;

        public override void onDisconnectedByRemote(String reason)
        {
            reliableQueue = new PacketQueue();
            lastHandledSeq = short.MaxValue;
        }

        public override void onDisconnectedByLocal(String reason)
        {
            reliableQueue = new PacketQueue();
            lastHandledSeq = short.MaxValue;
        }

        public override void onReliablePacketReceived(byte[] data)
        {
            //Packet packet = new Packet(data) { }; //Parse received packet
            short sequenceNum = NetUtils.AsShort(data, 1);
            short expectedSeq = NetUtils.ShortIncrement(lastHandledSeq); //last + 1

            if (NetUtils.SequenceGreaterThan(lastHandledSeq, sequenceNum))
            { // (last > received) == (received < last)
                return; // Drop the packet, because we already handled it
            }

            //Received an unexpected packet? Enqueue and pass
            if (sequenceNum != expectedSeq)
            {
                reliableQueue.enqueue(data, sequenceNum);
                return;
            }

            // Handle expected packet
            onReliablePacketReceivedOrdered(data);
            lastHandledSeq = sequenceNum;
            expectedSeq = NetUtils.ShortIncrement(lastHandledSeq);

            // Handle every waiting packet
            while (!reliableQueue.isEmpty() && reliableQueue.peek().sequenceNum == expectedSeq)
            {
                byte[] data_ = reliableQueue.dequeue().data;
                onReliablePacketReceivedOrdered(data_);
                lastHandledSeq = expectedSeq;
                expectedSeq = NetUtils.ShortIncrement(lastHandledSeq);
            }
        }

        public abstract void onReliablePacketReceivedOrdered(byte[] data);
    }
}
