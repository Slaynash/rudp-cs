using rudpLib.rudp;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace rudpLib.utils
{
    public class PacketQueue
    {
        public class QueuedPacket
        {
            public short sequenceNum;
            public byte[] data;
            public  QueuedPacket next;

            public QueuedPacket(short sequenceNum, byte[] data, QueuedPacket next)
            {
                this.sequenceNum = sequenceNum;
                this.data = data;
                this.next = next;
            }
        }

        public QueuedPacket first = null;
        public QueuedPacket last = null;
        public int count = 0;
        

        public void enqueue(byte[] packetData, short sequenceNum)
        {
            if(first == null)
            {
                QueuedPacket p = new QueuedPacket(sequenceNum, packetData, null);
                first = p;
                last = p;
                count++;
            }
            else if (sequenceNum != first.sequenceNum && sequenceNum != last.sequenceNum) // is not duplicate ?
            {
                if(NetUtils.SequenceGreaterThan(first.sequenceNum, sequenceNum))
                {
                    QueuedPacket p = new QueuedPacket(sequenceNum, packetData, first);
                    first = p;
                    count++;
                }
                else if(NetUtils.SequenceGreaterThan(sequenceNum, last.sequenceNum))
                {
                    QueuedPacket p = new QueuedPacket(sequenceNum, packetData, null);
                    last.next = p;
                    last = p;
                    count++;
                }
                else
                {
                    QueuedPacket cp = first;
                    while(cp != null)
                    {
                        if (cp.next.sequenceNum == sequenceNum) // is duplicate ?
                            return;
                        else if(NetUtils.SequenceGreaterThan(cp.next.sequenceNum, sequenceNum))
                        {
                            QueuedPacket p = new QueuedPacket(sequenceNum, packetData, cp.next);
                            cp.next = p;
                            count++;
                            return;
                        }
                        cp = cp.next;
                    }

                    LogSystem.WriteError($"Unable to enqueue sequence {sequenceNum} in queue [{first.sequenceNum} - {last.sequenceNum}");
                }
            }
        }

        public QueuedPacket dequeue()
        {
            if (first == null)
                return null;

            count--;

            QueuedPacket toReturn = first;
            first = first.next; // set to first, then garbage collector will remove the old first when needed

            if (first == null)
            {
                last = null;
            }

            return toReturn;
        }

        public QueuedPacket peek()
        {
            return first;
        }

        public int size()
        {
            return count;
        }

        public bool isEmpty()
        {
            return first == null;
        }
    }
}
