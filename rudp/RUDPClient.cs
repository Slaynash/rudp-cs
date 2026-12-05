using rudpLib.enums;
using rudpLib.handlers;
using rudpLib.utils;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using static rudpLib.RUDPConstants;

namespace rudpLib.rudp
{
    public class RUDPClient
    {
        private class ReliablePacket
        {
            internal long dateMS;
            internal long minDateMS;
            internal byte[] data;
            internal short seq;

            public ReliablePacket(short seq, long dateMS, byte[] data, int currentLatency)
            {
                this.dateMS = dateMS;
                this.minDateMS = dateMS + (currentLatency * 2);
                this.data = data;
                this.seq = seq;
            }
        }

        private ClientType type = ClientType.NORMAL_CLIENT;
        private RUDPServer server;

        internal IPEndPoint remote;
        //internal int port;

        internal long lastPacketReceiveTime;
        public ConnectionState state = ConnectionState.STATE_DISCONNECTED;
        private UdpClient socket;
        private PacketHandler packetHandler;
        private Type packetHandlerClass;

        private Thread reliableThread;
        private Thread receiveThread;
        private Thread pingThread;

        private Dictionary<short, long> packetsReceived = new Dictionary<short, long>();
        private List<ReliablePacket> packetsSent = new List<ReliablePacket>();
        private int latency = 400;
        private RUDPClient instance;

        internal short sequenceReliable = 0;
        internal short sequenceUnreliable = 0;

        internal short lastPingSeq = 0;

        internal int sent, sentReliable;
        internal int received, receivedReliable;

        /* Constructor */
        public RUDPClient(IPEndPoint remote)
        {
            instance = this;
		    this.remote = remote;
        }

        internal RUDPClient(IPEndPoint remote, RUDPServer rudpServer, Type clientManager)
        {
            this.instance = this;
            this.remote = remote;
            this.server = rudpServer;
            this.type = ClientType.SERVER_CHILD;
            this.sentReliable = 0;
            this.sent = 0;
            try
            {
                this.packetHandler = (PacketHandler)Activator.CreateInstance(clientManager);
                this.packetHandler.rudp = this;
            }
            catch (Exception e) {
                LogSystem.WriteException(e);
            }

            lastPacketReceiveTime = NetUtils.GetTimeMilliseconds();

            state = ConnectionState.STATE_CONNECTING;
        }

        /* Getter & Setters */
        public IPEndPoint getRemote()
        {
            return remote;
        }

        public bool isConnected()
        {
            return state == ConnectionState.STATE_CONNECTED;
        }

        public void setPacketHandler(Type packetHandler)
        {
            if (packetHandler.IsAbstract)
            { //Class should not be abstract!
                throw new ArgumentException("Given handler class cannot be an abstract class!");
            }
            this.packetHandlerClass = packetHandler;
        }

        public int getLatency()
        {
            return latency;
        }

        public int getSent()
        {
            return sent;
        }

        public int getSentReliable()
        {
            return sentReliable;
        }

        public int getReceived()
        {
            return received;
        }

        public int getReceivedReliable()
        {
            return receivedReliable;
        }

        private short getReliablePacketSequence()
        {
            short prev = sequenceReliable;
            sequenceReliable = NetUtils.ShortIncrement(sequenceReliable);
            return prev;
        }

        private short getUnreliablePacketSequence()
        {
            short prev = sequenceUnreliable;
            sequenceUnreliable = NetUtils.ShortIncrement(sequenceUnreliable);
            return prev;
        }
        

	    public void connect(){
		    LogSystem.WriteLine("[RUDPClient] Connecting to UDP port "+remote.Port+"...");
		    if(state == ConnectionState.STATE_CONNECTED){LogSystem.WriteLine("[RUDPClient] Client already connected !");return;}
		    if(state == ConnectionState.STATE_CONNECTING){LogSystem.WriteLine("[RUDPClient] Client already connecting !");return;}
		    if(state == ConnectionState.STATE_DISCONNECTING){LogSystem.WriteLine("[RUDPClient] Client currently disconnecting !");return;}
		
		    if(packetHandlerClass == null) throw new IOException("Unable to connect without packet handler");
		    packetHandler = (PacketHandler)Activator.CreateInstance(packetHandlerClass);
		    packetHandler.rudp = this;

			//Socket s = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
			

            socket = new UdpClient(remote.AddressFamily);
			//socket.Client.SetSocketOption(SocketOptionLevel.IPv6, SocketOptionName.IPv6Only, false);
            socket.Client.SendTimeout = RUDPConstants.CLIENT_TIMEOUT_TIME;
            socket.Client.ReceiveTimeout = RUDPConstants.CLIENT_TIMEOUT_TIME;

            lastPacketReceiveTime = NetUtils.GetTimeMilliseconds();

		    state = ConnectionState.STATE_CONNECTING;
		    try {
			    //Send handshake packet
			    byte[] handshakePacket = new byte[9];
			    handshakePacket[0] = RUDPConstants.PacketType.HANDSHAKE_START;
			    NetUtils.WriteBytes(handshakePacket, 1, RUDPConstants.VERSION_MAJOR);
			    NetUtils.WriteBytes(handshakePacket, 5, RUDPConstants.VERSION_MINOR);
			    sendPacketRaw(handshakePacket);

			    //Receive handshake response packet
			    byte[] data;
                //DatagramPacket datagramPacket = new DatagramPacket(buffer, buffer.Length, address, port);
                data = socket.Receive(ref remote);

			    //Handle handshake response packet
			    if(data[0] != RUDPConstants.PacketType.HANDSHAKE_OK){

				    state = ConnectionState.STATE_DISCONNECTED;
				    byte[] dataText = new byte[data.Length - 1];
				    Array.Copy(data, 1, dataText, 0, dataText.Length);
				    throw new IOException("Unable to connect: "+ Encoding.UTF8.GetString(dataText));

			    }
			    else{

				    state = ConnectionState.STATE_CONNECTED;
				    initReceiveThread();
				    initPingThread();
				    initRelyThread();

				    reliableThread.Start();
				    receiveThread.Start();
				    pingThread.Start();

				    LogSystem.WriteLine("Connected !");

			    }
		    } catch (Exception e) {
			    state = ConnectionState.STATE_DISCONNECTED;
			    throw e;
		    }
	    }

	    public void disconnect() {
		    disconnect("Disconnected Manually");
	    }
	
	    public void disconnect(String reason) {
		    if(state == ConnectionState.STATE_DISCONNECTED || state == ConnectionState.STATE_DISCONNECTING) return;
		    byte[] reponse = Encoding.UTF8.GetBytes(reason);
		
		    if(type == ClientType.SERVER_CHILD){
			    sendReliablePacket(RUDPConstants.PacketType.DISCONNECT_FROMSERVER, reponse);
			    state = ConnectionState.STATE_DISCONNECTING;
		    }
		    if(type == ClientType.NORMAL_CLIENT){
			    sendPacket(RUDPConstants.PacketType.DISCONNECT_FROMCLIENT, reponse);
			    state = ConnectionState.STATE_DISCONNECTED;
			    socket.Close();
		    }
		    if(packetHandler != null) packetHandler.onDisconnectedByLocal(reason);
	    }

	    public void sendReliablePacket(byte[] data){
		    sendReliablePacket(RUDPConstants.PacketType.RELIABLE, data);
	    }

	    public void sendReliablePacket(byte packetType, byte[] data){
		    if(state == ConnectionState.STATE_DISCONNECTED) return;
		    byte[] packet = new byte[data.Length+3];
		    long timeMS = NetUtils.GetTimeMilliseconds();
		    short seq = getReliablePacketSequence();

		    //byte[] dp = new byte[8];
		    //BytesUtils.WriteBytes(dp, 0, timeNS);
		    //LogSystem.WriteLine("[RUDPClient] reliable packet sent "+toStringRepresentation(dp)+" - "+timeNS);

		    packet[0] = packetType;
		    NetUtils.WriteBytes(packet, 1, seq);
		    Array.Copy(data, 0, packet, 3, data.Length);
		    if(type == ClientType.SERVER_CHILD) server.sendPacket(packet, remote);
		    else{
			    //DatagramPacket dpacket = new DatagramPacket(packet, packet.Length, address, port);
			    try {
				    socket.Send(packet, packet.Length, remote);
			    } catch (Exception e) {
				    LogSystem.WriteException(e);
				    return;
			    }
		    }
		    lock(packetsSent){
			    packetsSent.Add(new ReliablePacket(seq, timeMS, packet, latency));
		    }
		    sentReliable++;
	    }

	    public void sendPacket(byte[] data){
		    sendPacket(RUDPConstants.PacketType.UNRELIABLE, data);
	    }
	
	    public void requestRemoteStats() {
		    sendPacket(RUDPConstants.PacketType.PACKETSSTATS_REQUEST, new byte[0]);
	    }

        /* Helper Methods */
        internal void initialize() {
		    initRelyThread();
		    reliableThread.Start();
		    state = ConnectionState.STATE_CONNECTED;
		    packetHandler.onConnection();
	    }

	    private void initReceiveThread() {
		    receiveThread = new Thread(() => {
			    while(state == ConnectionState.STATE_CONNECTED){
				    byte[] data = null;
				    //DatagramPacket packet = new DatagramPacket(buffer, buffer.Length);

				    try {
					    data = socket.Receive(ref remote);
				    } catch (SocketException) {
					    state = ConnectionState.STATE_DISCONNECTED;
					    disconnected("Connection timed out");
					    return;
				    } catch (IOException e) {
					    if(state == ConnectionState.STATE_DISCONNECTED) return;
					    LogSystem.WriteErrorLine("[RUDPClient] An error as occured while receiving a packet: ");
					    LogSystem.WriteException(e);
				    }
				    try {
					    handlePacket(data);
				    }
				    catch(Exception e) {
					    LogSystem.WriteError("[RUDPClient] An error occured while handling packet:");
					    LogSystem.WriteException(e);
				    }
			    }
		    });
            receiveThread.Name = "RUDPClient receive thread";
	    }

	    private void initPingThread() {
		    pingThread = new Thread(() => {
				while(state == ConnectionState.STATE_CONNECTED){
					byte[] pingPacket = new byte[8];
					NetUtils.WriteBytes(pingPacket, 0, NetUtils.GetTimeMilliseconds());
					sendPacket(RUDPConstants.PacketType.PING_REQUEST, pingPacket);

					Thread.Sleep(RUDPConstants.PING_INTERVAL);
				}
		    });
            pingThread.Name = "RUDPClient ping thread";
        }

	    private void initRelyThread() {
		    reliableThread = new Thread(() => {
				while(state == ConnectionState.STATE_CONNECTING || state == ConnectionState.STATE_CONNECTED || (state == ConnectionState.STATE_DISCONNECTING && packetsSent.Count != 0)){
					lock(packetsSent){
						long currentMS = NetUtils.GetTimeMilliseconds();
						long minMS = currentMS+(latency*2);
						int i=0;
						while(i<packetsSent.Count){
							ReliablePacket rpacket = packetsSent[i];

							//byte[] dp = new byte[8];
							//BytesUtils.WriteBytes(dp, 0, rpacket.dateNS);

							if(rpacket.dateMS+RUDPConstants.PACKET_TIMEOUT_TIME_MILLISECONDS < currentMS){
								LogSystem.WriteLine("[RUDPClient] Packet "+rpacket.seq+" dropped");
								packetsSent.RemoveAt(i);
								continue;
							}
							if(rpacket.minDateMS < currentMS){
								rpacket.minDateMS = minMS;
								sendPacketRaw(rpacket.data);
								//LogSystem.WriteLine("[RUDPClient] Sending reliable packet again "+rpacket.dateNS/*toStringRepresentation(dp)*/);
							}
							i++;
						}
					}

					if(state == ConnectionState.STATE_DISCONNECTING && packetsSent.Count == 0) {
						state = ConnectionState.STATE_DISCONNECTED;
						server.Remove(this);
						return;
					}
					Thread.Sleep(20);
				}
				state = ConnectionState.STATE_DISCONNECTED;
				if(type == ClientType.SERVER_CHILD) server.Remove(instance);
		    });
            reliableThread.Name = "RUDPClient rely thread";
        }

	    internal void disconnected(String reason) {
		    state = ConnectionState.STATE_DISCONNECTED;
		    if(packetHandler != null) packetHandler.onDisconnectedByRemote(reason);
		    if(type == ClientType.SERVER_CHILD) server.Remove(this);
	    }

        internal void sendPacket(byte packetType, byte[] data){
		    if(state == ConnectionState.STATE_DISCONNECTED) return;
		    byte[] packet = new byte[data.Length+Packet.HEADER_SIZE];
		    short seq = getUnreliablePacketSequence();
		
		    packet[0] = packetType;
		    NetUtils.WriteBytes(packet, 1, seq);
		    Array.Copy(data, 0, packet, Packet.HEADER_SIZE, data.Length);

		    if(type == ClientType.SERVER_CHILD) server.sendPacket(packet, remote);
		    else{
			    //DatagramPacket dpacket = new DatagramPacket(packet, packet.Length, address, port);
			    try {
				    socket.Send(packet, packet.Length, remote);
			    } catch (IOException e) {
				    LogSystem.WriteException(e);
				    return;
			    }
		    }
		    sent++;
	    }

        /**
	        * Handles received packet assuming server won't send any empty packets. (data.len != 0)
	        * @param data Header and payload of received packet
	        */
        internal void handlePacket(byte[] data) {
		    if((state == ConnectionState.STATE_DISCONNECTING || state == ConnectionState.STATE_DISCONNECTED) && data[0] != RUDPConstants.PacketType.RELY) return;
		    //LogSystem.WriteLine("Received Packet: " + NetUtils.asHexString(data)); //Debug received packet

		    lastPacketReceiveTime = NetUtils.GetTimeMilliseconds(); //Assume packet received when handling started

            //Counter
            if (RUDPConstants.IsPacketReliable(data[0]))
            {

                //LogSystem.WriteLine("RELIABLE");

                //Send rely packet
                byte[] l = new byte[] { data[1], data[2] };
                sendPacket(RUDPConstants.PacketType.RELY, l);

                //save to received packet list
                short seq = NetUtils.AsShort(data, 1);
                long currentTime = NetUtils.GetTimeMilliseconds();
                long packetOverTime = currentTime + RUDPConstants.PACKET_STORE_TIME_MILLISECONDS;

                /*
                Iterator<KeyValuePair<short, long>> it = packetsReceived.entrySet().iterator();
                while (it.hasNext()){
				    Entry<Short, Long> storedSeq = it.next();
				    if(storedSeq.getKey() == seq){
					    //LogSystem.WriteLine("[RUDPClient] Packet already received");
					    return;
				    }
				    if(storedSeq.getValue() < currentTime) it.remove(); //XXX use another thread ?
			    }
			    receivedReliable++;
			    packetsReceived.put(seq, packetOverTime);
                */
                for (int i = 0; i < packetsReceived.Count; i++)
                {
                    KeyValuePair<short, long> storedSeq = packetsReceived.ElementAt(i);
                    if (storedSeq.Key == seq)
                    {
                        //LogSystem.WriteLine("[RUDPClient] Packet already received");
                        return;
                    }
                    if (storedSeq.Value < currentTime) packetsReceived.Remove(storedSeq.Key); //XXX use another thread ?
                }
            }
            else received++;

		    if(data[0] == RUDPConstants.PacketType.RELY) {

			    //byte[] dp = new byte[] {data[2], data[3], data[4], data[5], data[6], data[7], data[8], data[9]};

			    //LogSystem.WriteLine("RELY RECEIVED "+toStringRepresentation(dp)+" - "+BytesUtils.toLong(data, 2));
			    lock(packetsSent){
				    for(int i=0;i<packetsSent.Count;i++) {
					    if(packetsSent[i].seq == NetUtils.AsShort(data, 3)){
						    packetsSent.RemoveAt(i);
						    //LogSystem.WriteLine("FOUND AND REMOVED FROM LIST");
						    return;
					    }
				    }
				    if(state == ConnectionState.STATE_DISCONNECTING && packetsSent.Count == 0) {
					    state = ConnectionState.STATE_DISCONNECTED;
					    server.Remove(this);
				    }
			    }
			    return;
		    }
		    else if(data[0] == RUDPConstants.PacketType.PING_REQUEST) {
			    short seq = NetUtils.AsShort(data, 1);
			    if(NetUtils.SequenceGreaterThan(seq, lastPingSeq)) {
				    lastPingSeq = seq;
				    byte[] l = new byte[]{data[3], data[4], data[5], data[6], data[7], data[8], data[9], data[10]};
				    sendPacket(RUDPConstants.PacketType.PING_RESPONSE, l);//sending time received (long) // ping packet format: [IN:] CMD_PING_REPONSE seqId sendMilliseconds
			    }
			    return;
		    }
		    else if(data[0] == RUDPConstants.PacketType.PING_RESPONSE) {
			    short seq = NetUtils.AsShort(data, 1);
			    if(NetUtils.SequenceGreaterThan(seq, lastPingSeq)) {
				    lastPingSeq = seq;
				    latency = (int) (NetUtils.GetTimeMilliseconds() - NetUtils.AsLong(data, 3));
				    if(latency < 5) latency = 5;
			    }
			    //LogSystem.WriteLine("latency: "+latency+"ms");
			    return;
		    }
		    else if(data[0] == RUDPConstants.PacketType.DISCONNECT_FROMSERVER){
			    byte[] packetData = new byte[data.Length-3];
			    Array.Copy(data, 3, packetData, 0, data.Length - 3);
			    disconnected(Encoding.UTF8.GetString(packetData));
			    return;
		    }
		    else if(data[0] == RUDPConstants.PacketType.RELIABLE) {

			    //handle reliable packet
			    if(packetHandler != null) {
				    try {
					    packetHandler.onReliablePacketReceived(data); //pass raw packet payload
				    }catch(Exception e) {
					    LogSystem.WriteError("[RUDPClient] An error occured while handling reliable packet:");
					    LogSystem.WriteException(e);
				    }
				    /*try {
					    byte[] packetData = new byte[data.length - 9];
					    System.arraycopy(data, 9, packetData, 0, packetData.length);
					    clientManager.handleReliablePacket(packetData, bl);
				    }
				    catch(Exception e) {
					    LogSystem.WriteError("[RUDPClient] An error occured while handling reliable packet:");
					    LogSystem.WriteException(e);
				    }*/
			    }
		    }
		    else if(data[0] == RUDPConstants.PacketType.PACKETSSTATS_REQUEST) {
			    byte[] packet = new byte[17];
			    NetUtils.WriteBytes(packet, 0, sent+1); // Add one to count the current packet
			    NetUtils.WriteBytes(packet, 4, sentReliable);
			    NetUtils.WriteBytes(packet, 8, received);
			    NetUtils.WriteBytes(packet, 12, receivedReliable);
			    sendPacket(RUDPConstants.PacketType.PACKETSSTATS_RESPONSE, packet);
		    }
		    else if(data[0] == RUDPConstants.PacketType.PACKETSSTATS_RESPONSE) {
			    int sentRemote = NetUtils.AsInt(data, 3);
			    int sentRemoteR = NetUtils.AsInt(data, 7);
			    int receivedRemote = NetUtils.AsInt(data, 11);
			    int receivedRemoteR = NetUtils.AsInt(data, 15);
			    packetHandler.onRemoteStatsReturned(sentRemote, sentRemoteR, receivedRemote, receivedRemoteR);
		    }
		    else if(packetHandler != null) {
			    try {
				    packetHandler.onPacketReceived(data); //pass raw packet payload
			    }catch(Exception e) {
				    LogSystem.WriteError("[RUDPClient] An error occured while handling packet:");
				    LogSystem.WriteException(e);
			    }
			    /*byte[] packetData = new byte[data.length - 1];
			    System.arraycopy(data, 1, packetData, 0, packetData.length);
			    clientManager.handlePacket(packetData);*/
		    }
		
		    //LogSystem.WriteLine(); //debug purposes
	    }

	    private void sendPacketRaw(byte[] data){
		    if(state == ConnectionState.STATE_DISCONNECTED) return;
		    if(type == ClientType.SERVER_CHILD) server.sendPacket(data, remote);
		    else{
                
			    //DatagramPacket packet = new DatagramPacket(data, data.length, address, port);
			    try {
                    socket.Send(data, data.Length, remote);
				    //socket.send(packet);
			    } catch (Exception e) {LogSystem.WriteException(e);}
                
		    }
        }
    }
}
