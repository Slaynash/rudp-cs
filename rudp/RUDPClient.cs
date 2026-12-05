using rudpLib.enums;
using rudpLib.handlers;
using rudpLib.utils;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace rudpLib.rudp;

public class RUDPClient
{
	private class ReliablePacket(short seq, long dateMS, byte[] data, int currentLatency)
    {
		internal long dateMS = dateMS;
		internal long minDateMS = dateMS + (currentLatency * 2);
		internal byte[] data = data;
		internal short seq = seq;
    }

    private ClientType type = ClientType.NORMAL_CLIENT;
	private RUDPServer server;

	internal IPEndPoint Remote { get; private set; }
	//internal int port;

	internal long lastPacketReceiveTime;
	public ConnectionState state = ConnectionState.STATE_DISCONNECTED;
	private UdpClient socket;
	private PacketHandler packetHandler;
	private Type packetHandlerClass;

	private Thread reliableThread;
	private Thread receiveThread;
	private Thread pingThread;

	private readonly Lock sendLock = new();

	private Dictionary<short, long> packetsReceived = [];
	private List<ReliablePacket> packetsSent = [];
	internal int Latency { get; private set; } = 0;
	private RUDPClient instance;

	internal short sequenceReliable = 0;
	internal short sequenceUnreliable = 0;

	internal short lastPingSeq = 0;

	internal int Sent { get; private set; } = 0;
	internal int SentReliable { get; private set; } = 0;
	internal int Received { get; private set; } = 0;
	internal int ReceivedReliable { get; private set; } = 0;

	public bool Connected => state == ConnectionState.STATE_CONNECTED;

	/* Constructor */
	public RUDPClient(IPEndPoint remote)
	{
		instance = this;
		this.Remote = remote;
	}

	internal RUDPClient(IPEndPoint remote, RUDPServer rudpServer, Type clientManager)
	{
		this.instance = this;
		this.Remote = remote;
		this.server = rudpServer;
		this.type = ClientType.SERVER_CHILD;
		this.SentReliable = 0;
		this.Sent = 0;

		if (!typeof(PacketHandler).IsAssignableFrom(clientManager))
			throw new ArgumentException("Client handler doesn't inherit from PacketHandler.");
		if (clientManager.IsAbstract)
			throw new ArgumentException("Client handler is an abstract class");

		PacketHandler handler = (PacketHandler?)Activator.CreateInstance(clientManager, true) ?? throw new IOException("Unable to create packet handler instance");
		this.packetHandler = handler;
		this.packetHandler.rudp = this;

		lastPacketReceiveTime = NetUtils.GetTimeMilliseconds();

		state = ConnectionState.STATE_CONNECTING;
	}

	/* Getter & Setters */

	public void SetPacketHandler<T>() where T : PacketHandler, new() => packetHandlerClass = typeof(T);

	private short GetReliablePacketSequence()
	{
		short prev = sequenceReliable;
		sequenceReliable = unchecked((short)(sequenceReliable + 1));
		return prev;
	}

	private short GetUnreliablePacketSequence()
	{
		short prev = sequenceUnreliable;
		sequenceUnreliable = unchecked((short)(sequenceUnreliable + 1));
		return prev;
	}
	

	public void Connect()
	{
		LogSystem.WriteLine($"[RUDPClient] Connecting to UDP port {Remote.Port}...");
		if(state == ConnectionState.STATE_CONNECTED)     { LogSystem.WriteLine("[RUDPClient] Client already connected !"); return; }
		if(state == ConnectionState.STATE_CONNECTING)    { LogSystem.WriteLine("[RUDPClient] Client already connecting !"); return; }
		if(state == ConnectionState.STATE_DISCONNECTING) { LogSystem.WriteLine("[RUDPClient] Client currently disconnecting !"); return; }
	
		if (packetHandlerClass == null) throw new InvalidOperationException("Unable to connect without packet handler");
		packetHandler = (PacketHandler)Activator.CreateInstance(packetHandlerClass, true)!;
		packetHandler.rudp = this;
		
		socket = new UdpClient(Remote.AddressFamily);
		//socket.Client.SetSocketOption(SocketOptionLevel.IPv6, SocketOptionName.IPv6Only, false);
		socket.Client.SendTimeout = RUDPConstants.CLIENT_TIMEOUT_TIME;
		socket.Client.ReceiveTimeout = RUDPConstants.CLIENT_TIMEOUT_TIME;

		lastPacketReceiveTime = NetUtils.GetTimeMilliseconds();

		state = ConnectionState.STATE_CONNECTING;
		try
		{
			//Send handshake packet
			Span<byte> handshakePacket = stackalloc byte[9];
			handshakePacket[0] = RUDPConstants.PacketType.HANDSHAKE_START;
			BinaryPrimitives.WriteInt32LittleEndian(handshakePacket[1..], RUDPConstants.VERSION_MAJOR);
			BinaryPrimitives.WriteInt32LittleEndian(handshakePacket[5..], RUDPConstants.VERSION_MINOR);
			SendPacketRaw(handshakePacket);

			//Receive handshake response packet
			byte[] data;
			//DatagramPacket datagramPacket = new DatagramPacket(buffer, buffer.Length, address, port);
			IPEndPoint packetRemote = default!;
			do
			{
				data = socket.Receive(ref packetRemote);
			}
			while (!packetRemote.Equals(Remote));

			//Handle handshake response packet
			if(data[0] != RUDPConstants.PacketType.HANDSHAKE_OK)
			{
				state = ConnectionState.STATE_DISCONNECTED;
				byte[] dataText = new byte[data.Length - 1];
				Array.Copy(data, 1, dataText, 0, dataText.Length);
				throw new IOException("Unable to connect: "+ Encoding.UTF8.GetString(dataText));

			}
			else
			{
				state = ConnectionState.STATE_CONNECTED;
				InitReceiveThread();
				InitPingThread();
				InitRelyThread();

				reliableThread.Start();
				receiveThread.Start();
				pingThread.Start();

				LogSystem.WriteLine("Connected !");
			}
		}
		catch (Exception)
		{
			state = ConnectionState.STATE_DISCONNECTED;
			throw;
		}
	}

	public void Disconnect() => Disconnect("Disconnected Manually");
	public void Disconnect(string reason)
	{
		if (state == ConnectionState.STATE_DISCONNECTED || state == ConnectionState.STATE_DISCONNECTING)
			return;
		
		int reasonByteCount = Encoding.UTF8.GetByteCount(reason);

		byte[] packet = new byte[Packet.HEADER_SIZE + reasonByteCount];
		Encoding.UTF8.GetBytes(reason, 0, reason.Length, packet, Packet.HEADER_SIZE);
		
		if (type == ClientType.SERVER_CHILD)
		{
			packet[0] = RUDPConstants.PacketType.DISCONNECT_FROMSERVER;
			SendPacketRaw(packet.AsSpan());
			state = ConnectionState.STATE_DISCONNECTING;
		}
		else if (type == ClientType.NORMAL_CLIENT)
		{
			packet[0] = RUDPConstants.PacketType.DISCONNECT_FROMCLIENT;
			SendPacketRaw(packet.AsSpan());
			state = ConnectionState.STATE_DISCONNECTED;
			socket.Close();
		}

		packetHandler?.OnDisconnectedByLocal(reason);
	}

	public void SendReliablePacket(byte[] data) => SendPacket(RUDPConstants.PacketType.RELIABLE, data);

	[Obsolete("Use SendPacket(ReadOnlySpan<byte> payloadWithHeader) instead to avoid memory allocations")]
	public void SendPacket(byte packetType, byte[] data)
	{
		if (state == ConnectionState.STATE_DISCONNECTED)
			return;
		
		byte[] packet = new byte[data.Length + Packet.HEADER_SIZE];
		long timeMS = NetUtils.GetTimeMilliseconds();
		short seq = GetReliablePacketSequence();

		//byte[] dp = new byte[8];
		//BytesUtils.WriteBytes(dp, 0, timeNS);
		//LogSystem.WriteLine("[RUDPClient] reliable packet sent "+toStringRepresentation(dp)+" - "+timeNS);

		packet[0] = packetType;
		BinaryPrimitives.WriteInt16LittleEndian(packet.AsSpan()[1..], seq);
		Array.Copy(data, 0, packet, 3, data.Length);
		if(type == ClientType.SERVER_CHILD)
			server.SendPacket(packet, Remote);
		else
		{
			try
			{
				socket.Send(packet, packet.Length, Remote);
			}
			catch (Exception e)
			{
				LogSystem.WriteException(e);
				return;
			}
		}
		
		lock (sendLock)
			packetsSent.Add(new ReliablePacket(seq, timeMS, packet, Latency));
		SentReliable++;
	}

	public void SendPacket(Span<byte> payloadWithHeader)
	{
		if (state == ConnectionState.STATE_DISCONNECTED)
			return;

		byte packetType = payloadWithHeader[0];
		bool isReliable = RUDPConstants.IsPacketReliable(packetType);

		if (isReliable)
		{
			short seq = GetReliablePacketSequence();
			long timeMS = NetUtils.GetTimeMilliseconds();
			BinaryPrimitives.WriteInt16LittleEndian(payloadWithHeader[1..], seq);
			lock (sendLock)
				packetsSent.Add(new ReliablePacket(seq, timeMS, payloadWithHeader.ToArray(), Latency));
			SentReliable++;
			SendPacketRaw(payloadWithHeader);
		}
		else
		{
			payloadWithHeader[2] = packetType; // In-place shift the packet type to the correct position for unreliable packets
			SendPacketRaw(payloadWithHeader[2..]);
		}
	}

	[Obsolete("Use SendPacket(ReadOnlySpan<byte> payload) to avoid memory allocation")]
	public void SendPacket(byte[] data) => SendPacket(RUDPConstants.PacketType.UNRELIABLE, data);

	private void SendPacketRaw(ReadOnlySpan<byte> data)
	{
		if (state == ConnectionState.STATE_DISCONNECTED)
			return;
		
		if (type == ClientType.SERVER_CHILD)
			server.SendPacket(data, Remote);
		else
		{
			try
			{
				socket.Send(data, Remote);
			}
			catch (Exception e)
			{
				LogSystem.WriteException(e);
			}
		}
	}

	[Obsolete("Use SendPacketRaw(ReadOnlySpan<byte>) instead")]
	private void SendPacketRaw(byte[] data) => SendPacketRaw(data.AsSpan());

	public void RequestRemoteStats()
	{
		Span<byte> packet = [RUDPConstants.PacketType.PACKETSSTATS_REQUEST];
        SendPacketRaw(packet);
	}

	/* Helper Methods */
	internal void Initialize()
	{
		InitRelyThread();
		reliableThread.Start();
		state = ConnectionState.STATE_CONNECTED;
		packetHandler.OnConnection();
	}

	private void InitReceiveThread()
	{
        receiveThread = new Thread(() =>
        {
            while (state == ConnectionState.STATE_CONNECTED)
            {
                byte[] data = null!;
                //DatagramPacket packet = new DatagramPacket(buffer, buffer.Length);

                try
                {
					IPEndPoint packetIP = default!;
					do
					{
						data = socket.Receive(ref packetIP);
					} while (!packetIP.Equals(Remote));
                }
                catch (SocketException)
                {
                    state = ConnectionState.STATE_DISCONNECTED;
                    Disconnected("Connection timed out");
                    return;
                }
                catch (IOException e)
                {
                    if (state == ConnectionState.STATE_DISCONNECTED) return;
                    LogSystem.WriteErrorLine("[RUDPClient] An error as occured while receiving a packet: ");
                    LogSystem.WriteException(e);
                    return;
                }

                try
                {
                    HandlePacket(data);
                }
                catch (Exception e)
                {
                    LogSystem.WriteError("[RUDPClient] An error occured while handling packet:");
                    LogSystem.WriteException(e);
                }
            }
        })
        {
            Name = "RUDPClient receive thread"
        };
    }

	private void InitPingThread() {
        pingThread = new Thread(() =>
        {
			Span<byte> pingPacket = stackalloc byte[9];
			pingPacket[0] = RUDPConstants.PacketType.PING_REQUEST;
            while (state == ConnectionState.STATE_CONNECTED)
            {
                BinaryPrimitives.WriteInt64LittleEndian(pingPacket[1..], NetUtils.GetTimeMilliseconds());
                SendPacketRaw(pingPacket);

                Thread.Sleep(RUDPConstants.PING_INTERVAL);
            }
        })
        {
            Name = "RUDPClient ping thread"
        };
    }

	private void InitRelyThread()
	{
        reliableThread = new Thread(() =>
        {
            while (state == ConnectionState.STATE_CONNECTING || state == ConnectionState.STATE_CONNECTED || (state == ConnectionState.STATE_DISCONNECTING && packetsSent.Count != 0))
            {
                lock (sendLock)
                {
                    long currentMS = NetUtils.GetTimeMilliseconds();
                    long minMS = currentMS + (Latency * 2);
                    for (int i = 0; i < packetsSent.Count; i++)
                    {
                        ReliablePacket rpacket = packetsSent[i];

                        //byte[] dp = new byte[8];
                        //BytesUtils.WriteBytes(dp, 0, rpacket.dateNS);

                        if (rpacket.dateMS + RUDPConstants.PACKET_TIMEOUT_TIME_MILLISECONDS < currentMS)
                        {
                            LogSystem.WriteLine("[RUDPClient] Packet " + rpacket.seq + " dropped");
                            packetsSent.RemoveAt(i);
                            continue;
                        }
                        if (rpacket.minDateMS < currentMS)
                        {
                            rpacket.minDateMS = minMS;
                            SendPacketRaw(rpacket.data.AsSpan());
                            //LogSystem.WriteLine("[RUDPClient] Sending reliable packet again "+rpacket.dateNS/*toStringRepresentation(dp)*/);
                        }
                    }
                }

                if (state == ConnectionState.STATE_DISCONNECTING && packetsSent.Count == 0)
                {
                    state = ConnectionState.STATE_DISCONNECTED;
                    server.Remove(this);
                    return;
                }
                Thread.Sleep(20);
            }
            state = ConnectionState.STATE_DISCONNECTED;
            if (type == ClientType.SERVER_CHILD) server.Remove(instance);
        })
        {
            Name = "RUDPClient rely thread"
        };
    }

	internal void Disconnected(string reason)
	{
		state = ConnectionState.STATE_DISCONNECTED;
		packetHandler?.OnDisconnectedByRemote(reason);
		if (type == ClientType.SERVER_CHILD) server.Remove(this);
	}

	/**
		* Handles received packet assuming server won't send any empty packets. (data.len != 0)
		* @param data Header and payload of received packet
		*/
	internal void HandlePacket(byte[] data)
	{
		if((state == ConnectionState.STATE_DISCONNECTING || state == ConnectionState.STATE_DISCONNECTED) && data[0] != RUDPConstants.PacketType.RELY) return;
		//LogSystem.WriteLine("Received Packet: " + NetUtils.asHexString(data)); //Debug received packet

		lastPacketReceiveTime = NetUtils.GetTimeMilliseconds(); //Assume packet received when handling started

		//Counter
		if (RUDPConstants.IsPacketReliable(data[0]))
		{

			//LogSystem.WriteLine("RELIABLE");

			//Send rely packet
			Span<byte> ackPacket = [RUDPConstants.PacketType.RELY, data[1], data[2]];
            SendPacketRaw(ackPacket);

			//save to received packet list
			short seq = BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]);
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
				if (storedSeq.Value < currentTime)
					packetsReceived.Remove(storedSeq.Key); //XXX use another thread ?
			}
		}
		else Received++;

		if (data[0] == RUDPConstants.PacketType.RELY)
		{

			//byte[] dp = new byte[] {data[2], data[3], data[4], data[5], data[6], data[7], data[8], data[9]};

			//LogSystem.WriteLine("RELY RECEIVED "+toStringRepresentation(dp)+" - "+BytesUtils.toLong(data, 2));
			lock (sendLock)
			{
				for (int i = 0; i < packetsSent.Count; i++)
				{
					if (packetsSent[i].seq == BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[3..]))
					{
						packetsSent.RemoveAt(i);
						//LogSystem.WriteLine("FOUND AND REMOVED FROM LIST");
						return;
					}
				}
				if (state == ConnectionState.STATE_DISCONNECTING && packetsSent.Count == 0) {
					state = ConnectionState.STATE_DISCONNECTED;
					server.Remove(this);
				}
			}
			return;
		}
		else if (data[0] == RUDPConstants.PacketType.PING_REQUEST)
		{
			short seq = BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]);
			if (NetUtils.SequenceGreaterThan(seq, lastPingSeq))
			{
				lastPingSeq = seq;
				// byte[] l = new byte[]{data[3], data[4], data[5], data[6], data[7], data[8], data[9], data[10]};
				Span<byte> ackPacket = stackalloc byte[9];
				ackPacket[0] = RUDPConstants.PacketType.PING_RESPONSE;
				data.AsSpan(3, 8).CopyTo(ackPacket[1..]);
				SendPacketRaw(ackPacket); //sending time received (long) // ping packet format: [IN:] CMD_PING_REPONSE seqId sendMilliseconds
			}
			return;
		}
		else if (data[0] == RUDPConstants.PacketType.PING_RESPONSE)
		{
			short seq = BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]);
			if(NetUtils.SequenceGreaterThan(seq, lastPingSeq))
			{
				lastPingSeq = seq;
				Latency = (int) (NetUtils.GetTimeMilliseconds() - BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan()[3..]));
			}
			//LogSystem.WriteLine("latency: "+latency+"ms");
			return;
		}
		else if (data[0] == RUDPConstants.PacketType.DISCONNECT_FROMSERVER)
		{
			Disconnected(Encoding.UTF8.GetString(data, Packet.HEADER_SIZE, data.Length - Packet.HEADER_SIZE));
			return;
		}
		else if (data[0] == RUDPConstants.PacketType.RELIABLE)
		{
			//handle reliable packet
			if(packetHandler != null)
			{
				try
				{
					packetHandler.OnReliablePacketReceived(data); //pass raw packet payload
				}
				catch(Exception e)
				{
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
		else if (data[0] == RUDPConstants.PacketType.PACKETSSTATS_REQUEST)
		{
			Span<byte> packet = stackalloc byte[18];
			packet[0] = RUDPConstants.PacketType.PACKETSSTATS_RESPONSE;
			BinaryPrimitives.WriteInt32LittleEndian(packet[1..], Sent + 1); // Add one to count the current packet
			BinaryPrimitives.WriteInt32LittleEndian(packet[5..], SentReliable);
			BinaryPrimitives.WriteInt32LittleEndian(packet[9..], Received);
			BinaryPrimitives.WriteInt32LittleEndian(packet[13..], ReceivedReliable);
			SendPacketRaw(packet);
		}
		else if (data[0] == RUDPConstants.PacketType.PACKETSSTATS_RESPONSE)
		{
			int sentRemote      = BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan()[3..]);
			int sentRemoteR     = BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan()[7..]);
			int receivedRemote  = BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan()[11..]);
			int receivedRemoteR = BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan()[15..]);
			packetHandler.OnRemoteStatsReturned(sentRemote, sentRemoteR, receivedRemote, receivedRemoteR);
		}
		else if (packetHandler != null)
		{
			try
			{
				packetHandler.OnPacketReceived(data); //pass raw packet payload
			}
			catch(Exception e)
			{
				LogSystem.WriteError("[RUDPClient] An error occured while handling packet:");
				LogSystem.WriteException(e);
			}
			/*byte[] packetData = new byte[data.length - 1];
			System.arraycopy(data, 1, packetData, 0, packetData.length);
			clientManager.handlePacket(packetData);*/
		}
	
		//LogSystem.WriteLine(); //debug purposes
	}
}
