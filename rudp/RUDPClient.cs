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

    private readonly ClientType type = ClientType.NORMAL_CLIENT;
	private readonly RUDPServer server = null!;

	internal IPEndPoint Remote { get; init; }
	//internal int port;

	internal long lastPacketReceiveTime;
	public ConnectionState state = ConnectionState.STATE_DISCONNECTED;
	private UdpClient? socket;
	private PacketHandler? packetHandler;
	private Type? packetHandlerClass;

	private Thread? reliableThread;
	private Thread? receiveThread;
	private Thread? pingThread;

	private readonly Lock sendLock = new();

	private Dictionary<short, long> packetsReceived = [];
	private List<ReliablePacket> packetsSent = [];
	internal int Latency { get; private set; } = 0;

	internal short sequenceReliable = 0;

	internal short lastPingSeq = 0;

	internal int Sent { get; private set; } = 0;
	internal int SentReliable { get; private set; } = 0;
	internal int Received { get; private set; } = 0;
	internal int ReceivedReliable { get; private set; } = 0;

	public bool Connected => state == ConnectionState.STATE_CONNECTED;

	/* Constructor */
	public RUDPClient(IPEndPoint remote)
	{
		this.Remote = remote;
	}

	internal RUDPClient(IPEndPoint remote, RUDPServer rudpServer, Type clientManager)
	{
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

	private short GetReliablePacketSequence() => sequenceReliable++;
	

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
			SendRaw_Internal(handshakePacket);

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

				reliableThread!.Start();
				receiveThread!.Start();
				pingThread!.Start();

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
		
		packet[0] = RUDPConstants.PacketType.DISCONNECT;
		SendRaw_Internal(packet.AsSpan());

		if (type == ClientType.SERVER_CHILD)
		{
			state = ConnectionState.STATE_DISCONNECTING;
		}
		else if (type == ClientType.NORMAL_CLIENT)
		{
			state = ConnectionState.STATE_DISCONNECTED;
			socket?.Close();
		}

		packetHandler?.OnDisconnectedByLocal(reason);
	}

	public void Send(Span<byte> payloadWithHeader)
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
			SendRaw_Internal(payloadWithHeader);
		}
		else
		{
			payloadWithHeader[2] = packetType; // In-place shift the packet type to the correct position for unreliable packets
			SendRaw_Internal(payloadWithHeader[2..]);
		}
	}

	private void SendRaw_Internal(ReadOnlySpan<byte> data)
	{
		if (state == ConnectionState.STATE_DISCONNECTED)
			return;
		
		if (type == ClientType.SERVER_CHILD)
			server.Send(data, Remote);
		else
			socket!.Send(data, Remote);
	}

	/* Helper Methods */
	internal void Initialize()
	{
		if (packetHandler == null)
			throw new InvalidOperationException("PacketHandler is not set"); // This is ran by the server and should not happen.
		InitRelyThread();
		reliableThread!.Start();
		state = ConnectionState.STATE_CONNECTED;
		packetHandler.OnConnection();
	}

	private void Receive(ref byte[] data, ref IPEndPoint remote)
	{
		do
		{
			data = socket!.Receive(ref remote);
		}
		while (!remote.Equals(Remote));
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
					
					IPEndPoint packetIP = null!;
					Receive(ref data, ref packetIP);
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
			pingPacket[0] = RUDPConstants.PacketType.PING;
            while (state == ConnectionState.STATE_CONNECTED)
            {
                BinaryPrimitives.WriteInt64LittleEndian(pingPacket[1..], NetUtils.GetTimeMilliseconds());
				// We may add some stats here later, we keep the time first to avoid breaking
                SendRaw_Internal(pingPacket);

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
                            SendRaw_Internal(rpacket.data.AsSpan());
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
            if (type == ClientType.SERVER_CHILD) server.Remove(this);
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
		if((state == ConnectionState.STATE_DISCONNECTING || state == ConnectionState.STATE_DISCONNECTED) && data[0] != RUDPConstants.PacketType.ACK) return;
		//LogSystem.WriteLine("Received Packet: " + NetUtils.asHexString(data)); //Debug received packet

		lastPacketReceiveTime = NetUtils.GetTimeMilliseconds(); //Assume packet received when handling started

		//Counter
		if (RUDPConstants.IsPacketReliable(data[0]))
		{
			//Send rely packet
			Span<byte> ackPacket = [RUDPConstants.PacketType.ACK, data[1], data[2]];
            SendRaw_Internal(ackPacket);

			//save to received packet list
			short seq = BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]);
			long currentTime = NetUtils.GetTimeMilliseconds();
			long packetOverTime = currentTime + RUDPConstants.PACKET_STORE_TIME_MILLISECONDS;
			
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
			packetsReceived[seq] = packetOverTime;

			ReceivedReliable++;
		}
		else
			Received++;

		if (data[0] == RUDPConstants.PacketType.ACK)
		{
			lock (sendLock)
			{
				for (int i = 0; i < packetsSent.Count; i++)
				{
					if (packetsSent[i].seq == BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[3..]))
					{
						packetsSent.RemoveAt(i);
						return;
					}
				}
				if (state == ConnectionState.STATE_DISCONNECTING && packetsSent.Count == 0) {
					state = ConnectionState.STATE_DISCONNECTED;
					server.Remove(this);
				}
			}
		}
		else if (data[0] == RUDPConstants.PacketType.PING)
		{
			if (type == ClientType.SERVER_CHILD)
			{
				short seq = BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]);
				if (NetUtils.SequenceGreaterThan(seq, lastPingSeq))
				{
					lastPingSeq = seq;
					SendRaw_Internal(data); //sending time received (long) // ping packet format: [IN:] CMD_PING_REPONSE seqId sendMilliseconds
				}
			}
			else
			{
				short seq = BinaryPrimitives.ReadInt16LittleEndian(data.AsSpan()[1..]);
				if (NetUtils.SequenceGreaterThan(seq, lastPingSeq))
				{
					lastPingSeq = seq;
					Latency = (int) (NetUtils.GetTimeMilliseconds() - BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan()[3..]));
				}
			}
		}
		else if (data[0] == RUDPConstants.PacketType.DISCONNECT)
		{
			if (type == ClientType.NORMAL_CLIENT)
				Disconnected(Encoding.UTF8.GetString(data, Packet.HEADER_SIZE, data.Length - Packet.HEADER_SIZE));
		}
		else if (packetHandler != null)
		{
			try
			{
				if (RUDPConstants.IsPacketReliable(data[0]))
					((OrderedPacketHandler)packetHandler).OnReliablePacketReceived(data);
				else
					packetHandler.OnPacketReceived(data); //pass raw packet payload
			}
			catch(Exception e)
			{
				LogSystem.WriteError("[RUDPClient] An error occured while handling packet:");
				LogSystem.WriteException(e);
			}
		}
	}
}
