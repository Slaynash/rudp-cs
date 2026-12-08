using rudpLib.enums;
using rudpLib.handlers;
using rudpLib.utils;
using System.Buffers;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace rudpLib.rudp;

public class RUDPClient
{
	private static class PingFormat
	{
		public const int TIME = 0;
		public const int LATENCY = 8;
	}

	internal static Type[] DefaultProtocolLayerStack = [
		// typeof(ChannelsProtocolLayerBase),
		typeof(ReliableProtocolLayerBase),
		// typeof(SecureProtocolLayerBase)
		// typeof(FragmentedProtocolLayerBase)
	];

    private readonly ClientType type = ClientType.NORMAL_CLIENT;
	private readonly RUDPServer server = null!;

	public IPEndPoint Remote { get; init; }

	internal long lastPacketReceiveTime;
	private long lastPingSentTime = 0;
	private long lastReceivedPingTime = 0;
	public ConnectionState state = ConnectionState.STATE_DISCONNECTED;
	private UdpClient? socket;
	public PacketHandler? PacketHandler { get; internal set; }
	private Type? packetHandlerClass;

	public int MaxPayloadSize { get; private set; }
	public int MaxHeaderSize { get; private set; }

	private Thread? receiveThread;
	private Thread? tickThread;

	private readonly Lock sendLock = new();
	
	internal int Sent { get; private set; } = 0;
	internal int Received { get; private set; } = 0;
	internal int Latency { get; private set; } = 0;

	private ProtocolLayerBase? rootProtocolLayer;

	public bool Connected => state == ConnectionState.STATE_CONNECTED;

	private readonly Lock ioLock = new();

	
	private readonly ArrayPool<byte> bufferPool = ArrayPool<byte>.Create(RUDPConstants.MTU, 10); // In the best of worlds we never use more than one
	internal byte[] RentPacketBuffer() => bufferPool.Rent(RUDPConstants.MTU);
	internal void ReturnPacketBuffer(byte[] buffer) => bufferPool.Return(buffer);


	/* Constructor */
	public RUDPClient(IPEndPoint remote)
	{
		this.Remote = remote;
	}

	internal RUDPClient(IPEndPoint remote, RUDPServer rudpServer, Type clientManager, Type[] protocolLayerStack)
	{
		this.Remote = remote;
		this.server = rudpServer;
		this.type = ClientType.SERVER_CHILD;
		this.Sent = 0;

		if (!typeof(PacketHandler).IsAssignableFrom(clientManager))
			throw new ArgumentException("Client handler doesn't inherit from PacketHandler.");
		if (clientManager.IsAbstract)
			throw new ArgumentException("Client handler is an abstract class");

		this.protocolLayerStackTypes = protocolLayerStack;
		if (protocolLayerStack.Length != 0)
		{
            this.rootProtocolLayer = (ProtocolLayerBase?)Activator.CreateInstance(protocolLayerStack[0], true) ?? throw new IOException("Unable to create protocol layer instance");
			this.rootProtocolLayer.SetupLayer(null, this, 0);
			MaxPayloadSize = GetMaxPayloadSize();
			MaxHeaderSize = GetMaxHeaderSize();
		}

		PacketHandler handler = (PacketHandler?)Activator.CreateInstance(clientManager, true) ?? throw new IOException("Unable to create packet handler instance");
		this.PacketHandler = handler;
		this.PacketHandler.Client = this;

		lastPacketReceiveTime = NetUtils.GetTimeMilliseconds();

		state = ConnectionState.STATE_CONNECTING;
	}

	/* Getter & Setters */

	public void SetPacketHandler<T>() where T : PacketHandler, new() => packetHandlerClass = typeof(T);

	public void SetProtocolLayerStack(Type[] stack)
	{
		foreach (Type t in stack)
		{
			if (!typeof(ProtocolLayerBase).IsAssignableFrom(t))
				throw new ArgumentException("All types in the stack must inherit from ProtocolLayerBase");

			if (t.IsAbstract || t.GetConstructor(Type.EmptyTypes) == null)
				throw new ArgumentException("All types in the stack must have a parameterless constructor");
		}
		protocolLayerStackTypes = stack;
		if (stack.Length != 0)
		{
			rootProtocolLayer = (ProtocolLayerBase?)Activator.CreateInstance(stack[0], true) ?? throw new IOException("Unable to create protocol layer instance");
			rootProtocolLayer.SetupLayer(null, this, 0);
			MaxPayloadSize = GetMaxPayloadSize();
			MaxHeaderSize = GetMaxHeaderSize();
		}
	}
	

	public void Connect()
	{
		LogSystem.WriteLine($"[RUDPClient] Connecting to UDP port {Remote.Port}...");
		if(state == ConnectionState.STATE_CONNECTED)     { LogSystem.WriteLine("[RUDPClient] Client already connected !"); return; }
		if(state == ConnectionState.STATE_CONNECTING)    { LogSystem.WriteLine("[RUDPClient] Client already connecting !"); return; }
		if(state == ConnectionState.STATE_DISCONNECTING) { LogSystem.WriteLine("[RUDPClient] Client currently disconnecting !"); return; }
	
		if (packetHandlerClass == null) throw new InvalidOperationException("Unable to connect without packet handler");
		PacketHandler = (PacketHandler)Activator.CreateInstance(packetHandlerClass, true)!;
		PacketHandler.Client = this;
		
		socket = new UdpClient(Remote.AddressFamily);
		socket.Client.SendTimeout = RUDPConstants.CLIENT_TIMEOUT_TIME_MILLISECONDS;
		socket.Client.ReceiveTimeout = RUDPConstants.CLIENT_TIMEOUT_TIME_MILLISECONDS;

		lastPacketReceiveTime = NetUtils.GetTimeMilliseconds();

		state = ConnectionState.STATE_CONNECTING;
		try
		{
			//Send handshake packet
			Span<byte> handshakePacket = stackalloc byte[9];
			handshakePacket[0] = (byte)RUDPConstants.PacketType.HANDSHAKE;
			BinaryPrimitives.WriteInt32LittleEndian(handshakePacket[1..], RUDPConstants.VERSION_MAJOR);
			BinaryPrimitives.WriteInt32LittleEndian(handshakePacket[5..], RUDPConstants.VERSION_MINOR);
			SendRaw(handshakePacket);

			//Receive handshake response packet
			byte[] data = null!;
			IPEndPoint packetRemote = default!;
			Receive(ref data, ref packetRemote);
			Span<byte> handshakeResponse = data;

			//Handle handshake response packet
			if (data.Length < 2 || data[0] != (byte)RUDPConstants.PacketType.HANDSHAKE)
			{
				state = ConnectionState.STATE_DISCONNECTED;
				throw new IOException("Failed to connect: Invalid handshake response");
			}
			else if (data[1] != (byte)HandshakeStatus.OK)
			{
				state = ConnectionState.STATE_DISCONNECTED;
				throw new IOException("Failed to connect: " + Encoding.UTF8.GetString(data[2..]));
			}
			else
			{
				state = ConnectionState.STATE_CONNECTED;
				InitReceiveThread();
				InitTickThread();

				receiveThread!.Start();
				tickThread!.Start();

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

		byte[] packet = new byte[1 + reasonByteCount];
		packet[0] = (byte)RUDPConstants.PacketType.DISCONNECT;
		Encoding.UTF8.GetBytes(reason, 0, reason.Length, packet, 1);
		SendRaw(packet.AsSpan());

		state = ConnectionState.STATE_DISCONNECTED;
		socket?.Close();
		if (type == ClientType.SERVER_CHILD)
			server?.Remove(this);

		PacketHandler?.OnDisconnectedByLocal(reason);
	}

	internal void SendRaw(ReadOnlySpan<byte> data)
	{
		if (state == ConnectionState.STATE_DISCONNECTED)
			return;
		
		if (type == ClientType.SERVER_CHILD)
			server.SendRaw(data, Remote);
		else
			socket!.Send(data, Remote);
	}

	/* Helper Methods */
	internal void Initialize()
	{
		if (PacketHandler == null)
			throw new InvalidOperationException("PacketHandler is not set"); // This is ran by the server and should not happen.
		
		state = ConnectionState.STATE_CONNECTED;
		PacketHandler.OnConnection();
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

	private void InitTickThread()
	{
        tickThread = new Thread(() =>
        {
            while (state == ConnectionState.STATE_CONNECTED)
            {
				TickPing();
				TickProtocolLayers();

				Thread.Sleep(1000 / 30); // Max 30tps
            }
        })
        {
            Name = "RUDPClient ping thread"
        };
    }

	private readonly byte[] pingBuffer = new byte[sizeof(byte) + sizeof(long) + sizeof(int)] { (byte)RUDPConstants.PacketType.PING, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	private void TickPing()
	{
		long currentTime = NetUtils.GetTimeMilliseconds();
		if (currentTime - lastPingSentTime > RUDPConstants.PING_INTERVAL)
		{
			lock (ioLock)
			{
				lastPingSentTime = currentTime;
				Span<byte> pingPacket = pingBuffer.AsSpan();
				BinaryPrimitives.WriteInt64LittleEndian(pingPacket[(1 + PingFormat.TIME)..], NetUtils.GetTimeMilliseconds());
				BinaryPrimitives.WriteInt32LittleEndian(pingPacket[(1 + PingFormat.LATENCY)..], Latency);
				// We may add some stats here later, we keep the time first to avoid breaking
				SendRaw(pingPacket);
			}
		}
	}

	internal void TickProtocolLayers()
	{
		lock (ioLock)
			rootProtocolLayer!.Tick();
	}

	internal void Disconnected(string reason)
	{
		state = ConnectionState.STATE_DISCONNECTED;
		PacketHandler?.OnDisconnectedByRemote(reason);
		if (type == ClientType.SERVER_CHILD) server.Remove(this);
	}

	/**
		* Handles received packet assuming server won't send any empty packets. (data.len != 0)
		* @param data Header and payload of received packet
		*/
	internal void HandlePacket(byte[] data)
	{
		if (state == ConnectionState.STATE_DISCONNECTING || state == ConnectionState.STATE_DISCONNECTED)
			return;

		if (data.Length < 1)
			throw new InvalidOperationException("Empty packet received");

		lastPacketReceiveTime = NetUtils.GetTimeMilliseconds(); // Assume packet received when handling started

		Received++;

		try
		{
			ProcessIncomingPacketInternal(data);
		}
		catch (Exception e)
		{
			LogSystem.WriteException(new Exception("Exception while processing incoming packet", e));
		}

		try
		{
			using Packet packet = Packet.AllocateIncoming(this, data);
			lock (ioLock)
				DispatchIncomingPacket(packet, rootProtocolLayer);
		}
		catch (Exception e)
		{
			LogSystem.WriteException(new Exception("Exception while processing incoming packet", e));
		}
	}

	private void ProcessIncomingPacketInternal(ReadOnlySpan<byte> data)
	{
		int packetId = data[0];
		ReadOnlySpan<byte> payload = data[1..];
		if (packetId == (byte)RUDPConstants.PacketType.PING)
		{
			if (type == ClientType.SERVER_CHILD)
			{
				Latency = BinaryPrimitives.ReadInt32LittleEndian(payload[8..]);
				SendRaw(data);
			}
			else
			{
				long pingTime = BinaryPrimitives.ReadInt64LittleEndian(payload);
				if (pingTime > lastReceivedPingTime)
				{
					lastReceivedPingTime = pingTime;
					Latency = (int) (NetUtils.GetTimeMilliseconds() - pingTime);
				}
			}
		}
		else if (packetId == (byte)RUDPConstants.PacketType.DISCONNECT)
		{
			if (type == ClientType.NORMAL_CLIENT)
				Disconnected(Encoding.UTF8.GetString(payload));
		}
	}

	private Type[] protocolLayerStackTypes = [];
	private readonly Stack<Packet> packetStack = [];
	public Packet GetCurrentPacket() => packetStack.Peek();
	
	internal Type GetChildProtocolLayerType(ProtocolLayerBase currentLayer)
	{
		int currentIndex = 0;
		while (currentLayer.parentLayer != null)
		{
			currentIndex++;
			currentLayer = currentLayer.parentLayer;
		}
		return protocolLayerStackTypes[currentIndex + 1];
	}

	private int GetMaxPayloadSize()
	{
		ProtocolLayerBase? currentLayer = rootProtocolLayer;

		int count = 0;
		ProtocolLayerBase? nextLayer;
		while ((nextLayer = currentLayer?.DefaultChildLayer) != null)
		{
			currentLayer = nextLayer;
			count++;
		}

		if (count != protocolLayerStackTypes.Length)
			throw new InvalidOperationException("Protocol layer stack is not fully accounted for in payload size calculation.");

		return currentLayer?.MaxPayloadMTUWorseCase ?? RUDPConstants.MTU;
	}

	private int GetMaxHeaderSize()
	{
		ProtocolLayerBase? currentLayer = rootProtocolLayer;
		int maxHeaderSize = 0;
		while (currentLayer != null)
		{
			maxHeaderSize += currentLayer.HeaderDataSize;
			currentLayer = currentLayer.DefaultChildLayer;
		}
		return maxHeaderSize;
	}

	internal int GetHeaderDataSize(byte[] packetRawData)
	{
		int size = 0;
		int depth = 0;
		ProtocolLayerBase? currentLayer = rootProtocolLayer;
		while (currentLayer != null)
		{
			if ((packetRawData[1] & (1 << depth)) != 0)
				size += currentLayer.HeaderDataSize;
			depth++;
			currentLayer = currentLayer.GetChildUnfilteredProtocolLayerFor(packetRawData[0]);
		}
		return size;
	}

	internal void DispatchIncomingPacket(Packet packet, ProtocolLayerBase? currentLayer)
	{
		ProtocolLayerBase? targetLayer = currentLayer != null
			? currentLayer?.GetChildUnfilteredProtocolLayerFor(packet.Id)
			: rootProtocolLayer;

		while (targetLayer != null)
		{
			if ((packet.LayerFlags & (1 << targetLayer.depth)) == 0)
				targetLayer = targetLayer.DefaultChildLayer;
			else
				break;
		}

		if (targetLayer != null)
		{
			packetStack.Push(packet);
			targetLayer.ProcessReceive(packet.Id, packet.PeekReadHeader(targetLayer.HeaderDataSize), packet.Payload);
			packetStack.Pop();
		}
		else
		{
			PacketHandler!.OnPacketReceived(packet.Id, packet.Payload);
		}
	}

	public void DispatchOutgoingPacket(Packet packet, ProtocolLayerBase? currentLayer)
	{
		ProtocolLayerBase? targetLayer;
		if (currentLayer == null)
		{
			if ((targetLayer = rootProtocolLayer) != null)
			{
				ProtocolLayerBase? nextLayer;
				while ((nextLayer = targetLayer.GetChildUnfilteredProtocolLayerFor(packet.Id)) != null)
					targetLayer = nextLayer;
			}
		}
		else
			targetLayer = currentLayer.parentLayer;

		while (targetLayer != null) // Iterate until we find a usable one
		{
			bool shouldUse = targetLayer.ShouldIncludeInPacket(packet) || (packet.LayerFlags & (1 << targetLayer.depth)) != 0;
			packet.LayerFlags |= (byte)(1 << targetLayer.depth);

			if (!shouldUse)
			{
				targetLayer = targetLayer.parentLayer;
				continue;
			}

			int headerSize = targetLayer.HeaderDataSize;
			lock (ioLock)
			{
				packetStack.Push(packet);
				targetLayer.ProcessSend(packet.PullWriteHeader(headerSize), packet.Payload);
				packetStack.Pop();
			}
			return;
		}

		SendPacket(packet);
	}

	private void SendPacket(Packet packet)
	{
		// In-place move
		if (packet.LayerHeaderPointer != 0)
			packet.Raw.AsSpan(0, RUDPConstants.ROOT_HEADER_SIZE).CopyTo(packet.Raw.AsSpan(packet.LayerHeaderPointer, RUDPConstants.ROOT_HEADER_SIZE));
		SendRaw(packet.Raw.AsSpan(packet.LayerHeaderPointer, RUDPConstants.ROOT_HEADER_SIZE + packet.UsedLayerHeaderSize + packet.PayloadPointer));
	}
}
