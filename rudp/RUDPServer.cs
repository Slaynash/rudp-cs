using rudpLib.enums;
using rudpLib.handlers;
using rudpLib.utils;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace rudpLib.rudp
{
    public class RUDPServer
    {
        //Packet format:
        //
        //data:							 type:	 	size:
        //packet type					[byte]		  1
        //layers bitfield				[byte]	 	  1
        //layers headers				[variable]
        //payload						[variable]

        private readonly int port;
        private readonly UdpClient datagramSocket;

        private Thread serverThread = null!;
        private Thread tickThread = null!;

        public bool Running { get; private set; } = false;
        private bool stopping = false;
        private readonly List<RUDPClient> clients = [];

        private Type? clientManager;

        private readonly Lock clientsLock = new();

        private Type[] clientProtocolLayerStack = null!;
        
        private long lastReapTime = 0;



        /* Constructor */
        public RUDPServer(int port)
        {
		    this.port = port;
            datagramSocket = new UdpClient(AddressFamily.InterNetworkV6);
            datagramSocket.Client.DualMode = true;
            datagramSocket.Client.Bind(new IPEndPoint(IPAddress.IPv6Any, port));

            clientProtocolLayerStack = RUDPClient.DefaultProtocolLayerStack;

            SetupServerThread();

            InitTickThread();
        }

        public List<RUDPClient> GetConnectedClients()
        {
            lock (clientsLock) {
                return [.. clients];
            }
        }
        
        public RUDPClient? GetClient(IPEndPoint remote)
        {
            lock (clientsLock)
            {
                foreach (RUDPClient c in clients)
                {
                    if (c.Remote.Address.Equals(remote.Address) && c.Remote.Port == remote.Port)
                        return c;
                }
                return null;
            }
        }

        public void SetPacketHandler<T>() where T : PacketHandler, new() => clientManager = typeof(T);

        public void SetClientProtocolLayerStack(Type[] stack)
        {
            foreach (Type t in stack)
            {
                if (!typeof(ProtocolLayerBase).IsAssignableFrom(t))
                    throw new ArgumentException("All types in the stack must inherit from ProtocolLayerBase");

                if (t.IsAbstract || t.GetConstructor(Type.EmptyTypes) == null)
                    throw new ArgumentException("All types in the stack must have a parameterless constructor");
            }
            clientProtocolLayerStack = stack;
        }

        /* Actions */
        public void Start()
        {
            if (Running) return;
            
            if (clientManager == null)
                throw new InvalidOperationException("PacketHandler is not set");

            Running = true;

            serverThread.Start();
            tickThread.Start();

            LogSystem.WriteLine("[RUDPServer] Server started on UDP port " + port);
        }

        public void Stop()
        {
            LogSystem.WriteLine("Stopping server...");
            Running = false;
            lock (clientsLock)
            {
                stopping = true;
                foreach (RUDPClient client in clients)
                    client.Disconnect("Server shutting down");
            }
            datagramSocket.Close();
        }

        public void Kick(IPEndPoint remote) => Kick(remote, "Kicked from server");

        public void Kick(IPEndPoint remote, string reason)
        {
            lock (clientsLock)
            {
                RUDPClient? clientToRemove = null;
                foreach (RUDPClient client in clients)
                {
                    if (client.Remote.Address.Equals(remote.Address) && client.Remote.Port == remote.Port)
                    {
                        clientToRemove = client;
                        break;
                    }
                }

                if (clientToRemove == null)
                {
                    LogSystem.WriteLine("[RUDPServer] Failed to kick client: Client not found: " + remote);
                    return;
                }

                int reasonByteCount = Encoding.UTF8.GetByteCount(reason);
                byte[] packet = new byte[1 + reasonByteCount];
                Encoding.UTF8.GetBytes(reason, 0, reason.Length, packet, 1);
                clientToRemove.SendRaw(packet.AsSpan());

                clientToRemove.state = ConnectionState.STATE_DISCONNECTED;

                clients.Remove(clientToRemove);
            }
        }

        /* Helper Methods */
	    private void HandlePacket(byte[] data, IPEndPoint remote)
        {
		    //Check if packet is not empty
		    if (data.Length == 0)
            {
			    LogSystem.WriteLine("[RUDPServer] Empty packet received");
			    return;
		    }
		
		    //check if packet is an handshake packet
		    if (data[0] == (byte)RUDPConstants.PacketType.HANDSHAKE)
            {
			    //If client is valid, add it to the list and initialize it

                if (data.Length < 9)
                {
                    LogSystem.WriteLine("[RUDPServer] Invalid handshake packet length");
                    return;
                }
			
			    if (stopping)
                {
                    string errorMessage = "Server closing";
                    Span<byte> errorPacket = stackalloc byte[1 + Encoding.UTF8.GetByteCount(errorMessage)];
                    errorPacket[0] = (byte)RUDPConstants.PacketType.HANDSHAKE;
                    errorPacket[1] = (byte)HandshakeStatus.ERROR_CLOSING;
                    Encoding.UTF8.GetBytes(errorMessage, errorPacket[2..]);
				    SendRaw(errorPacket, remote);
                    return;
			    }
			    else if (BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan()[1..]) == RUDPConstants.VERSION_MAJOR && BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan()[5..]) == RUDPConstants.VERSION_MINOR)//version check
                {
                    Span<byte> packet = [(byte)RUDPConstants.PacketType.HANDSHAKE, (byte)HandshakeStatus.OK];
                    SendRaw(packet, remote);
				
				    RUDPClient rudpclient = new(remote, this, clientManager!, clientProtocolLayerStack!);
				    lock (clientsLock)
                    { 
					    clients.Add(rudpclient);
				    }

				    LogSystem.WriteLine("[RUDPServer] Added new client !");
				    LogSystem.WriteLine("[RUDPServer] Initializing client...");
				    new Thread(() => { rudpclient.Initialize(); }) { Name = "RUDP Client init thread" }.Start();
				    return;
				
			    }
			    else
                {
				    //Else send HANDSHAKE_ERROR "BAD_VERSION"
				
                    string errorMessage = "Bad Version";
                    Span<byte> errorPacket = stackalloc byte[1 + Encoding.UTF8.GetByteCount(errorMessage)];
                    errorPacket[0] = (byte)RUDPConstants.PacketType.HANDSHAKE;
                    errorPacket[1] = (byte)HandshakeStatus.ERROR_BAD_VERSION;
                    Encoding.UTF8.GetBytes(errorMessage, errorPacket[2..]);
                    SendRaw(errorPacket, remote);
                    return;
			    }
		    }
		
		    //handle packet in ClientRUDP
            RUDPClient? clientToHandle = null;
            RUDPClient? clientToRemove = null;
            lock (clientsLock)
            {
                foreach (RUDPClient client in clients)
                {
                    if (client.Remote.Address.Equals(remote.Address) && client.Remote.Port == remote.Port)
                    {
                        if (data[0] == (byte)RUDPConstants.PacketType.DISCONNECT)
                        {
                            client.Disconnected(Encoding.UTF8.GetString(data.AsSpan(3)));
                            clientToRemove = client;
                        }
                        else
                            clientToHandle = client;
                    
                        break;
                    }
                }
            }

            if (clientToRemove != null)
                lock (clientsLock)
                    clients.Remove(clientToRemove);
            
            try
            {
                clientToHandle?.HandlePacket(data);
            }
            catch (Exception e)
            {
                LogSystem.WriteErrorLine("[RUDPServer] An error occurred while handling a packet: ");
                LogSystem.WriteException(e);
            }
	    }

        internal void SendRaw(ReadOnlySpan<byte> data, IPEndPoint endpoint)
        {
            datagramSocket.Send(data, endpoint);
        }
	
	    internal void Remove(RUDPClient client)
        {
		    lock (clientsLock)
			    clients.Remove(client);
	    }
	
	    private void SetupServerThread()
        {
            serverThread = new Thread(() =>
            {
                while (Running)
                {
                    byte[] data = null!;
                    IPEndPoint remote = new(IPAddress.Any, port);
                    try
                    {
                        data = datagramSocket.Receive(ref remote);
                    }
                    catch (SocketException e)
                    {
                        if (Running)
                        {
                            LogSystem.WriteErrorLine("[RUDPServer] An error as occured while receiving a packet: ");
                            LogSystem.WriteException(e);
                        }
                        continue;
                    }
                    
                    if (!Running) break;

                    try
                    {
                        HandlePacket(data, remote);
                    }
                    catch (Exception e)
                    {
                        LogSystem.WriteErrorLine("[RUDPServer] An error occurred while handling a packet: ");
                        LogSystem.WriteException(e);
                    }
                }
            })
            {
                Name = "RUDPServer packets receiver"
            };

        }
	
	    private void InitTickThread()
        {
            tickThread = new Thread(() =>
            {
                while (Running)
                {
                    TickReaper();
                    TickClientsProtocolLayers();

                    Thread.Sleep(1000 / 30); // Max 30tps
                }
            })
            {
                Name = "RUDPServer client drop handler"
            };
        }

        private void TickReaper()
        {
            long currentTime = NetUtils.GetTimeMilliseconds();
            if (lastReapTime > currentTime - RUDPConstants.REAP_INTERVAL)
                return;
            lastReapTime = currentTime;

            try
            {
                long maxMS = NetUtils.GetTimeMilliseconds() - RUDPConstants.CLIENT_TIMEOUT_TIME_MILLISECONDS;
                for (int i = 0; i < clients.Count; i++)
                {
                    RUDPClient client = clients[i];
                    if (client.lastPacketReceiveTime < maxMS)
                    {
                        client.Disconnected("Connection timed out");
                        i--;
                    }
                }
            }
            catch (Exception e)
            {
                LogSystem.WriteErrorLine("[RUDPServer] An error occurred in TickReaper: ");
                LogSystem.WriteException(e);
            }
        }

        private void TickClientsProtocolLayers()
        {
            try
            {
                for (int i = 0; i < clients.Count; i++)
                {
                    RUDPClient client = clients[i];
                    client.TickProtocolLayers();
                }
            }
            catch (Exception e)
            {
                LogSystem.WriteErrorLine("[RUDPServer] An error occurred in TickClientsProtocolLayers: ");
                LogSystem.WriteException(e);
            }
        }
    }
}
