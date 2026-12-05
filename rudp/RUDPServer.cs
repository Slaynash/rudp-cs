using rudpLib.enums;
using rudpLib.handlers;
using rudpLib.utils;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Threading;

namespace rudpLib.rudp
{
    public class RUDPServer
    {
        //Packet format:
        //
        //data:							 type:	 	size:
        //packet type					[byte]		  1
        //sequence id					[short]	 	  2
        //payload						[byte[]]	<1200

        private int Port { get; init; }
        private UdpClient datagramSocket;

        private Thread serverThread;
        private Thread clientDropHandlerThread;

        public bool Running { get; private set; } = false;
        private bool stopping = false;
        private List<RUDPClient> clients = new List<RUDPClient>();

        private Type clientManager;

        private readonly Lock clientsLock = new();



        /* Constructor */
        public RUDPServer(int port)
        {
		    this.Port = port;
            //datagramSocket = new DatagramSocket(port);
            datagramSocket = new UdpClient(port);

            StartServerThread();

            InitClientDropHandler();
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

        /* Actions */
        public void Start()
        {
            if (Running) return;
            Running = true;

            serverThread.Start();
            clientDropHandlerThread.Start();

            LogSystem.WriteLine("[RUDPServer] Server started on UDP port " + Port);
        }

        public void Stop()
        {
            LogSystem.WriteLine("Stopping server...");
            lock (clientsLock)
            {
                stopping = true;
                foreach (RUDPClient client in clients)
                    client.Disconnect("Server shutting down");
            }
            int remainingClients = 0;

            LogSystem.WriteLine("Waiting for every clients to disconnect...");
            while (clients.Count != 0)
            {
                if (clients.Count != remainingClients)
                {
                    remainingClients = clients.Count;
                    LogSystem.WriteLine(remainingClients + " client remaining...");
                }
                Thread.Sleep(100);
            }

            LogSystem.WriteLine("Closing server...");
            Running = false;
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
                byte[] packet = new byte[Packet.HEADER_SIZE + reasonByteCount];
                packet[0] = RUDPConstants.PacketType.DISCONNECT_FROMSERVER;
                Encoding.UTF8.GetBytes(reason, 0, reason.Length, packet, Packet.HEADER_SIZE);
                clientToRemove.SendPacket(packet.AsSpan());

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
		    if (data[0] == RUDPConstants.PacketType.HANDSHAKE_START)
            {
			    //If client is valid, add it to the list and initialize it
			
			    if (stopping)
                {
                    string errorMessage = "Server closing";
                    Span<byte> errorPacket = stackalloc byte[1 + Encoding.UTF8.GetByteCount(errorMessage)];
                    errorPacket[0] = RUDPConstants.PacketType.HANDSHAKE_ERROR;
                    Encoding.UTF8.GetBytes(errorMessage, errorPacket[1..]);
				    SendPacket(errorPacket, remote);
                    return;
			    }
			    else if (NetUtils.AsInt(data, 1) == RUDPConstants.VERSION_MAJOR && NetUtils.AsInt(data, 5) == RUDPConstants.VERSION_MINOR)//version check
                {
                    Span<byte> packet = [RUDPConstants.PacketType.HANDSHAKE_OK];
                    SendPacket(packet, remote);
				
				    RUDPClient rudpclient = new RUDPClient(remote, this, clientManager);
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
				
                    string errorMessage = "Bad version !";
                    Span<byte> errorPacket = stackalloc byte[1 + Encoding.UTF8.GetByteCount(errorMessage)];
                    errorPacket[0] = RUDPConstants.PacketType.HANDSHAKE_ERROR;
                    Encoding.UTF8.GetBytes(errorMessage, errorPacket[1..]);
                    SendPacket(errorPacket, remote);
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
                        if (data[0] == RUDPConstants.PacketType.DISCONNECT_FROMCLIENT)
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
	
        [Obsolete]
	    internal void SendPacket(byte[] data, IPEndPoint endpoint)
        {
            datagramSocket.Send(data, data.Length, endpoint);
            /*
		    DatagramPacket packet = new DatagramPacket(data, data.length, address, port);
            packet.setData(data);
            try {
			    datagramSocket.send(packet);
		    } catch (IOException e) {LogSystem.WriteException(e);}
            */
	    }

        internal void SendPacket(ReadOnlySpan<byte> data, IPEndPoint endpoint)
        {
            datagramSocket.Send(data, endpoint);
        }
	
	    internal void Remove(RUDPClient client)
        {
		    lock (clientsLock)
			    clients.Remove(client);
	    }
	
	    private void StartServerThread()
        {
            serverThread = new Thread(() =>
            {
                while (Running)
                {
                    byte[] data = null!;
                    //DatagramPacket datagramPacket = new DatagramPacket(buffer, buffer.Length);

                    IPEndPoint remote = new(IPAddress.Any, Port);
                    try
                    {
                        //datagramSocket.receive(datagramPacket);
                        do
                        {
                            data = datagramSocket.Receive(ref remote);
                        }
                        while (!remote.Equals(remote));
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
	
	    private void InitClientDropHandler()
        {
            clientDropHandlerThread = new Thread(() =>
            {
                while (Running)
                {
                    lock (clients)
                    {
                        long maxMS = NetUtils.GetTimeMilliseconds() - RUDPConstants.CLIENT_TIMEOUT_TIME_MILLISECONDS;
                        int i = 0;
                        while (i < clients.Count)
                        {
                            RUDPClient client = clients[i];
                            if (client.lastPacketReceiveTime < maxMS)
                            {
                                client.Disconnected("Connection timed out");
                            }
                            else i++;
                        }
                    }
                    Thread.Sleep(250);
                }
            })
            {
                Name = "RUDPServer client drop handler"
            };
        }
    }
}
