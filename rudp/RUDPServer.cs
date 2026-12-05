using rudpLib.enums;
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
        //payload						[byte[]]	<4094

        private int port;
        private UdpClient datagramSocket;

        private Thread serverThread;
        private Thread clientDropHandlerThread;

        private bool running = false;
        private bool stopping = false;
        private List<RUDPClient> clients = new List<RUDPClient>();

        private Type clientManager;



        /* Constructor */
        public RUDPServer(int port)
        {
		    this.port = port;
            //datagramSocket = new DatagramSocket(port);
            datagramSocket = new UdpClient(port);

            startServerThread();

            initClientDropHandler();
        }

        /* Getter And Setters */
        public int GetPort()
        {
            return port;
        }

        public bool IsRunning()
        {
            return running;
        }

        public List<RUDPClient> GetConnectedClients()
        {
            lock(clients) {
                return new List<RUDPClient>(clients);
            }
        }
        /*
        public RUDPClient GetClient(String host, int port)
        {
            return GetClient(NetUtils.GetInternetAdress(host), port);
        }
        */
        public RUDPClient GetClient(IPEndPoint remote)
        {
            foreach (RUDPClient c in clients)
            {
                if (c.getRemote().Address.Equals(remote.Address) && c.getRemote().Port == remote.Port)
                {
                    return c;
                }
            }
            return null;
        }

        public void SetPacketHandler(Type clientManager)
        {
            if (clientManager.IsAbstract)
            { //Class should not be abstract!
                throw new ArgumentException("Given handler class cannot be an abstract class!");
            }

            this.clientManager = clientManager;
        }

        /* Actions */
        public void Start()
        {
            if (running) return;
            running = true;

            serverThread.Start();
            clientDropHandlerThread.Start();

            LogSystem.WriteLine("[RUDPServer] Server started on UDP port " + port);
        }

        public void Stop()
        {
            LogSystem.WriteLine("Stopping server...");
            lock(clients){
                stopping = true;
                foreach (RUDPClient client in clients)
                {
                    client.disconnect("Server shutting down");
                }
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
            running = false;
            datagramSocket.Close();
        }

        public void Kick(IPEndPoint remote)
        {
            Kick(remote, "Kicked from server");
        }

        public void Kick(IPEndPoint remote, String reason)
        {
            lock(clients){
                RUDPClient clientToRemove = null;
                foreach (RUDPClient client in clients)
                {
                    if (client.getRemote().Address.Equals(remote.Address) && client.getRemote().Port == remote.Port)
                    {
                        clientToRemove = client;
                        break;
                    }
                }

                byte[] reasonB = Encoding.UTF8.GetBytes(reason);
                clientToRemove.sendPacket(RUDPConstants.PacketType.DISCONNECT_FROMSERVER, reasonB);
                clientToRemove.state = ConnectionState.STATE_DISCONNECTED;

                clients.Remove(clientToRemove);
            }
        }

        /* Helper Methods */
	    private void handlePacket(byte[] data, IPEndPoint remote){
		    //Check if packet is not empty
		    if(data.Length == 0){
			    LogSystem.WriteLine("[RUDPServer] Empty packet received");
			    return;
		    }
		
		    //check if packet is an handshake packet
		    if(data[0] == RUDPConstants.PacketType.HANDSHAKE_START){
			    //If client is valid, add it to the list and initialize it
			
			    if(stopping) {
				    byte[] error = Encoding.UTF8.GetBytes("Server closing");
				    byte[] reponse = new byte[error.Length+1];
				    reponse[0] = RUDPConstants.PacketType.HANDSHAKE_ERROR;
				    Array.Copy(error, 0, reponse, 1, error.Length);
				    sendPacket(reponse, remote);
			    }
			    else if(NetUtils.AsInt(data, 1) == RUDPConstants.VERSION_MAJOR && NetUtils.AsInt(data, 5) == RUDPConstants.VERSION_MINOR){//version check
				
				    sendPacket(new byte[]{RUDPConstants.PacketType.HANDSHAKE_OK}, remote);
				
				    RUDPClient rudpclient = new RUDPClient(remote, this, clientManager);
				    lock(clients) { 
					    clients.Add(rudpclient);
				    }
				    LogSystem.WriteLine("[RUDPServer] Added new client !");
				    LogSystem.WriteLine("[RUDPServer] Initializing client...");
				    new Thread(() => { rudpclient.initialize(); }) { Name = "RUDP Client init thread" }.Start();
				    return;
				
			    }
			    else {
				    //Else send HANDSHAKE_ERROR "BAD_VERSION"
				
				    byte[] error = Encoding.UTF8.GetBytes("Bad version !");
				    byte[] reponse = new byte[error.Length+1];
				    reponse[0] = RUDPConstants.PacketType.HANDSHAKE_ERROR;
				    Array.Copy(error, 0, reponse, 1, error.Length);
				    sendPacket(reponse, remote);
				
			    }
		    }
		
		    //handle packet in ClientRUDP
		    RUDPClient clientToRemove = null;
		    foreach(RUDPClient client in clients) {
			    if(client.getRemote().Address.Equals(remote.Address) && client.getRemote().Port == remote.Port)
                {
				
				    if(data[0] == RUDPConstants.PacketType.DISCONNECT_FROMCLIENT){
					    byte[] reason = new byte[data.Length - 3];
					    Array.Copy(data, 3, reason, 0, reason.Length);
					
					    client.disconnected(Encoding.UTF8.GetString(reason));
					    clientToRemove = client;
				    }
				    else{
					    client.handlePacket(data);
					    return;
				    }
				
				    break;
			    }
		    }
		    if(clientToRemove != null) {
			    lock (clients) {
				    clients.Remove(clientToRemove);
			    }
		    }
	    }
	
	    internal void sendPacket(byte[] data, IPEndPoint endpoint)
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
	
	    internal void Remove(RUDPClient client) {
		    lock(clients){
			    clients.Remove(client);
		    }
	    }
	
	    private void startServerThread() {
		    serverThread = new Thread(() => {
				while(running){
					byte[] data = null;
                    //DatagramPacket datagramPacket = new DatagramPacket(buffer, buffer.Length);

                    IPEndPoint remote = new IPEndPoint(IPAddress.Any, port);
                    try {
                        //datagramSocket.receive(datagramPacket);
                        data = datagramSocket.Receive(ref remote);
					} catch (SocketException e) {
						if(running){
							LogSystem.WriteErrorLine("[RUDPServer] An error as occured while receiving a packet: ");
							LogSystem.WriteException(e);
						}
					}
					if(!running) break;
					
					handlePacket(data, remote);
				}
		    });
            serverThread.Name = "RUDPServer packets receiver";

        }
	
	    private void initClientDropHandler() {
		    clientDropHandlerThread = new Thread(() => {
				while(running){
					lock(clients){
						long maxMS = NetUtils.GetTimeMilliseconds()-RUDPConstants.CLIENT_TIMEOUT_TIME_MILLISECONDS;
						int i=0;
						while(i<clients.Count){
							RUDPClient client = clients[i];
							if(client.lastPacketReceiveTime < maxMS){
								client.disconnected("Connection timed out");
							}
							else i++;
						}
					}
					Thread.Sleep(250);
				}
		    });
            clientDropHandlerThread.Name = "RUDPServer client drop handler";
        }
    }
}
