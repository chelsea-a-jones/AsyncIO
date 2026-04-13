using System;
using System.IO;
using System.Net.Sockets;
using System.Text;
using NUnit.Framework;

namespace AsyncIO.Tests
{
    /// <summary>
    /// Unix domain sockets via <see cref="NativeSocket"/> (all platforms where the runtime supports AF_UNIX,
    /// including recent Windows with .NET 5+).
    /// AF_UNIX always uses NativeSocket regardless of ForceDotNet, so a single fixture is sufficient.
    /// </summary>
    [TestFixture]
    public sealed class UnixDomainSocketTests
    {
        private static string MakeTempSocketPath() =>
            Path.Combine(Path.GetTempPath(), "asyncio-uds-" + Guid.NewGuid().ToString("n") + ".sock");

        private static void DeleteIfExists(string path)
        {
            try { if (File.Exists(path)) File.Delete(path); } catch { }
        }

        private static (AsyncSocket listenSocket, AsyncSocket serverSocket, AsyncSocket clientSocket, CompletionPort completionPort)
            ConnectPair(string path)
        {
            var completionPort = CompletionPort.Create();

            var listenSocket = AsyncSocket.Create(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
            completionPort.AssociateSocket(listenSocket, null);
            listenSocket.Bind(new UnixDomainSocketEndPoint(path));
            listenSocket.Listen(1);
            listenSocket.Accept();

            var clientSocket = AsyncSocket.Create(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
            completionPort.AssociateSocket(clientSocket, null);
            clientSocket.Connect(new UnixDomainSocketEndPoint(path));

            bool accepted = false;
            bool connected = false;
            while (!accepted || !connected)
            {
                completionPort.GetQueuedCompletionStatus(-1, out var cs);

                if (cs.AsyncSocket == clientSocket && !connected)
                {
                    Assert.AreEqual(OperationType.Connect, cs.OperationType);
                    Assert.AreEqual(SocketError.Success, cs.SocketError);
                    connected = true;
                }
                else if (cs.AsyncSocket == listenSocket && !accepted)
                {
                    Assert.AreEqual(OperationType.Accept, cs.OperationType);
                    Assert.AreEqual(SocketError.Success, cs.SocketError);
                    accepted = true;
                }
                else
                {
                    Assert.Fail("Unexpected completion status.");
                }
            }

            var serverSocket = listenSocket.GetAcceptedSocket();
            Assert.NotNull(serverSocket);
            completionPort.AssociateSocket(serverSocket, null);
            return (listenSocket, serverSocket, clientSocket, completionPort);
        }

        [Test]
        public void BindConnectAcceptAndRoundTripEndPoints()
        {
            if (!Socket.OSSupportsUnixDomainSockets)
                Assert.Ignore("This OS/runtime does not support Unix domain sockets.");

            string path = MakeTempSocketPath();
            DeleteIfExists(path);

            try
            {
                var (listenSocket, serverSocket, clientSocket, completionPort) = ConnectPair(path);

                try
                {
                    // The server-side local and client-side remote endpoints must both equal the
                    // bound socket path; this is the only endpoint that is always a named path.
                    Assert.AreEqual(path, serverSocket.LocalEndPointEx.ToString());
                    Assert.AreEqual(path, clientSocket.RemoteEndPointEx.ToString());

                    // The client local and server remote endpoints are the same unnamed socket;
                    // we verify they are equal to each other rather than asserting a specific value,
                    // since unnamed Unix sockets have an empty or auto-assigned path.
                    Assert.AreEqual(
                        clientSocket.LocalEndPointEx?.ToString(),
                        serverSocket.RemoteEndPointEx?.ToString());
                }
                finally
                {
                    listenSocket.Dispose();
                    serverSocket.Dispose();
                    clientSocket.Dispose();
                    completionPort.Dispose();
                }
            }
            finally
            {
                DeleteIfExists(path);
            }
        }

        [Test]
        public void SendAndReceiveRoundTrip()
        {
            if (!Socket.OSSupportsUnixDomainSockets)
                Assert.Ignore("This OS/runtime does not support Unix domain sockets.");

            string path = MakeTempSocketPath();
            DeleteIfExists(path);

            try
            {
                var (listenSocket, serverSocket, clientSocket, completionPort) = ConnectPair(path);

                try
                {
                    byte[] sendBuf = Encoding.UTF8.GetBytes("hello-uds");
                    byte[] recvBuf = new byte[sendBuf.Length];

                    serverSocket.Receive(recvBuf, 0, recvBuf.Length, SocketFlags.None);
                    clientSocket.Send(sendBuf, 0, sendBuf.Length, SocketFlags.None);

                    bool sent = false;
                    bool received = false;
                    while (!sent || !received)
                    {
                        completionPort.GetQueuedCompletionStatus(-1, out var cs);

                        if (cs.AsyncSocket == clientSocket && !sent)
                        {
                            Assert.AreEqual(OperationType.Send, cs.OperationType);
                            Assert.AreEqual(SocketError.Success, cs.SocketError);
                            Assert.AreEqual(sendBuf.Length, cs.BytesTransferred);
                            sent = true;
                        }
                        else if (cs.AsyncSocket == serverSocket && !received)
                        {
                            Assert.AreEqual(OperationType.Receive, cs.OperationType);
                            Assert.AreEqual(SocketError.Success, cs.SocketError);
                            Assert.AreEqual(sendBuf.Length, cs.BytesTransferred);
                            received = true;
                        }
                        else
                        {
                            Assert.Fail("Unexpected completion status.");
                        }
                    }

                    Assert.AreEqual(sendBuf, recvBuf);
                }
                finally
                {
                    listenSocket.Dispose();
                    serverSocket.Dispose();
                    clientSocket.Dispose();
                    completionPort.Dispose();
                }
            }
            finally
            {
                DeleteIfExists(path);
            }
        }
    }
}
