package kvdb

import kvdb.client.*
import kvdb.protocol.*
import java.net.*
import java.nio.ByteBuffer
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.*

class UdpClientTest {
    @Test fun `client ignores wrong IDs types and malformed datagrams`() = withServer { server ->
        val worker = Executors.newSingleThreadExecutor()
        try {
            val task = worker.submit {
                val packet = receive(server)
                val b = ByteBuffer.wrap(packet.data)
                val requestId = b.getLong(8); val senderId = b.getLong(16)
                send(server, packet, byteArrayOf(1, 2, 3))
                send(server, packet, response(Operation.PUT, requestId, senderId))
                send(server, packet, response(Operation.GET, requestId + 1, senderId))
                send(server, packet, response(Operation.GET, requestId, senderId + 1))
                send(server, packet, response(Operation.GET, requestId, senderId, Status.NOT_FOUND))
            }
            UdpClient().use { client ->
                val r = client.request(config(server), Operation.GET, "missing")
                assertEquals(Status.NOT_FOUND, r.frame.status)
                assertEquals(1, r.attempts)
            }
            task.get(3, TimeUnit.SECONDS)
        } finally { worker.shutdownNow() }
    }

    @Test fun `retry reuses identical bytes and IDs`() = withServer { server ->
        val worker = Executors.newSingleThreadExecutor()
        try {
            val task = worker.submit {
                val first = receive(server)
                val second = receive(server)
                assertContentEquals(first.data.copyOf(first.length), second.data.copyOf(second.length))
                val b = ByteBuffer.wrap(second.data)
                send(server, second, response(Operation.PUT, b.getLong(8), b.getLong(16)))
            }
            UdpClient().use { client ->
                val r = client.request(config(server, timeout = 100), Operation.PUT, "k", "v")
                assertEquals(2, r.attempts)
                assertEquals(Status.OK, r.frame.status)
            }
            task.get(3, TimeUnit.SECONDS)
        } finally { worker.shutdownNow() }
    }

    @Test fun `a silent server produces a bounded timeout`() = withServer { server ->
        UdpClient().use { client ->
            val start = System.nanoTime()
            assertFailsWith<SocketTimeoutException> { client.request(config(server, 100, 2), Operation.STATUS) }
            assertTrue((System.nanoTime() - start) / 1_000_000 < 2000)
        }
    }

    @Test fun `closing client cancels active receive`() = withServer { server ->
        val client = UdpClient()
        val worker = Executors.newSingleThreadExecutor()
        try {
            val task = worker.submit<Boolean> {
                try { client.request(config(server, 10000), Operation.STATUS); false }
                catch (_: SocketException) { true }
            }
            receive(server)
            client.close()
            assertTrue(task.get(2, TimeUnit.SECONDS))
            assertFailsWith<IllegalStateException> { client.request(config(server), Operation.STATUS) }
        } finally { client.close(); worker.shutdownNow() }
    }

    @Test fun `connection settings handle bracketed IPv6 and reject invalid ranges`() {
        assertEquals("::1", ConnectionSettings("[::1]", 9001).normalizedHost)
        assertEquals("[::1]:9001", ConnectionSettings("::1", 9001).endpoint)
        assertEquals("127.0.0.1:9001", ConnectionSettings("127.0.0.1", 9001).endpoint)
        assertFailsWith<IllegalArgumentException> { ConnectionSettings("", 9001) }
        assertFailsWith<IllegalArgumentException> { ConnectionSettings("localhost", 0) }
        assertFailsWith<IllegalArgumentException> { ConnectionSettings("localhost", 9001, attempts = 0) }
    }

    private fun config(server: DatagramSocket, timeout: Int = 700, attempts: Int = 3) =
        ConnectionSettings("127.0.0.1", server.localPort, timeout, attempts)
    private fun withServer(test: (DatagramSocket) -> Unit) = DatagramSocket(0, InetAddress.getByName("127.0.0.1")).use {
        it.soTimeout = 3000; test(it)
    }
    private fun receive(server: DatagramSocket) = DatagramPacket(ByteArray(1233), 1233).also(server::receive)
    private fun send(server: DatagramSocket, to: DatagramPacket, bytes: ByteArray) =
        server.send(DatagramPacket(bytes, bytes.size, to.socketAddress))
}
