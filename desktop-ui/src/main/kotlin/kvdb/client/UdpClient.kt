package kvdb.client

import kvdb.protocol.*
import java.net.*
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.max

data class ConnectionSettings(val host: String, val port: Int, val timeoutMs: Int = 700, val attempts: Int = 3) {
    init {
        require(host.isNotBlank()) { "Enter a node hostname or IP address." }
        require(port in 1..65535) { "Port must be between 1 and 65535." }
        require(timeoutMs in 100..10000) { "Timeout must be between 100 and 10,000 ms." }
        require(attempts in 1..5) { "Choose between 1 and 5 attempts." }
    }
    val normalizedHost: String get() = host.trim().removeSurrounding("[", "]")
    val endpoint: String get() = if (normalizedHost.contains(':')) "[$normalizedHost]:$port" else "$normalizedHost:$port"
}

data class Reply(val frame: Frame, val elapsedMs: Long, val attempts: Int)

/** Call on a worker thread. A retry sends exactly the same request and client IDs. */
class UdpClient : AutoCloseable {
    private val senderId = SecureRandom().nextLong()
    private val nextId = AtomicLong(SecureRandom().nextLong())
    private val sockets = ConcurrentHashMap.newKeySet<DatagramSocket>()
    @Volatile private var closed = false

    fun request(settings: ConnectionSettings, operation: Operation, key: String = "", value: String = ""): Reply {
        check(!closed) { "Client is closed." }
        val requestId = nextId.incrementAndGet()
        val bytes = Protocol.request(operation, requestId, senderId, key, value)
        val target = InetAddress.getByName(settings.normalizedHost)
        val start = System.nanoTime()
        DatagramSocket().use { socket ->
            sockets.add(socket)
            try {
                check(!closed) { "Client is closed." }
                socket.connect(target, settings.port)
                repeat(settings.attempts) { attempt ->
                    socket.send(DatagramPacket(bytes, bytes.size))
                    val deadline = System.nanoTime() + settings.timeoutMs * 1_000_000L
                    while (true) {
                        val remaining = deadline - System.nanoTime()
                        if (remaining <= 0) break
                        socket.soTimeout = max(1, ((remaining + 999_999) / 1_000_000).toInt())
                        // One extra byte lets us reject oversized datagrams, rather than accepting a truncated prefix.
                        val packet = DatagramPacket(ByteArray(Protocol.MAX_DATAGRAM + 1), Protocol.MAX_DATAGRAM + 1)
                        try { socket.receive(packet) } catch (_: SocketTimeoutException) { break }
                        val frame = try { Protocol.decodeFrame(packet.data.copyOf(packet.length)) }
                        catch (_: IllegalArgumentException) { continue }
                        if (frame.type != (operation.code or 0x80) || frame.requestId != requestId || frame.senderId != senderId) continue
                        return Reply(frame, (System.nanoTime() - start) / 1_000_000, attempt + 1)
                    }
                }
                throw SocketTimeoutException("No reply from ${settings.endpoint} after ${settings.attempts} attempts. Check the node, host, UDP port and network access.")
            } catch (e: PortUnreachableException) {
                throw PortUnreachableException("No node is listening at ${settings.endpoint}. Start the C++ backend or choose another node.")
            } finally { sockets.remove(socket) }
        }
    }

    override fun close() {
        closed = true
        sockets.forEach { it.close() }
        sockets.clear()
    }
}
