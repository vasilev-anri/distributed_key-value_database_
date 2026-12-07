package kvdb.protocol

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.charset.CodingErrorAction

/** Exact wire format from src/protocol/{protocol.h,codec.cpp}, version 1. */
object Protocol {
    const val HEADER_SIZE = 28
    const val MAX_DATAGRAM = 1232
    const val MAX_KEY = 128
    const val MAX_VALUE = 1024
    private const val MAGIC = 0x4B56

    fun request(operation: Operation, requestId: Long, senderId: Long, key: String = "", value: String = ""): ByteArray {
        val keyBytes = key.toByteArray(Charsets.UTF_8)
        val valueBytes = value.toByteArray(Charsets.UTF_8)
        if (operation != Operation.STATUS) require(keyBytes.size <= MAX_KEY) { "Key exceeds 128 UTF-8 bytes." }
        if (operation == Operation.PUT) require(valueBytes.size <= MAX_VALUE) { "Value exceeds 1,024 UTF-8 bytes." }
        val payload = when (operation) {
            Operation.STATUS -> ByteArray(0)
            Operation.PUT -> buffer(2 + keyBytes.size + 4 + valueBytes.size)
                .putShort(keyBytes.size.toShort()).put(keyBytes).putInt(valueBytes.size).put(valueBytes).array()
            else -> buffer(2 + keyBytes.size).putShort(keyBytes.size.toShort()).put(keyBytes).array()
        }
        return buffer(HEADER_SIZE + payload.size)
            .putShort(MAGIC.toShort()).put(1).put(operation.code.toByte())
            .put(0).put(0).putShort(0).putLong(requestId).putLong(senderId)
            .putInt(payload.size).put(payload).array()
    }

    fun decodeFrame(bytes: ByteArray): Frame {
        require(bytes.size in HEADER_SIZE..MAX_DATAGRAM) { "Invalid datagram size." }
        val b = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN)
        require(u16(b) == MAGIC) { "Invalid protocol signature." }
        require(u8(b) == 1) { "Unsupported protocol version." }
        val type = u8(b)
        require(type in 0x81..0x85) { "Unexpected response type." }
        val flags = u8(b)
        val status = requireNotNull(Status.entries.getOrNull(u8(b))) { "Invalid response status." }
        b.short // reserved
        val request = b.long
        val sender = b.long
        val length = b.int
        require(length == b.remaining()) { "Truncated response or trailing bytes." }
        return Frame(type, flags, status, request, sender, ByteArray(length).also(b::get))
    }

    fun decodeValue(payload: ByteArray): ByteArray {
        val r = Reader(payload)
        val length = r.u32()
        require(length <= MAX_VALUE) { "Value exceeds the protocol limit." }
        return r.bytes(length.toInt()).also { r.finish() }
    }

    fun decodeStatus(payload: ByteArray): ClusterSnapshot {
        val r = Reader(payload)
        val id = r.u64()
        val count = r.u32()
        val replicas = r.u8()
        return ClusterSnapshot(id, count, replicas, r.nodes()).also { r.finish() }
    }

    fun decodeLocation(payload: ByteArray): KeyLocation {
        val r = Reader(payload)
        return KeyLocation(r.u64(), r.nodes()).also { r.finish() }
    }

    fun text(bytes: ByteArray): String = Charsets.UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(ByteBuffer.wrap(bytes)).toString()

    private fun buffer(size: Int) = ByteBuffer.allocate(size).order(ByteOrder.BIG_ENDIAN)
    private fun u8(b: ByteBuffer) = b.get().toInt() and 0xff
    private fun u16(b: ByteBuffer) = b.short.toInt() and 0xffff

    private class Reader(payload: ByteArray) {
        private val b = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN)
        private fun need(n: Int) = require(n >= 0 && b.remaining() >= n) { "Truncated response payload." }
        fun u8(): Int { need(1); return b.get().toInt() and 0xff }
        fun u32(): Long { need(4); return Integer.toUnsignedLong(b.int) }
        fun u64(): Long { need(8); return b.long }
        fun bytes(n: Int): ByteArray { need(n); return ByteArray(n).also(b::get) }
        fun nodes(): List<NodeInfo> {
            val count = u8()
            require(count <= 16) { "Response lists more than 16 nodes." }
            return List(count) {
                val id = u64()
                val length = u8()
                require(length <= 64) { "Node address exceeds the protocol limit." }
                val address = text(bytes(length))
                val state = requireNotNull(NodeState.entries.getOrNull(u8())) { "Invalid node state." }
                NodeInfo(id, address, state)
            }
        }
        fun finish() = require(!b.hasRemaining()) { "Trailing response payload bytes." }
    }
}

enum class Operation(val code: Int) { PUT(1), GET(2), DELETE(3), STATUS(4), LOCATE(5) }

enum class Status(val explanation: String) {
    OK("Request completed."),
    NOT_FOUND("This key does not exist, or it has been deleted."),
    INVALID_REQUEST("The node rejected the request format."),
    KEY_TOO_LARGE("The key exceeds 128 bytes."),
    VALUE_TOO_LARGE("The value exceeds 1,024 bytes."),
    REPLICATION_FAILED("The replica did not confirm. The primary may already contain the write; check the value before retrying."),
    UNAVAILABLE("The required node is unavailable. Reads may work through a surviving node; affected writes need both copies."),
    INTERNAL_ERROR("The node reported an internal error. Check its logs.")
}

enum class NodeState(val label: String) {
    SELF("Entry node"), CONNECTED("Connected"), CONNECTING("Connecting"), DISCONNECTED("Disconnected")
}

data class Frame(val type: Int, val flags: Int, val status: Status, val requestId: Long, val senderId: Long, val payload: ByteArray)
data class NodeInfo(val id: Long, val address: String, val state: NodeState)
data class ClusterSnapshot(val nodeId: Long, val localKeyCount: Long, val replicationFactor: Int, val nodes: List<NodeInfo>)
data class KeyLocation(val keyHash: Long, val nodes: List<NodeInfo>)
fun Long.hexId(): String = java.lang.Long.toUnsignedString(this, 16).padStart(16, '0')
