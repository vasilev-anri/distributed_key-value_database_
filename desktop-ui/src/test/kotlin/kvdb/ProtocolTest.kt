package kvdb

import kvdb.protocol.*
import java.nio.ByteBuffer
import kotlin.test.*

class ProtocolTest {
    @Test fun `PUT matches the C++ big endian wire format`() {
        val bytes = Protocol.request(Operation.PUT, 0x0102030405060708L, 0x1112131415161718L, "k", "v")
        assertEquals("4b56010100000000010203040506070811121314151617180000000800016b0000000176", hex(bytes))
    }

    @Test fun `GET encodes the key without a value`() {
        val bytes = Protocol.request(Operation.GET, 1, 2, "hello")
        assertEquals(35, bytes.size)
        assertEquals(7, ByteBuffer.wrap(bytes, 24, 4).int)
        assertContentEquals(byteArrayOf(0, 5) + "hello".toByteArray(), bytes.copyOfRange(28, bytes.size))
    }

    @Test fun `STATUS is header only`() {
        assertEquals(28, Protocol.request(Operation.STATUS, 1, 2).size)
    }

    @Test fun `UTF8 lengths count bytes instead of characters`() {
        val bytes = Protocol.request(Operation.PUT, 1, 2, "é", "🌍")
        assertEquals(40, bytes.size)
        assertEquals(2, ByteBuffer.wrap(bytes, 28, 2).short.toInt())
        assertEquals(4, ByteBuffer.wrap(bytes, 32, 4).int)
        assertFailsWith<IllegalArgumentException> { Protocol.request(Operation.GET, 1, 2, "é".repeat(65)) }
    }

    @Test fun `limits allow exact boundary and empty values`() {
        assertEquals(1186, Protocol.request(Operation.PUT, 1, 2, "k".repeat(128), "v".repeat(1024)).size)
        assertEquals(34, Protocol.request(Operation.PUT, 1, 2, "", "").size)
        assertFailsWith<IllegalArgumentException> { Protocol.request(Operation.PUT, 1, 2, "k", "v".repeat(1025)) }
    }

    @Test fun `response preserves full unsigned IDs`() {
        val f = Protocol.decodeFrame(response(Operation.PUT, -1, Long.MIN_VALUE))
        assertEquals(-1L, f.requestId)
        assertEquals("ffffffffffffffff", f.requestId.hexId())
        assertEquals("8000000000000000", f.senderId.hexId())
    }

    @Test fun `malformed headers are rejected`() {
        val valid = response(Operation.GET, 1, 2)
        for (offset in listOf(0, 2, 3, 5, 27)) {
            val bad = valid.copyOf().also { it[offset] = 0x7f }
            assertFailsWith<IllegalArgumentException>("offset $offset") { Protocol.decodeFrame(bad) }
        }
        assertFailsWith<IllegalArgumentException> { Protocol.decodeFrame(valid.copyOf(27)) }
        assertFailsWith<IllegalArgumentException> { Protocol.decodeFrame(valid + byteArrayOf(0)) }
        assertFailsWith<IllegalArgumentException> { Protocol.decodeFrame(ByteArray(1233)) }
    }

    @Test fun `GET decodes arbitrary bytes and validates lengths`() {
        val value = byteArrayOf(0, 0xff.toByte(), 0x42)
        assertContentEquals(value, Protocol.decodeValue(ByteBuffer.allocate(7).putInt(3).put(value).array()))
        assertFailsWith<IllegalArgumentException> { Protocol.decodeValue(byteArrayOf(0, 0, 0, 3, 1)) }
        assertFailsWith<IllegalArgumentException> { Protocol.decodeValue(ByteBuffer.allocate(4).putInt(-1).array()) }
        assertFails { Protocol.text(byteArrayOf(0xff.toByte())) }
    }

    @Test fun `STATUS decodes key count and all node states`() {
        val payload = ByteBuffer.allocate(14 + 4 * 13).putLong(-1).putInt(-1).put(2).put(4)
        repeat(4) { payload.putLong(it.toLong()).put(3).put("::1".toByteArray()).put(it.toByte()) }
        val snapshot = Protocol.decodeStatus(payload.array())
        assertEquals(4294967295, snapshot.localKeyCount)
        assertEquals(2, snapshot.replicationFactor)
        assertEquals(NodeState.entries, snapshot.nodes.map { it.state })
    }

    @Test fun `LOCATE retains primary then replica ordering`() {
        val payload = ByteBuffer.allocate(35).putLong(123).put(2)
        repeat(2) { payload.putLong((10 + it).toLong()).put(3).put("::1".toByteArray()).put(1) }
        val location = Protocol.decodeLocation(payload.array())
        assertEquals(listOf(10L, 11L), location.nodes.map { it.id })
        assertEquals(123L, location.keyHash)
    }

    @Test fun `malformed node lists are rejected`() {
        assertFailsWith<IllegalArgumentException> { Protocol.decodeLocation(ByteArray(9).also { it[8] = 17 }) }
        assertFailsWith<IllegalArgumentException> { Protocol.decodeLocation(ByteArray(10)) }
        val badState = ByteBuffer.allocate(19).putLong(1).put(1).putLong(2).put(0).put(4).array()
        assertFailsWith<IllegalArgumentException> { Protocol.decodeLocation(badState) }
        val tooLong = ByteBuffer.allocate(18).putLong(1).put(1).putLong(2).put(65).array()
        assertFailsWith<IllegalArgumentException> { Protocol.decodeLocation(tooLong) }
    }

    @Test fun `payload decoders reject trailing data`() {
        assertFailsWith<IllegalArgumentException> { Protocol.decodeStatus(ByteArray(15)) }
        assertFailsWith<IllegalArgumentException> { Protocol.decodeLocation(ByteArray(10)) }
        assertFailsWith<IllegalArgumentException> { Protocol.decodeValue(ByteArray(5)) }
    }
}

internal fun response(operation: Operation, requestId: Long, senderId: Long, status: Status = Status.OK, payload: ByteArray = byteArrayOf()): ByteArray =
    ByteBuffer.allocate(28 + payload.size).putShort(0x4b56).put(1).put((operation.code or 0x80).toByte())
        .put(0).put(status.ordinal.toByte()).putShort(0).putLong(requestId).putLong(senderId).putInt(payload.size).put(payload).array()

internal fun hex(bytes: ByteArray) = bytes.joinToString("") { "%02x".format(it.toInt() and 0xff) }
