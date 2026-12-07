package kvdb

import kvdb.client.*
import kvdb.protocol.*
import kvdb.ui.ConsolePanel
import java.awt.Container
import java.awt.image.BufferedImage
import java.io.File
import java.util.concurrent.atomic.AtomicReference
import javax.imageio.ImageIO
import javax.swing.SwingUtilities
import javax.swing.JTextArea
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import kotlin.test.*

/** Runs only when explicitly pointed at the isolated C++ interoperability fixture. */
@EnabledIfEnvironmentVariable(named = "KVDB_TEST_PORT", matches = "[0-9]+")
class CppInteropTest {
    private fun config() = ConnectionSettings("::1", System.getenv("KVDB_TEST_PORT").toInt())

    @Test fun `Kotlin round trips all five operations with actual C++ handlers`() {
        val key = "kotlin-interop-${System.nanoTime()}-é"
        UdpClient().use { client ->
            fun call(op: Operation, value: String = "") = client.request(config(), op, key, value).frame
            val s = call(Operation.STATUS)
            assertEquals(Status.OK, s.status)
            assertEquals(1, Protocol.decodeStatus(s.payload).nodes.size)
            assertEquals(Status.OK, call(Operation.PUT, "Hello from Kotlin 🌍").status)
            assertEquals("Hello from Kotlin 🌍", Protocol.text(Protocol.decodeValue(call(Operation.GET).payload)))
            assertEquals(Status.OK, call(Operation.PUT, "updated").status)
            assertEquals("updated", Protocol.text(Protocol.decodeValue(call(Operation.GET).payload)))
            val location = Protocol.decodeLocation(call(Operation.LOCATE).payload)
            assertEquals(1, location.nodes.size)
            assertEquals(NodeState.SELF, location.nodes[0].state)
            assertEquals(Status.OK, call(Operation.DELETE).status)
            assertEquals(Status.NOT_FOUND, call(Operation.GET).status)
            assertEquals(Status.OK, call(Operation.PUT, "").status)
            assertContentEquals(byteArrayOf(), Protocol.decodeValue(call(Operation.GET).payload))
            assertEquals(Status.OK, call(Operation.DELETE).status)
        }
    }

    @Test fun `Swing screen connects and performs PUT GET LOCATE without blocking UI`() {
        val ref = AtomicReference<ConsolePanel>()
        edt {
            val panel = ConsolePanel()
            panel.hostField.text = "::1"
            panel.portField.text = config().port.toString()
            panel.setSize(1320, 960)
            layout(panel)
            ref.set(panel)
            panel.connectButton.doClick()
        }
        val panel = ref.get()
        try {
            await { panel.getButton.isEnabled }
            edt {
                panel.keyField.text = "student101"
                panel.valueField.text = "John"
                panel.putButton.doClick()
            }
            await { panel.getButton.isEnabled }
            edt { panel.getButton.doClick() }
            await { panel.getButton.isEnabled }
            edt {
                val response = descendants(panel).filterIsInstance<JTextArea>()
                    .first { it.accessibleContext.accessibleName == "Request response" }
                assertEquals("John", response.text)
                assertTrue(response.height >= 70, "The response area must remain visible at the default window size.")
            }
            edt { panel.locateButton.doClick() }
            await { panel.getButton.isEnabled }
            System.getenv("KVDB_TEST_SCREENSHOT")?.let { path ->
                edt {
                    layout(panel)
                    val image = BufferedImage(1320, 960, BufferedImage.TYPE_INT_RGB)
                    image.createGraphics().let { g -> panel.printAll(g); g.dispose() }
                    ImageIO.write(image, "png", File(path))
                }
            }
            edt {
                assertEquals("Disconnect", panel.connectButton.text)
                panel.disconnect()
                assertFalse(panel.getButton.isEnabled)
                assertEquals("Connect", panel.connectButton.text)
            }
        } finally { edt { panel.close() } }
    }

    private fun edt(block: () -> Unit) = SwingUtilities.invokeAndWait(block)
    private fun await(condition: () -> Boolean) {
        val deadline = System.nanoTime() + 5_000_000_000
        while (System.nanoTime() < deadline) {
            var done = false
            edt { done = condition() }
            if (done) return
            Thread.sleep(20)
        }
        fail("The UI did not finish its request within five seconds.")
    }
    private fun layout(c: Container) { c.doLayout(); c.components.filterIsInstance<Container>().forEach(::layout) }
    private fun descendants(c: Container): List<java.awt.Component> = c.components.flatMap {
        listOf(it) + if (it is Container) descendants(it) else emptyList()
    }
}
