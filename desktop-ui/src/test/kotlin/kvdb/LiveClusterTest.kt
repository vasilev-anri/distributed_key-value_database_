package kvdb

import kvdb.client.*
import kvdb.protocol.*
import kvdb.ui.ConsolePanel
import java.awt.Component
import java.awt.Container
import java.awt.image.BufferedImage
import java.io.File
import java.util.concurrent.atomic.AtomicReference
import javax.imageio.ImageIO
import javax.swing.JTextArea
import javax.swing.SwingUtilities
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import kotlin.test.*

/** The live demo supplies real independent backend processes, not the interoperability fixture. */
@EnabledIfEnvironmentVariable(named = "KVDB_LIVE_PORTS", matches = "[0-9]+,[0-9]+,[0-9]+")
class LiveClusterTest {
    private val host get() = System.getenv("KVDB_LIVE_HOST") ?: "::1"
    private val ports get() = System.getenv("KVDB_LIVE_PORTS").split(',').map(String::toInt)
    private fun config(port: Int) = ConnectionSettings(host, port)

    @Test fun `real cluster routes replicates updates and deletes Kotlin requests`() {
        val key = "kotlin-network-${System.nanoTime()}"
        UdpClient().use { client ->
            for (port in ports) {
                val snapshot = Protocol.decodeStatus(client.request(config(port), Operation.STATUS).frame.payload)
                assertEquals(3, snapshot.nodes.size)
                assertEquals(2, snapshot.replicationFactor)
                assertTrue(snapshot.nodes.all { it.state == NodeState.SELF || it.state == NodeState.CONNECTED })
            }
            assertEquals(Status.OK, client.request(config(ports[0]), Operation.PUT, key, "Hello from Kotlin 🌍").frame.status)
            for (port in ports) {
                val reply = client.request(config(port), Operation.GET, key).frame
                assertEquals(Status.OK, reply.status)
                assertEquals("Hello from Kotlin 🌍", Protocol.text(Protocol.decodeValue(reply.payload)))
            }
            val location = Protocol.decodeLocation(client.request(config(ports[1]), Operation.LOCATE, key).frame.payload)
            assertEquals(2, location.nodes.map { it.id }.distinct().size)
            assertEquals(Status.OK, client.request(config(ports[2]), Operation.PUT, key, "updated").frame.status)
            assertEquals("updated", Protocol.text(Protocol.decodeValue(client.request(config(ports[0]), Operation.GET, key).frame.payload)))
            assertEquals(Status.OK, client.request(config(ports[1]), Operation.DELETE, key).frame.status)
            for (port in ports) assertEquals(Status.NOT_FOUND, client.request(config(port), Operation.GET, key).frame.status)
        }
    }

    @Test fun `actual Swing interface works with three independent peers and switches entry nodes`() {
        val ref = AtomicReference<ConsolePanel>()
        val key = "kotlin-interface-demo"
        edt {
            val panel = ConsolePanel()
            panel.hostField.text = host
            panel.portField.text = ports[0].toString()
            panel.setSize(1320, 960)
            layout(panel)
            ref.set(panel)
            panel.connectButton.doClick()
        }
        val panel = ref.get()
        try {
            await { panel.getButton.isEnabled }
            edt {
                panel.keyField.text = key
                panel.valueField.text = "Three independent peers. One connected workspace."
                panel.putButton.doClick()
            }
            await { panel.getButton.isEnabled }
            edt { panel.getButton.doClick() }
            await { panel.getButton.isEnabled }
            edt { assertEquals("Three independent peers. One connected workspace.", response(panel).text) }
            edt { panel.locateButton.doClick() }
            await { panel.getButton.isEnabled }
            System.getenv("KVDB_LIVE_SCREENSHOT")?.let { path ->
                edt {
                    layout(panel)
                    val image = BufferedImage(panel.width, panel.height, BufferedImage.TYPE_INT_RGB)
                    image.createGraphics().let { g -> panel.printAll(g); g.dispose() }
                    ImageIO.write(image, "png", File(path))
                }
            }
            edt {
                panel.disconnect()
                panel.portField.text = ports[2].toString()
                panel.connectButton.doClick()
            }
            await { panel.getButton.isEnabled }
            edt { panel.getButton.doClick() }
            await { panel.getButton.isEnabled }
            edt { assertEquals("Three independent peers. One connected workspace.", response(panel).text) }
        } finally {
            edt { panel.close() }
            UdpClient().use { it.request(config(ports[0]), Operation.DELETE, key) }
        }
    }

    private fun response(panel: ConsolePanel) = descendants(panel).filterIsInstance<JTextArea>()
        .first { it.accessibleContext.accessibleName == "Request response" }
    private fun descendants(c: Container): List<Component> = c.components.flatMap {
        listOf(it) + if (it is Container) descendants(it) else emptyList()
    }
    private fun layout(c: Container) { c.doLayout(); c.components.filterIsInstance<Container>().forEach(::layout) }
    private fun edt(block: () -> Unit) = SwingUtilities.invokeAndWait(block)
    private fun await(condition: () -> Boolean) {
        val deadline = System.nanoTime() + 8_000_000_000
        while (System.nanoTime() < deadline) {
            var ready = false
            edt { ready = condition() }
            if (ready) return
            Thread.sleep(20)
        }
        fail("The desktop interface did not finish its real-cluster request.")
    }
}
