package kvdb.ui

import kvdb.client.*
import kvdb.protocol.*
import java.awt.*
import java.awt.datatransfer.StringSelection
import java.awt.event.*
import java.awt.geom.Ellipse2D
import java.awt.image.BufferedImage
import java.io.File
import java.time.LocalTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.Executors
import java.util.prefs.Preferences
import javax.imageio.ImageIO
import javax.swing.*
import javax.swing.border.*
import javax.swing.event.DocumentEvent
import javax.swing.event.DocumentListener
import javax.swing.table.DefaultTableCellRenderer
import javax.swing.table.DefaultTableModel

private object Palette {
    val background = Color(0xF3F6FA)
    val ink = Color(0x192C42)
    val muted = Color(0x6C7D91)
    val line = Color(0xE3EAF1)
    val accent = Color(0x087E8B)
    val accentLight = Color(0xE8F5F5)
    val green = Color(0x168265)
    val amber = Color(0xB47617)
    val red = Color(0xBD4754)
    val blue = Color(0x5366CD)
    fun font(size: Int = 13, bold: Boolean = false) = Font("SansSerif", if (bold) Font.BOLD else Font.PLAIN, size)
    val mono = Font("Monospaced", Font.PLAIN, 12)
}

fun main(args: Array<String>) {
    UIManager.put("Label.font", Palette.font())
    UIManager.put("Button.font", Palette.font(12, true))
    UIManager.put("TextField.font", Palette.font())
    UIManager.put("TextArea.font", Palette.font())
    UIManager.put("OptionPane.messageFont", Palette.font())
    UIManager.put("OptionPane.buttonFont", Palette.font())
    UIManager.put("Table.font", Palette.font(12))
    UIManager.put("TableHeader.font", Palette.font(11, true))
    SwingUtilities.invokeLater {
        if (args.firstOrNull() == "--render-preview") {
            require(args.size == 2) { "Usage: --render-preview <output.png>" }
            val panel = ConsolePanel()
            panel.setSize(1320, 960)
            layoutTree(panel)
            val image = BufferedImage(panel.width, panel.height, BufferedImage.TYPE_INT_RGB)
            image.createGraphics().let { g -> panel.printAll(g); g.dispose() }
            ImageIO.write(image, "png", File(args[1]))
            panel.close()
            return@invokeLater
        }
        if (GraphicsEnvironment.isHeadless()) {
            System.err.println("KV Console needs a desktop display. Run it on Windows, macOS or a Linux desktop.")
            return@invokeLater
        }
        val console = ConsolePanel()
        val frame = JFrame("KV Console — Distributed Key-Value Database")
        frame.defaultCloseOperation = JFrame.DISPOSE_ON_CLOSE
        frame.contentPane = console
        frame.minimumSize = Dimension(1100, 780)
        frame.setSize(1320, 960)
        frame.setLocationRelativeTo(null)
        frame.addWindowListener(object : WindowAdapter() {
            override fun windowClosed(e: WindowEvent) = console.close()
        })
        frame.isVisible = true
    }
}

private fun layoutTree(c: Container) {
    c.doLayout()
    c.components.filterIsInstance<Container>().forEach(::layoutTree)
}

/** All widget updates run on the Swing event thread; DNS and UDP run on one worker. */
class ConsolePanel : JPanel(BorderLayout()), AutoCloseable {
    private val worker = Executors.newSingleThreadExecutor { r -> Thread(r, "kv-udp-client").apply { isDaemon = true } }
    private val preferences = runCatching { Preferences.userNodeForPackage(ConsolePanel::class.java) }.getOrNull()
    private var client: UdpClient? = null
    private var settings: ConnectionSettings? = null
    private var connected = false
    private var busy = false
    private var generation = 0
    private var snapshot: ClusterSnapshot? = null
    private var placement: KeyLocation? = null
    private var locatedKey: String? = null

    val hostField = JTextField(preferences?.get("host", "::1") ?: "::1", 17)
    val portField = JTextField((preferences?.getInt("port", 9001) ?: 9001).toString(), 5)
    private val timeoutField = JSpinner(SpinnerNumberModel(700, 100, 10000, 100))
    private val attemptsField = JSpinner(SpinnerNumberModel(3, 1, 5, 1))
    val connectButton = ActionButton("Connect", primary = true)
    private val refreshButton = ActionButton("Refresh")
    private val autoRefresh = JCheckBox("Live refresh", true)
    private val connectionBadge = JLabel("  NOT CONNECTED  ")
    private val connectionNote = label("Connect to a running C++ node to start your session.", 12)
    private val metrics = listOf("Known nodes", "Connected peers", "Keys on entry node", "Replica factor").map(::Metric)
    val keyField = JTextField()
    val valueField = JTextArea(4, 20)
    private val keyCounter = label("0 / 128 bytes", 11)
    private val valueCounter = label("0 / 1,024 bytes", 11)
    val putButton = ActionButton("Save · PUT", primary = true)
    val getButton = ActionButton("Read · GET")
    val locateButton = ActionButton("Locate")
    val deleteButton = ActionButton("Delete", danger = true)
    private val commandButtons get() = listOf(putButton, getButton, locateButton, deleteButton)
    private val responseTitle = label("Ready when you are", 14, true)
    private val responseNote = label("Your request results will appear here.", 11)
    private val responseText = JTextArea()
    private val copyButton = ActionButton("Copy result")
    private val locationTitle = label("Key placement", 12, true)
    private val locationText = JTextArea("Locate a key to see its primary and replica.")
    private val freshness = label("Waiting for first snapshot", 11)
    private val topology = TopologyView()
    private val nodeModel = object : DefaultTableModel(arrayOf("NODE ADDRESS", "STATE", "KEY ROLE", "NODE ID"), 0) {
        override fun isCellEditable(row: Int, column: Int) = false
    }
    private val nodeTable = JTable(nodeModel)
    private val activityModel = object : DefaultTableModel(arrayOf("TIME", "REQUEST", "RESULT", "LATENCY", "DETAIL"), 0) {
        override fun isCellEditable(row: Int, column: Int) = false
    }
    private val activityTable = JTable(activityModel)
    private val pollTimer = Timer(2000) {
        if (connected && !busy && autoRefresh.isSelected) refresh(manual = false)
    }

    init {
        background = Palette.background
        border = EmptyBorder(0, 0, 12, 0)
        add(buildHeader(), BorderLayout.NORTH)
        val body = JPanel(BorderLayout(0, 16)).apply {
            isOpaque = false
            border = EmptyBorder(18, 24, 0, 24)
        }
        val top = JPanel(BorderLayout(0, 12)).apply {
            isOpaque = false
            add(buildConnection(), BorderLayout.NORTH)
        }
        body.add(top, BorderLayout.NORTH)
        val split = JSplitPane(JSplitPane.HORIZONTAL_SPLIT, buildWorkspace(), buildCluster()).apply {
            isOpaque = false
            border = null
            dividerSize = 16
            resizeWeight = 0.38
            isContinuousLayout = true
            setDividerLocation(460)
        }
        body.add(split, BorderLayout.CENTER)
        body.add(buildActivity(), BorderLayout.SOUTH)
        add(body, BorderLayout.CENTER)
        add(JPanel(BorderLayout()).apply {
            isOpaque = false
            border = EmptyBorder(12, 26, 0, 26)
            add(label("C++ engine  /  Kotlin desktop client", 11), BorderLayout.WEST)
            add(label("In-memory storage · replication factor 2 · UDP client API", 11), BorderLayout.EAST)
        }, BorderLayout.SOUTH)
        connectButton.addActionListener { if (connected || busy) disconnect() else connect() }
        refreshButton.addActionListener { refresh(manual = true) }
        putButton.addActionListener { execute(Operation.PUT) }
        getButton.addActionListener { execute(Operation.GET) }
        locateButton.addActionListener { execute(Operation.LOCATE) }
        deleteButton.addActionListener {
            if (validateKey() && JOptionPane.showConfirmDialog(this,
                    "Delete the key \"${keyField.text.take(80)}\" from the database?",
                    "Delete key", JOptionPane.OK_CANCEL_OPTION, JOptionPane.WARNING_MESSAGE) == JOptionPane.OK_OPTION) execute(Operation.DELETE)
        }
        copyButton.addActionListener {
            runCatching { Toolkit.getDefaultToolkit().systemClipboard.setContents(StringSelection(responseText.text), null) }
                .onFailure { showResult("Clipboard unavailable", it.message ?: "Could not copy the result.", true) }
        }
        keyField.document.addDocumentListener(onDocumentChange {
            updateCounters()
            if (keyField.text != locatedKey) {
                placement = null; locatedKey = null
                locationText.text = "Locate a key to see its primary and replica."
                updateCluster()
            }
        })
        valueField.document.addDocumentListener(onDocumentChange { updateCounters() })
        keyField.addActionListener { if (getButton.isEnabled) execute(Operation.GET) }
        keyField.toolTipText = "Exact key text. Spaces are preserved. Press Enter to read."
        valueField.toolTipText = "UTF-8 text, up to 1,024 bytes. Empty values are supported."
        autoRefresh.isOpaque = false
        autoRefresh.font = Palette.font(11)
        autoRefresh.foreground = Palette.muted
        setBadge("NOT CONNECTED", Palette.muted, Color(0xEBF0F5))
        updateControls()
    }

    private fun buildHeader() = JPanel(BorderLayout()).apply {
        background = Palette.ink
        preferredSize = Dimension(0, 88)
        border = EmptyBorder(12, 26, 12, 26)
        add(JPanel(FlowLayout(FlowLayout.LEFT, 14, 0)).apply {
            isOpaque = false
            add(JLabel("KV").apply {
                font = Palette.font(21, true); foreground = Color.WHITE
                background = Palette.accent; isOpaque = true
                border = EmptyBorder(9, 11, 9, 11)
            })
            add(JPanel(BorderLayout(0, 3)).apply {
                isOpaque = false
                add(label("KV Console", 23, true).apply { foreground = Color.WHITE }, BorderLayout.NORTH)
                add(label("DISTRIBUTED KEY-VALUE DATABASE", 10).apply { foreground = Color(0xABBDCF) }, BorderLayout.SOUTH)
            })
        }, BorderLayout.WEST)
        add(JPanel(FlowLayout(FlowLayout.RIGHT, 14, 8)).apply {
            isOpaque = false
            add(label("Cluster workspace", 13).apply { foreground = Color(0xC7D5E3) })
            add(ActionButton("Project guide").apply {
                addActionListener { showGuide() }
            })
        }, BorderLayout.EAST)
    }

    private fun buildConnection() = card().apply {
        layout = BorderLayout(0, 10)
        border = CompoundBorder(RoundedBorder(), EmptyBorder(13, 17, 12, 17))
        val inputs = JPanel(GridBagLayout()).apply { isOpaque = false }
        val c = GridBagConstraints().apply { gridy = 0; fill = GridBagConstraints.HORIZONTAL; anchor = GridBagConstraints.WEST }
        fun field(title: String, component: JComponent, weight: Double, width: Int) {
            component.preferredSize = Dimension(width, 34)
            val panel = JPanel(BorderLayout(0, 5)).apply {
                isOpaque = false
                add(label(title, 10, true), BorderLayout.NORTH)
                add(component, BorderLayout.CENTER)
            }
            c.gridx++; c.weightx = weight; c.insets = Insets(0, 0, 0, 13)
            inputs.add(panel, c)
        }
        c.gridx = -1
        styleField(hostField); styleField(portField)
        field("NODE HOST", hostField, 1.0, 300)
        field("UDP PORT", portField, 0.0, 90)
        field("TIMEOUT / MS", timeoutField, 0.0, 105)
        field("ATTEMPTS", attemptsField, 0.0, 80)
        val actions = JPanel(FlowLayout(FlowLayout.RIGHT, 9, 0)).apply {
            isOpaque = false
            connectButton.preferredSize = Dimension(112, 35)
            add(connectButton); add(refreshButton); add(autoRefresh)
        }
        c.gridx++; c.weightx = 0.0; c.insets = Insets(16, 0, 0, 0)
        inputs.add(actions, c)
        add(inputs, BorderLayout.NORTH)
        add(JPanel(BorderLayout(12, 0)).apply {
            isOpaque = false
            add(connectionBadge, BorderLayout.WEST)
            add(connectionNote, BorderLayout.CENTER)
        }, BorderLayout.SOUTH)
    }

    private fun buildWorkspace() = card().apply {
        layout = BorderLayout(0, 13)
        minimumSize = Dimension(380, 380)
        border = CompoundBorder(RoundedBorder(), EmptyBorder(15, 19, 15, 19))
        add(sectionTitle("Key workspace", "Read, write and trace a record."), BorderLayout.NORTH)
        val form = JPanel().apply { layout = BoxLayout(this, BoxLayout.Y_AXIS); isOpaque = false }
        fun addBlock(component: JComponent, height: Int) {
            component.alignmentX = Component.LEFT_ALIGNMENT
            component.maximumSize = Dimension(Int.MAX_VALUE, height)
            component.minimumSize = Dimension(0, height)
            component.preferredSize = Dimension(component.preferredSize.width, height)
            form.add(component)
        }
        addBlock(fieldHeading("KEY", keyCounter), 18)
        styleField(keyField)
        addBlock(keyField, 34)
        form.add(Box.createVerticalStrut(9))
        addBlock(fieldHeading("VALUE", valueCounter), 18)
        valueField.lineWrap = true; valueField.wrapStyleWord = true
        valueField.font = Palette.mono
        valueField.border = EmptyBorder(9, 10, 9, 10)
        addBlock(JScrollPane(valueField).apply { border = LineBorder(Palette.line) }, 68)
        form.add(Box.createVerticalStrut(11))
        addBlock(JPanel(GridLayout(1, 4, 7, 0)).apply {
            isOpaque = false
            commandButtons.forEach { add(it) }
        }, 36)
        form.add(Box.createVerticalStrut(13))
        addBlock(JPanel(BorderLayout()).apply {
            isOpaque = false
            add(responseTitle, BorderLayout.CENTER)
            copyButton.preferredSize = Dimension(96, 28)
            add(copyButton, BorderLayout.EAST)
        }, 29)
        form.add(Box.createVerticalStrut(4))
        addBlock(responseNote, 20)
        responseText.isEditable = false
        responseText.getAccessibleContext().accessibleName = "Request response"
        responseText.lineWrap = true; responseText.wrapStyleWord = true
        responseText.font = Palette.mono
        responseText.foreground = Palette.ink
        responseText.background = Color(0xF7F9FC)
        responseText.border = EmptyBorder(10, 11, 10, 11)
        form.add(JScrollPane(responseText).apply {
            alignmentX = Component.LEFT_ALIGNMENT
            minimumSize = Dimension(0, 85)
            preferredSize = Dimension(0, 95)
            border = LineBorder(Palette.line)
        })
        add(JScrollPane(form).apply {
            border = null
            viewport.background = Color.WHITE
            horizontalScrollBarPolicy = ScrollPaneConstants.HORIZONTAL_SCROLLBAR_NEVER
            verticalScrollBar.unitIncrement = 14
        }, BorderLayout.CENTER)
    }

    private fun buildCluster() = card().apply {
        layout = BorderLayout(0, 5)
        minimumSize = Dimension(490, 380)
        border = CompoundBorder(RoundedBorder(), EmptyBorder(18, 19, 13, 19))
        val title = JPanel(BorderLayout(0, 10)).apply {
            isOpaque = false
            add(sectionTitle("Cluster view", "Membership reported by your connected entry node."), BorderLayout.NORTH)
            add(JPanel(GridLayout(1, 4, 8, 0)).apply {
                isOpaque = false
                metrics.forEach { add(it) }
            }, BorderLayout.CENTER)
            add(freshness, BorderLayout.SOUTH)
        }
        add(title, BorderLayout.NORTH)
        val center = JPanel(BorderLayout(0, 6)).apply {
            isOpaque = false
            topology.preferredSize = Dimension(560, 175)
            add(topology, BorderLayout.CENTER)
            add(JPanel(BorderLayout(0, 5)).apply {
                isOpaque = false
                add(locationTitle, BorderLayout.NORTH)
                locationText.isEditable = false
                locationText.font = Palette.font(11)
                locationText.foreground = Palette.muted
                locationText.lineWrap = true; locationText.wrapStyleWord = true
                locationText.isOpaque = false
                locationText.rows = 3
                add(locationText, BorderLayout.CENTER)
            }, BorderLayout.SOUTH)
        }
        add(center, BorderLayout.CENTER)
        styleTable(nodeTable)
        nodeTable.columnModel.getColumn(0).preferredWidth = 145
        nodeTable.columnModel.getColumn(1).preferredWidth = 105
        nodeTable.columnModel.getColumn(2).preferredWidth = 75
        nodeTable.columnModel.getColumn(3).preferredWidth = 155
        nodeTable.setDefaultRenderer(Object::class.java, object : DefaultTableCellRenderer() {
            override fun getTableCellRendererComponent(table: JTable, value: Any?, selected: Boolean, focus: Boolean, row: Int, column: Int): Component {
                super.getTableCellRendererComponent(table, value, selected, focus, row, column)
                border = EmptyBorder(0, 8, 0, 8)
                font = if (column == 3) Palette.mono.deriveFont(11f) else Palette.font(11)
                foreground = if (selected) Palette.ink else when {
                    column == 1 && value == "Connected" -> Palette.green
                    column == 1 && value == "Disconnected" -> Palette.red
                    column == 2 && value == "Primary" -> Palette.accent
                    column == 2 && value == "Replica" -> Palette.blue
                    else -> Palette.ink
                }
                toolTipText = value?.toString()
                return this
            }
        })
        add(JScrollPane(nodeTable).apply {
            preferredSize = Dimension(0, 116)
            border = MatteBorder(1, 0, 0, 0, Palette.line)
            viewport.background = Color.WHITE
            setColumnHeaderView(nodeTable.tableHeader)
        }, BorderLayout.SOUTH)
    }

    private fun buildActivity() = card().apply {
        layout = BorderLayout(0, 8)
        preferredSize = Dimension(0, 145)
        border = CompoundBorder(RoundedBorder(), EmptyBorder(12, 17, 10, 17))
        add(JPanel(BorderLayout()).apply {
            isOpaque = false
            add(label("Request history", 13, true), BorderLayout.WEST)
            add(ActionButton("Clear history").apply {
                preferredSize = Dimension(103, 27)
                addActionListener { activityModel.rowCount = 0 }
            }, BorderLayout.EAST)
        }, BorderLayout.NORTH)
        styleTable(activityTable)
        activityTable.columnModel.getColumn(0).preferredWidth = 80
        activityTable.columnModel.getColumn(1).preferredWidth = 100
        activityTable.columnModel.getColumn(2).preferredWidth = 155
        activityTable.columnModel.getColumn(3).preferredWidth = 85
        activityTable.columnModel.getColumn(4).preferredWidth = 700
        activityTable.rowHeight = 25
        add(JScrollPane(activityTable).apply {
            border = null; viewport.background = Color.WHITE
            setColumnHeaderView(activityTable.tableHeader)
        }, BorderLayout.CENTER)
    }

    private fun connect() {
        val config = try {
            timeoutField.commitEdit(); attemptsField.commitEdit()
            ConnectionSettings(hostField.text, portField.text.trim().toIntOrNull() ?: 0,
                (timeoutField.value as Number).toInt(), (attemptsField.value as Number).toInt())
        } catch (e: Exception) {
            showResult("Check connection settings", e.message ?: "Enter a valid host and port.", true)
            return
        }
        client?.close()
        client = UdpClient()
        settings = config
        generation++
        snapshot = null; placement = null; locatedKey = null
        updateCluster()
        setBadge("CONNECTING", Palette.amber, Color(0xFFF5E2))
        connectionNote.text = "Checking ${config.endpoint}…"
        submit(Operation.STATUS, record = true) { reply ->
            require(reply.frame.status == Status.OK) { reply.frame.status.explanation }
            snapshot = Protocol.decodeStatus(reply.frame.payload)
            connected = true
            setBadge("CONNECTED", Palette.green, Color(0xE6F4EE))
            connectionNote.text = "${config.endpoint} · ${reply.elapsedMs} ms · refreshes every 2 seconds"
            freshness.text = "Updated ${time()}"
            preferences?.let { runCatching { it.put("host", config.normalizedHost); it.putInt("port", config.port) } }
            showResult("Connected to ${config.endpoint}", "Use the workspace to store, read or locate a key.")
            updateCluster()
            pollTimer.start()
        }
    }

    fun disconnect() {
        generation++
        connected = false; busy = false
        pollTimer.stop()
        client?.close(); client = null
        setBadge("NOT CONNECTED", Palette.muted, Color(0xEBF0F5))
        connectionNote.text = "Session ended. Choose a node and connect again."
        freshness.text = if (snapshot == null) "Waiting for first snapshot" else "Last snapshot · offline"
        placement = null; locatedKey = null
        locationText.text = "Locate a key to see its primary and replica."
        updateCluster(); updateControls()
    }

    private fun refresh(manual: Boolean) {
        if (!connected || busy) return
        submit(Operation.STATUS, record = manual) { reply ->
            require(reply.frame.status == Status.OK) { reply.frame.status.explanation }
            val updated = Protocol.decodeStatus(reply.frame.payload)
            val previousNodes = snapshot?.nodes
            snapshot = updated
            // A location is a snapshot too. Clear it when membership or peer state changes.
            if (placement != null && previousNodes != updated.nodes) {
                placement = null; locatedKey = null
                locationText.text = "Cluster changed. Locate the key again for current placement."
            }
            freshness.text = "Updated ${time()}"
            connectionNote.text = "${settings!!.endpoint} · ${reply.elapsedMs} ms · ${if (autoRefresh.isSelected) "live refresh on" else "manual refresh"}"
            updateCluster()
        }
    }

    private fun validateKey(): Boolean {
        val n = keyField.text.toByteArray(Charsets.UTF_8).size
        if (n > Protocol.MAX_KEY) {
            showResult("Key is too large", "Use at most 128 UTF-8 bytes. Current key: $n bytes.", true)
            keyField.requestFocusInWindow()
            return false
        }
        return true
    }

    private fun execute(operation: Operation) {
        if (!connected || busy || !validateKey()) return
        val key = keyField.text
        val value = valueField.text
        if (operation == Operation.PUT && value.toByteArray(Charsets.UTF_8).size > Protocol.MAX_VALUE) {
            showResult("Value is too large", "Use at most 1,024 UTF-8 bytes.", true); return
        }
        submit(operation, key, value, record = true) { reply ->
            val frame = reply.frame
            responseNote.text = "${reply.elapsedMs} ms · ${reply.attempts} attempt(s) · request ${frame.requestId.hexId()}"
            if (frame.status != Status.OK) {
                showResult(frame.status.name, frame.status.explanation, frame.status != Status.NOT_FOUND, keepNote = true)
            } else when (operation) {
                Operation.GET -> {
                    val bytes = Protocol.decodeValue(frame.payload)
                    val text = runCatching { Protocol.text(bytes) }.getOrElse {
                        "Binary value (${bytes.size} bytes), shown as hex:\n" + bytes.joinToString(" ") { "%02x".format(it.toInt() and 0xff) }
                    }
                    showResult("Value retrieved", text.ifEmpty { "(empty value)" }, keepNote = true)
                }
                Operation.PUT -> showResult("Value saved", "PUT completed for \"$key\". Read it through another node to check replication.", keepNote = true)
                Operation.DELETE -> showResult("Key deleted", "DELETE completed for \"$key\". A deletion marker prevents old copies from restoring it.", keepNote = true)
                Operation.LOCATE -> {
                    placement = Protocol.decodeLocation(frame.payload)
                    locatedKey = key
                    locationText.text = "Hash ${placement!!.keyHash.hexId()}\n" + placement!!.nodes.mapIndexed { i, n ->
                        "${if (i == 0) "Primary" else "Replica"}: ${n.address} (${n.state.label})"
                    }.joinToString("\n")
                    showResult("Key placement located", locationText.text + "\n\nPlacement shows where the key belongs; it does not prove the key exists.", keepNote = true)
                    updateCluster()
                }
                else -> Unit
            }
            if (operation == Operation.PUT || operation == Operation.DELETE) {
                // Defer until submit() clears its busy flag, so one immediate status refresh follows the write.
                SwingUtilities.invokeLater { if (connected && !busy) refresh(manual = false) }
            }
        }
    }

    private fun submit(operation: Operation, key: String = "", value: String = "", record: Boolean, success: (Reply) -> Unit) {
        if (busy) return
        val session = generation
        val activeClient = client ?: return
        val config = settings ?: return
        busy = true; updateControls()
        worker.submit {
            val result = runCatching { activeClient.request(config, operation, key, value) }
            SwingUtilities.invokeLater {
                if (generation != session) return@invokeLater
                try {
                    val reply = result.getOrThrow()
                    // Decode before recording success, so malformed payloads cannot be logged as successful operations.
                    success(reply)
                    if (record) addActivity(operation.name, reply.frame.status.name, "${reply.elapsedMs} ms",
                        if (operation == Operation.STATUS) config.endpoint else key.ifEmpty { "(empty key)" })
                } catch (e: Exception) {
                    val message = when (e) {
                        is java.net.UnknownHostException -> "Cannot resolve ${config.normalizedHost}. Check the node hostname."
                        else -> e.message ?: e.javaClass.simpleName
                    }
                    showResult("Request could not complete", message, true)
                    addActivity(operation.name, "ERROR", "—", message)
                    // A failed poll invalidates the connection display, rather than showing stale green nodes.
                    connected = false
                    pollTimer.stop()
                    setBadge("UNREACHABLE", Palette.red, Color(0xFBECEF))
                    connectionNote.text = "${config.endpoint} did not provide a valid reply. Reconnect to try again."
                    freshness.text = if (snapshot == null) "No snapshot available" else "Last snapshot · offline"
                    placement = null; locatedKey = null
                    locationText.text = "Reconnect and locate a key to see current placement."
                    updateCluster()
                } finally { busy = false; updateControls() }
            }
        }
    }

    private fun showResult(title: String, text: String, error: Boolean = false, keepNote: Boolean = false) {
        responseTitle.text = title
        responseTitle.foreground = if (error) Palette.red else Palette.ink
        if (!keepNote) responseNote.text = "${time()} · session response"
        responseText.text = text
        responseText.caretPosition = 0
        copyButton.isEnabled = text.isNotEmpty()
    }

    private fun updateCluster() {
        val s = snapshot
        metrics[0].value.text = if (connected && s != null) s.nodes.size.toString() else "—"
        metrics[1].value.text = if (connected && s != null) s.nodes.count { it.state == NodeState.CONNECTED }.toString() else "—"
        metrics[2].value.text = if (connected && s != null) s.localKeyCount.toString() else "—"
        metrics[3].value.text = if (connected && s != null) "${s.replicationFactor}×" else "—"
        nodeModel.rowCount = 0
        s?.nodes?.forEach { n ->
            val role = when (placement?.nodes?.indexOfFirst { it.id == n.id }) { 0 -> "Primary"; 1 -> "Replica"; else -> "—" }
            nodeModel.addRow(arrayOf(n.address, if (connected) n.state.label else "Last seen", role, n.id.hexId()))
        }
        topology.snapshot = s
        topology.placement = placement
        topology.online = connected
        topology.repaint()
    }

    private fun updateControls() {
        commandButtons.forEach { it.isEnabled = connected && !busy }
        refreshButton.isEnabled = connected && !busy
        connectButton.text = when { connected -> "Disconnect"; busy -> "Cancel"; else -> "Connect" }
        listOf(hostField, portField, timeoutField, attemptsField).forEach { it.isEnabled = !connected && !busy }
        copyButton.isEnabled = responseText.text.isNotEmpty()
    }

    private fun updateCounters() {
        val k = keyField.text.toByteArray(Charsets.UTF_8).size
        val v = valueField.text.toByteArray(Charsets.UTF_8).size
        keyCounter.text = "$k / 128 bytes"
        valueCounter.text = "$v / 1,024 bytes"
        keyCounter.foreground = if (k > 128) Palette.red else Palette.muted
        valueCounter.foreground = if (v > 1024) Palette.red else Palette.muted
    }

    private fun setBadge(text: String, fg: Color, bg: Color) {
        connectionBadge.text = "  $text  "
        connectionBadge.font = Palette.font(10, true)
        connectionBadge.isOpaque = true
        connectionBadge.foreground = fg
        connectionBadge.background = bg
        connectionBadge.border = EmptyBorder(5, 4, 5, 4)
    }

    private fun addActivity(operation: String, result: String, latency: String, detail: String) {
        activityModel.insertRow(0, arrayOf(time(), operation, result, latency, detail.replace('\n', ' ').take(220)))
        if (activityModel.rowCount > 200) activityModel.removeRow(activityModel.rowCount - 1)
    }

    private fun showGuide() {
        val text = """
            KV Console connects directly to your C++ database over UDP.

            1. Start the backend nodes on Linux (or WSL on Windows).
            2. Enter an entry node's host and UDP port, then Connect.
            3. PUT saves or updates a UTF-8 text value. GET reads it.
            4. Locate highlights the primary and replica. It does not test existence.
            5. DELETE asks for confirmation. Refresh checks cluster membership.

            The cluster view is the entry node's view, not an independent health check.
            Key counts include copies on that entry node, not unique cluster records.
            Node states refresh every two seconds while Live refresh is checked.

            Demo: stop a node in its Linux terminal, observe its state, read from a
            surviving node, then restart it to show recovery. This UI does not
            stop backend processes. Affected writes may fail while a replica is down.

            In-memory data is lost if both copies fail. Use a trusted network.
            The desktop client needs Java 17 or newer. See desktop-ui/README.md.
        """.trimIndent()
        JOptionPane.showMessageDialog(this, JTextArea(text).apply {
            isEditable = false; font = Palette.font(13); isOpaque = false
        }, "Project guide", JOptionPane.INFORMATION_MESSAGE)
    }

    override fun close() {
        pollTimer.stop()
        generation++
        client?.close()
        worker.shutdownNow()
    }
}

private class TopologyView : JPanel() {
    var snapshot: ClusterSnapshot? = null
    var placement: KeyLocation? = null
    var online = false
    init { isOpaque = false; minimumSize = Dimension(0, 120) }

    override fun paintComponent(graphics: Graphics) {
        super.paintComponent(graphics)
        val g = graphics.create() as Graphics2D
        g.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON)
        val s = snapshot
        if (s == null || s.nodes.isEmpty()) {
            val y = height / 2
            g.color = Color(0xECF2F7)
            g.fillOval(9, y - 19, 38, 38)
            g.color = Palette.muted; g.font = Palette.font(13, true)
            centered(g, "KV", 28, y + 5)
            g.font = Palette.font(12)
            g.drawString("Your cluster will appear here", 59, y - 2)
            g.font = Palette.font(10)
            g.drawString("Connect to a node to discover its peers", 59, y + 15)
            g.dispose(); return
        }
        // Keep the diagram readable for the 3–5-node course demo. The table lists all reported nodes.
        val nodes = s.nodes.take(5)
        val self = nodes.firstOrNull { it.id == s.nodeId } ?: nodes.first()
        val peers = nodes.filter { it.id != self.id }
        val ordered = peers.take(peers.size / 2) + self + peers.drop(peers.size / 2)
        val cy = (height - 42).coerceIn(18, 35)
        val points = mutableMapOf<Long, Point>()
        ordered.forEachIndexed { i, n ->
            val x = if (ordered.size == 1) width / 2 else 58 + ((width - 116) * i / (ordered.size - 1))
            points[n.id] = Point(x, cy)
        }
        val entry = points.getValue(self.id)
        for (n in peers) {
            val p = points.getValue(n.id)
            g.color = if (online && n.state == NodeState.CONNECTED) Color(0xB1D7D5) else Palette.line
            g.stroke = if (online && n.state == NodeState.CONNECTED) BasicStroke(1.5f)
            else BasicStroke(1f, BasicStroke.CAP_BUTT, BasicStroke.JOIN_MITER, 10f, floatArrayOf(4f, 4f), 0f)
            g.draw(java.awt.geom.QuadCurve2D.Double(entry.x.toDouble(), entry.y.toDouble(),
                (entry.x + p.x) / 2.0, 0.0, p.x.toDouble(), p.y.toDouble()))
        }
        for (n in nodes) {
            val p = points[n.id] ?: continue
            val role = placement?.nodes?.indexOfFirst { it.id == n.id } ?: -1
            val color = when {
                !online -> Palette.muted
                role == 0 -> Palette.accent
                role == 1 -> Palette.blue
                n.state == NodeState.SELF -> Palette.ink
                n.state == NodeState.CONNECTED -> Palette.green
                n.state == NodeState.CONNECTING -> Palette.amber
                else -> Palette.red
            }
            g.color = Color.WHITE
            g.fill(Ellipse2D.Double(p.x - 15.0, p.y - 15.0, 30.0, 30.0))
            g.color = color; g.stroke = BasicStroke(2f)
            g.drawOval(p.x - 14, p.y - 14, 28, 28)
            g.font = Palette.font(9, true)
            centered(g, if (n.id == self.id) "YOU" else "N${nodes.indexOf(n) + 1}", p.x, p.y + 4)
            g.font = Palette.font(10)
            // Shorten visual labels only; the complete address remains in the table.
            val address = if (n.address.length > 25) "…${n.address.takeLast(23)}" else n.address
            centered(g, address, p.x, p.y + 27)
            if (role >= 0) {
                g.font = Palette.font(9, true)
                centered(g, if (role == 0) "PRIMARY" else "REPLICA", p.x, p.y + 40)
            }
        }
        g.dispose()
    }
    private fun centered(g: Graphics2D, text: String, x: Int, y: Int) = g.drawString(text, x - g.fontMetrics.stringWidth(text) / 2, y)
}

class ActionButton(text: String, private val primary: Boolean = false, private val danger: Boolean = false) : JButton(text) {
    init {
        font = Palette.font(11, true)
        isFocusPainted = true
        isContentAreaFilled = false
        isBorderPainted = false
        isOpaque = false
        cursor = Cursor.getPredefinedCursor(Cursor.HAND_CURSOR)
        border = EmptyBorder(9, 13, 9, 13)
        preferredSize = Dimension(preferredSize.width, 35)
        getAccessibleContext().accessibleName = text
    }
    override fun paintComponent(graphics: Graphics) {
        val g = graphics.create() as Graphics2D
        g.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON)
        g.color = when {
            !isEnabled -> Color(0xEDF1F5)
            primary && model.isRollover -> Color(0x076B76)
            primary -> Palette.accent
            danger -> Color(0xFBEFF0)
            model.isRollover -> Color(0xE7EEF4)
            else -> Color(0xF0F4F8)
        }
        g.fillRoundRect(0, 0, width, height, 9, 9)
        foreground = when { !isEnabled -> Color(0x9EAAB8); primary -> Color.WHITE; danger -> Palette.red; else -> Palette.ink }
        g.dispose()
        super.paintComponent(graphics)
    }
}

private class Metric(title: String) : JPanel(BorderLayout(0, 5)) {
    val value = label("—", 23, true)
    init {
        background = Color.WHITE
        border = CompoundBorder(RoundedBorder(), EmptyBorder(8, 10, 7, 10))
        add(label(title, 10), BorderLayout.NORTH)
        add(value, BorderLayout.CENTER)
    }
}

private class RoundedBorder : AbstractBorder() {
    override fun paintBorder(c: Component, g: Graphics, x: Int, y: Int, width: Int, height: Int) {
        val g2 = g.create() as Graphics2D
        g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON)
        g2.color = Palette.line
        g2.drawRoundRect(x, y, width - 1, height - 1, 12, 12)
        g2.dispose()
    }
    override fun getBorderInsets(c: Component) = Insets(1, 1, 1, 1)
}

private fun label(text: String, size: Int = 13, bold: Boolean = false) = JLabel(text).apply {
    font = Palette.font(size, bold)
    foreground = if (bold) Palette.ink else Palette.muted
}
private fun card() = JPanel().apply { background = Color.WHITE; border = RoundedBorder() }
private fun sectionTitle(title: String, subtitle: String) = JPanel(BorderLayout(0, 5)).apply {
    isOpaque = false
    add(label(title, 18, true), BorderLayout.NORTH); add(label(subtitle, 11), BorderLayout.SOUTH)
}
private fun fieldHeading(title: String, counter: JLabel) = JPanel(BorderLayout()).apply {
    isOpaque = false
    add(label(title, 10, true), BorderLayout.WEST); add(counter, BorderLayout.EAST)
}
private fun styleField(field: JTextField) {
    field.font = Palette.font(13)
    field.foreground = Palette.ink
    field.border = CompoundBorder(LineBorder(Palette.line), EmptyBorder(7, 9, 7, 9))
}
private fun styleTable(table: JTable) {
    table.rowHeight = 29
    table.showHorizontalLines = true; table.showVerticalLines = false
    table.gridColor = Color(0xEDF1F5)
    table.foreground = Palette.ink
    table.background = Color.WHITE
    table.selectionBackground = Palette.accentLight
    table.selectionForeground = Palette.ink
    table.tableHeader.background = Color(0xF7F9FC)
    table.tableHeader.foreground = Palette.muted
    table.tableHeader.reorderingAllowed = false
    table.tableHeader.preferredSize = Dimension(0, 26)
    table.fillsViewportHeight = true
}
private fun onDocumentChange(action: () -> Unit) = object : DocumentListener {
    override fun insertUpdate(e: DocumentEvent) = action()
    override fun removeUpdate(e: DocumentEvent) = action()
    override fun changedUpdate(e: DocumentEvent) = action()
}
private fun time(): String = LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss"))
