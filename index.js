const JavaString = Java.type("java.lang.String")

const KEEPALIVE_MS = 30_000
const RECONNECT_MS = 5_000
const MAX_RECONNECT_MS = 5 * 60 * 1000
const SUBACK_REFUSED = 0x80

// MQTT packets
const PKT_CONNECT = 0x10
const PKT_CONNACK = 0x20
const PKT_PUBLISH = 0x30
const PKT_SUBSCRIBE = 0x82
const PKT_SUBACK = 0x90
const PKT_PINGREQ = 0xC0
const PKT_PINGRESP = 0xD0
const PKT_DISCONNECT = 0xE0
const PKT_UNSUBSCRIBE = 0xA2


const ConsoleLog = (...strings) => console.log("§6[MQTT] §r" + strings.join(" | "))

const gzipDecompress = (byteArray) => {
    const input = new ByteArrayInputStream(byteArray)
    const gz = new GZIPInputStream(input)
    const out = new ByteArrayOutputStream()
    const buffer = JavaArray.newInstance(Byte.TYPE, 4096)
    let n
    while ((n = gz.read(buffer)) != -1) {
        out.write(buffer, 0, n)
    }
    gz.close()
    out.close()
    return new JavaString(out.toByteArray(), "UTF-8")
}

export class MQTTClient {
    constructor(
        hostURL,
        hostPort,
        hostUsername,
        hostPassword,
        certPaths = [],
        subscriptions = [],
        clientID = null,
    ) {
        this.hostURL = hostURL
        this.hostPort = hostPort
        this.hostUsername = hostUsername
        this.hostPassword = hostPassword
        this.clientID = clientID ?? `ct-receiver-${UUID.randomUUID().toString()}`
        this.certPaths = certPaths

        this.socket = null
        this.outStream = null
        this.inStream = null
        this.connected = false
        this.running = false
        this.topicCallbacks = {}
        this.compressionTypes = {}
        this.pingOutstanding = false
        this.reconnectDelay = RECONNECT_MS
        this.connectionID = new AtomicInteger(0)
        subscriptions.forEach(({ topic, callback, compressionType }) => {
            this.subscribe(topic, callback, compressionType)
        })

        register("gameLoad", () => {
            this.start()
        })
        register("gameUnload", () => {
            this.stop()
        })
    }

    start() {
        if (this.running) return
        this.running = true
        this.reconnectDelay = RECONNECT_MS
        this._startConnectThread(0)
    }
    stop() {
        if (!this.running) return
        this.running = false
        this.connectionID.incrementAndGet()
        this._disconnect()
    }
    subscribe(topic, callback = null, compressionType = null) {
        if (!topic) return
        this.topicCallbacks[topic] = callback
        if (compressionType) {
            this.compressionTypes[topic] = compressionType
        }
        if (this.connected) {
            this._sendSubscribe(topic)
        }
    }
    unsubscribe(topic) {
        delete this.topicCallbacks[topic]
        delete this.compressionTypes[topic]
        if (this.connected) {
            this._sendUnsubscribe(topic)
            ConsoleLog(`Unsubscribed from: ${topic}`)
        }
    }

    _buildSSLSocketFactory() {
        const cf = CertificateFactory.getInstance("X.509")

        const ks = KeyStore.getInstance(KeyStore.getDefaultType())
        ks.load(null, null)
        this.certPaths.forEach((path) => {
            const certName = path.substring(path.lastIndexOf("/") + 1)
            const fis = new FileInputStream(path)
            const cert = cf.generateCertificate(fis)
            fis.close()
            ks.setCertificateEntry(certName, cert)
        })

        const tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
        tmf.init(ks)

        const ctx = SSLContext.getInstance("TLS")
        ctx.init(null, tmf.getTrustManagers(), null)

        return ctx.getSocketFactory()
    }
    _isCurrentConnection(connectionID) {
        return this.running && this.connectionID.get() == connectionID
    }
    _startConnectThread(delay) {
        const connectionID = this.connectionID.incrementAndGet()
        new Thread(() => {
            if (delay > 0) {
                Thread.sleep(delay)
            }
            this._connect(connectionID)
        }).start()
    }
    _connect(connectionID) {
        if (!this._isCurrentConnection(connectionID)) return
        try {
            ConsoleLog(`Connecting to ${this.hostURL}:${this.hostPort}`)

            const factory = this._buildSSLSocketFactory()
            const socket = factory.createSocket(this.hostURL, this.hostPort)
            if (!this._isCurrentConnection(connectionID)) {
                socket.close()
                return
            }
            this.socket = socket
            this.socket.setSoTimeout(0)
            this.socket.setTcpNoDelay(true)

            this.inStream = new DataInputStream(this.socket.getInputStream())
            this.outStream = new DataOutputStream(this.socket.getOutputStream())

            this._sendConnect()
            this._waitForConnack()

            Object.keys(this.topicCallbacks).forEach((topic) => {
                this._sendSubscribe(topic)
                if (this._waitForSuback()) {
                    ConsoleLog(`Subscribed to: ${topic}`)
                } else {
                    ConsoleLog(`Broker refused the subscription to: ${topic}`)
                }
            })
            this.reconnectDelay = RECONNECT_MS
            this.pingOutstanding = false
            this.connected = true

            this._startPingThread(connectionID)
            this._readLoop(connectionID)

        } catch (e) {
            if (!this._isCurrentConnection(connectionID)) return
            ConsoleLog("Connection failed:", e, e.stack)
            this._scheduleReconnect(connectionID)
        }
    }
    _scheduleReconnect(connectionID) {
        if (!this.running || !this.connectionID.compareAndSet(connectionID, connectionID + 1)) return
        this.connected = false
        this._closeSocket()
        const delay = this.reconnectDelay
        this.reconnectDelay = Math.min(delay * 2, MAX_RECONNECT_MS)
        ConsoleLog(`Reconnecting in ${delay / 1000}s...`)
        this._startConnectThread(delay)
    }
    _disconnect() {
        this.connected = false
        try {
            if (this.socket && !this.socket.isClosed()) {
                this._sendDisconnect()
            }
        } catch (e) {
            ConsoleLog("Disconnect failed:", e, e.stack)
        }
        this._closeSocket()
    }
    _closeSocket() {
        try {
            if (this.socket) {
                this.socket.close()
            }
        } catch (e) {
            ConsoleLog("Socket close failed:", e, e.stack)
        }
    }
    _readLoop(connectionID) {
        try {
            while (this._isCurrentConnection(connectionID)) {
                let packetType = this.inStream.readByte() & 0xF0
                let remaining = this._readRemainingLength()

                if (packetType == PKT_PUBLISH) {
                    this._handlePublish(remaining)
                } else if (packetType == PKT_SUBACK) {
                    if (!this._readSuback(remaining)) {
                        ConsoleLog("Broker refused a subscription.")
                    }
                } else if (packetType == PKT_PINGRESP) {
                    this.pingOutstanding = false
                } else {
                    this._skipPacket(remaining)
                }
            }
        } catch (e) {
            if (!this._isCurrentConnection(connectionID)) return
            ConsoleLog("Read error:", e, e.stack)
            this._scheduleReconnect(connectionID)
        }
    }
    _startPingThread(connectionID) {
        new Thread(() => {
            while (true) {
                Thread.sleep(KEEPALIVE_MS)
                if (!this._isCurrentConnection(connectionID)) return
                try {
                    if (this.pingOutstanding) {
                        throw new Error("no PINGRESP received")
                    }
                    this.pingOutstanding = true
                    this._sendPingReq()
                } catch (e) {
                    ConsoleLog("Ping failed:", e, e.stack)
                    this._scheduleReconnect(connectionID)
                    return
                }
            }
        }).start()
    }
    _writePacket(firstByte, bodyFn) {
        const buf = new ByteArrayOutputStream()
        bodyFn(buf)
        const body = buf.toByteArray()

        const packet = new ByteArrayOutputStream()
        packet.write(firstByte)

        let len = body.length
        do {
            let digit = len % 128
            len = Math.floor(len / 128)
            if (len > 0) {
                digit |= 0x80
            }
            packet.write(digit)
        } while (len > 0)

        packet.write(body, 0, body.length)

        const bytes = packet.toByteArray()
        this.outStream.write(bytes, 0, bytes.length)
        this.outStream.flush()
    }
    _sendConnect() {
        const keepaliveSec = Math.floor(KEEPALIVE_MS / 1000)
        this._writePacket(PKT_CONNECT, (buf) => {
            // Protocol name "MQTT"
            buf.write(0x00)
            buf.write(0x04)
            buf.write(0x4D)
            buf.write(0x51)
            buf.write(0x54)
            buf.write(0x54)
            // Protocol level 3.1.1
            buf.write(0x04)
            // Connect flags: clean session + username + password
            buf.write(0xC2)
            // Keepalive
            buf.write((keepaliveSec >> 8) & 0xFF)
            buf.write(keepaliveSec & 0xFF)
            // Payload: clientID, username, password
            this._appendString(buf, this.clientID)
            this._appendString(buf, this.hostUsername)
            this._appendString(buf, this.hostPassword)
        })
    }
    _sendSubscribe(topic) {
        this._writePacket(PKT_SUBSCRIBE, (buf) => {
            buf.write(0x00); buf.write(0x01) // packet id
            this._appendString(buf, topic)
            buf.write(0x00) // QoS 0
        })
    }
    _sendUnsubscribe(topic) {
        this._writePacket(PKT_UNSUBSCRIBE, (buf) => {
            buf.write(0x00); buf.write(0x02) // packet id
            this._appendString(buf, topic)
        })
    }
    _sendPingReq() {
        this._writePacket(PKT_PINGREQ, () => {})
    }
    _sendDisconnect() {
        this._writePacket(PKT_DISCONNECT, () => {})
    }
    _waitForConnack() {
        const b0 = this.inStream.readByte() & 0xFF
        const b1 = this.inStream.readByte() & 0xFF // remaining length, always 2
        const b2 = this.inStream.readByte() & 0xFF // session present
        const b3 = this.inStream.readByte() & 0xFF // return code
        if ((b0 & 0xF0) != PKT_CONNACK) {
            throw new Error(`Expected CONNACK (0x20), got: 0x${b0.toString(16)}`)
        }
        if (b3 != 0) {
            throw new Error(`Broker refused: ${this._connackReason(b3)}`)
        }
    }
    _waitForSuback() {
        while (true) {
            let b0 = this.inStream.readByte() & 0xFF
            let packetType = b0 & 0xF0

            if (packetType == PKT_SUBACK) {
                let remaining = this._readRemainingLength()
                return this._readSuback(remaining)
            } else if (packetType == PKT_PUBLISH) {
                // broker sent a message before SUBACK, handle it
                let remaining = this._readRemainingLength()
                this._handlePublish(remaining)
            } else {
                let remaining = this._readRemainingLength()
                this._skipPacket(remaining)
            }
        }
    }
    _readSuback(remaining) {
        const packetBytes = JavaArray.newInstance(Byte.TYPE, remaining)
        this.inStream.readFully(packetBytes)
        return (packetBytes[remaining - 1] & 0xFF) != SUBACK_REFUSED
    }
    _skipPacket(remaining) {
        this.inStream.readFully(JavaArray.newInstance(Byte.TYPE, remaining))
    }
    _handlePublish(remaining) {
        const topicLen = ((this.inStream.readByte() & 0xFF) << 8) | (this.inStream.readByte() & 0xFF)
        const topicBytes = JavaArray.newInstance(Byte.TYPE, topicLen)
        this.inStream.readFully(topicBytes)

        const payloadLen = remaining - 2 - topicLen
        const payloadBytes = JavaArray.newInstance(Byte.TYPE, payloadLen)
        this.inStream.readFully(payloadBytes)

        const topic = new JavaString(topicBytes, "UTF-8")
        const callback = this.topicCallbacks[topic]
        if (!callback) return

        try {
            const compressionType = this.compressionTypes[topic]
            let payload = payloadBytes

            if (compressionType?.includes("gzip")) {
                payload = gzipDecompress(payload)
            }
            if (compressionType?.includes("json")) {
                payload = JSON.parse(`${payload}`)
            }
            callback(payload)
        } catch (e) {
            ConsoleLog("Handler error:", e, e.stack)
        }
    }
    _appendString(buf, str) {
        const bytes = new JavaString(str).getBytes("UTF-8")
        buf.write((bytes.length >> 8) & 0xFF)
        buf.write(bytes.length & 0xFF)
        buf.write(bytes, 0, bytes.length)
    }
    _readRemainingLength() {
        let multiplier = 1, value = 0, digit
        do {
            digit = this.inStream.readByte()
            value += (digit & 0x7F) * multiplier
            multiplier *= 128
        } while ((digit & 0x80) != 0)
        return value
    }
    _connackReason(code) {
        const reasons = {
            1: "Unacceptable protocol version",
            2: "Identifier rejected",
            3: "Server unavailable",
            4: "Bad username or password",
            5: "Not authorized",
        }
        return reasons[code] || `Unknown (0x${code.toString(16)})`
    }
}
