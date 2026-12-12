package ai.openclaw.app.node

import ai.openclaw.app.gateway.GatewaySession
import android.content.Context
import android.util.Log
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.Socket
import java.net.SocketTimeoutException
import java.nio.ByteBuffer

/**
 * Handles "osc.send", "osc.sendBatch", and "osc.discover" node commands.
 * Defaults to TCP with OSC 1.1 SLIP framing (port 3032) for ETC Ion / Eos consoles,
 * with persistent socket reuse, OSC #bundle decoding, multi-packet reply streaming,
 * and UDP support.
 */
class OscSendHandler(
  @Suppress("unused") private val context: Context? = null,
) {
  private class PooledTcpConnection(
    val socket: Socket,
    val mutex: Mutex = Mutex(),
  )

  internal data class DecodedOscMessage(
    val address: String,
    val typeTags: String,
    val args: List<Any?>,
  )

  private val tcpPoolMutex = Mutex()
  private val tcpPool = mutableMapOf<String, PooledTcpConnection>()

  suspend fun handleOscSend(paramsJson: String?): GatewaySession.InvokeResult {
    return try {
      val params = parseJsonParamsObject(paramsJson)
        ?: return nodeInvokeError("INVALID_REQUEST", "osc.send requires a JSON object")

      val protocol = (params.stringParam("protocol") ?: "tcp").lowercase()
      if (protocol != "tcp" && protocol != "udp") {
        return nodeInvokeError("INVALID_REQUEST", "protocol must be 'tcp' or 'udp'")
      }

      val defaultPort = if (protocol == "tcp") 3032 else 9000
      val host = params.stringParam("host") ?: "127.0.0.1"
      val port = (params.intParam("port") ?: defaultPort).coerceIn(1, 65535)
      val address = params.stringParam("address")
        ?: return nodeInvokeError("INVALID_REQUEST", "osc.send requires 'address'")

      val framing = (params.stringParam("framing") ?: if (protocol == "tcp") "slip" else "raw").lowercase()
      if (framing != "slip" && framing != "length" && framing != "raw") {
        return nodeInvokeError("INVALID_REQUEST", "framing must be 'slip', 'length', or 'raw'")
      }

      val persistent = params.boolParam("persistent") ?: (protocol == "tcp")
      val timeoutMs = (params.intParam("timeoutMs") ?: 3000).coerceIn(100, 30_000)
      val expectReply = params.boolParam("expectReply") ?: false
      val replyTimeoutMs = (params.intParam("replyTimeoutMs") ?: 1000).coerceIn(50, 30_000)
      val maxReplies = (params.intParam("maxReplies") ?: 1).coerceIn(1, 256)
      val replyIdleMs = (params.intParam("replyIdleMs") ?: 150).coerceIn(10, 5_000)

      val args = (params["args"] as? JsonArray)
        ?.mapNotNull { it.toOscArg() }
        ?: emptyList()

      val rawPacket = buildOscPacket(address, args)

      val replies = withContext(Dispatchers.IO) {
        if (protocol == "tcp") {
          sendTcpOsc(
            host = host,
            port = port,
            rawPacket = rawPacket,
            framing = framing,
            persistent = persistent,
            timeoutMs = timeoutMs,
            expectReply = expectReply,
            replyTimeoutMs = replyTimeoutMs,
            maxReplies = maxReplies,
            replyIdleMs = replyIdleMs,
          )
        } else {
          sendUdpOsc(
            host = host,
            port = port,
            rawPacket = rawPacket,
            expectReply = expectReply,
            replyTimeoutMs = replyTimeoutMs,
            maxReplies = maxReplies,
            replyIdleMs = replyIdleMs,
          )
        }
      }

      val responseJson = buildJsonObject {
        put("ok", true)
        put("protocol", protocol)
        put("framing", framing)
        put("host", host)
        put("port", port)
        put("address", address)
        if (expectReply) {
          val first = replies.firstOrNull()
          if (first != null) {
            put("reply", first.toJsonObject())
          }
          put(
            "replies",
            buildJsonArray {
              replies.forEach { add(it.toJsonObject()) }
            },
          )
        }
      }

      GatewaySession.InvokeResult.ok(responseJson.toString())
    } catch (e: Exception) {
      Log.e(TAG, "osc.send failed", e)
      nodeInvokeError("OSC_SEND_FAILED", e.message ?: "osc.send failed")
    }
  }

  suspend fun handleOscSendBatch(paramsJson: String?): GatewaySession.InvokeResult {
    return try {
      val params = parseJsonParamsObject(paramsJson)
        ?: return nodeInvokeError("INVALID_REQUEST", "osc.sendBatch requires a JSON object")

      val protocol = (params.stringParam("protocol") ?: "tcp").lowercase()
      if (protocol != "tcp" && protocol != "udp") {
        return nodeInvokeError("INVALID_REQUEST", "protocol must be 'tcp' or 'udp'")
      }

      val defaultPort = if (protocol == "tcp") 3032 else 9000
      val host = params.stringParam("host") ?: "127.0.0.1"
      val port = (params.intParam("port") ?: defaultPort).coerceIn(1, 65535)
      val framing = (params.stringParam("framing") ?: if (protocol == "tcp") "slip" else "raw").lowercase()
      if (framing != "slip" && framing != "length" && framing != "raw") {
        return nodeInvokeError("INVALID_REQUEST", "framing must be 'slip', 'length', or 'raw'")
      }

      val persistent = params.boolParam("persistent") ?: (protocol == "tcp")
      val timeoutMs = (params.intParam("timeoutMs") ?: 3000).coerceIn(100, 30_000)
      val adaptive = params.boolParam("adaptive") ?: true
      val initialDelayMs = (params.intParam("delayMs") ?: 15).coerceIn(0, 5_000).toLong()
      val minDelayMs = (params.intParam("minDelayMs") ?: 3).coerceIn(0, 5_000).toLong()
      val maxDelayMs = (params.intParam("maxDelayMs") ?: 150).coerceIn(minDelayMs.toInt(), 10_000).toLong()
      val pingEvery = (params.intParam("pingEvery") ?: 25).coerceIn(0, 1_000)
      val pingWarnMs = (params.intParam("pingWarnMs") ?: 50).coerceIn(5, 10_000).toLong()

      val commands = params["commands"] as? JsonArray
        ?: return nodeInvokeError("INVALID_REQUEST", "osc.sendBatch requires a 'commands' array")

      data class BatchItem(
        val address: String,
        val rawPacket: ByteArray,
        val explicitDelayMs: Long?,
      )

      val items = commands.mapIndexed { idx, el ->
        val obj = el as? JsonObject
          ?: return nodeInvokeError("INVALID_REQUEST", "commands[$idx] must be a JSON object")
        val addr = obj.stringParam("address")
          ?: return nodeInvokeError("INVALID_REQUEST", "commands[$idx] missing 'address'")
        val args = (obj["args"] as? JsonArray)?.mapNotNull { it.toOscArg() } ?: emptyList()
        val overrideDelay = obj.intParam("delayMs")?.toLong()?.coerceIn(0L, 10_000L)
        BatchItem(
          address = addr,
          rawPacket = buildOscPacket(addr, args),
          explicitDelayMs = overrideDelay,
        )
      }

      data class BatchStats(
        val sent: Int,
        val finalDelayMs: Long,
        val minSeenDelayMs: Long,
        val peakDelayMs: Long,
        val pingCount: Int,
        val avgPingMs: Long,
      )

      val stats = withContext(Dispatchers.IO) {
        var currentDelay = initialDelayMs
        var minSeen = initialDelayMs
        var peakSeen = initialDelayMs
        var writeEmaNs = 0.0
        var cleanStreak = 0
        var pingCount = 0
        var totalPingMs = 0L

        suspend fun writeLoop(socket: Socket) {
          val out = socket.getOutputStream()
          val pingBytes = if (pingEvery > 0 && protocol == "tcp") {
            frameTcpPacket(buildOscPacket("/eos/ping", listOf("batch_probe")), framing)
          } else {
            null
          }

          items.forEachIndexed { index, item ->
            val framed = frameTcpPacket(item.rawPacket, framing)
            val tWrite0 = System.nanoTime()
            out.write(framed)
            out.flush()
            val writeNs = (System.nanoTime() - tWrite0).coerceAtLeast(1L)

            if (adaptive && item.explicitDelayMs == null) {
              if (writeEmaNs == 0.0) {
                writeEmaNs = writeNs.toDouble()
              } else {
                if (writeNs > writeEmaNs * 2.2 && writeNs > 1_500_000L) {
                  currentDelay = ((currentDelay * 1.5).toLong() + 2L).coerceIn(minDelayMs, maxDelayMs)
                  cleanStreak = 0
                } else {
                  cleanStreak++
                  if (cleanStreak >= 5 && currentDelay > minDelayMs) {
                    currentDelay = (currentDelay - 1L).coerceAtLeast(minDelayMs)
                    cleanStreak = 0
                  }
                }
                writeEmaNs = (0.2 * writeNs) + (0.8 * writeEmaNs)
              }
            }

            if (pingBytes != null && pingEvery > 0 && (index + 1) % pingEvery == 0 && index < items.lastIndex) {
              val tPing0 = System.nanoTime()
              out.write(pingBytes)
              out.flush()
              runCatching {
                readTcpReplies(socket, framing, replyTimeoutMs = 400, maxReplies = 1, replyIdleMs = 25)
              }
              val pingMs = (System.nanoTime() - tPing0) / 1_000_000L
              pingCount++
              totalPingMs += pingMs

              if (adaptive) {
                if (pingMs > pingWarnMs) {
                  currentDelay = ((currentDelay * 1.75).toLong() + 4L).coerceIn(minDelayMs, maxDelayMs)
                  cleanStreak = 0
                } else if (pingMs < (pingWarnMs / 2L) && currentDelay > minDelayMs) {
                  currentDelay = (currentDelay - 1L).coerceAtLeast(minDelayMs)
                }
              }
            }

            if (currentDelay < minSeen) minSeen = currentDelay
            if (currentDelay > peakSeen) peakSeen = currentDelay

            val sleepMs = item.explicitDelayMs ?: currentDelay
            if (sleepMs > 0L && index < items.lastIndex) {
              delay(sleepMs)
            }
          }
        }

        if (protocol == "tcp") {
          withTcpSocket(host = host, port = port, persistent = persistent, timeoutMs = timeoutMs) { socket ->
            writeLoop(socket)
          }
        } else {
          DatagramSocket().use { socket ->
            val inetAddr = InetAddress.getByName(host)
            items.forEachIndexed { index, item ->
              socket.send(DatagramPacket(item.rawPacket, item.rawPacket.size, inetAddr, port))
              val sleepMs = item.explicitDelayMs ?: currentDelay
              if (sleepMs > 0L && index < items.lastIndex) {
                delay(sleepMs)
              }
            }
          }
        }

        BatchStats(
          sent = items.size,
          finalDelayMs = currentDelay,
          minSeenDelayMs = minSeen,
          peakDelayMs = peakSeen,
          pingCount = pingCount,
          avgPingMs = if (pingCount > 0) totalPingMs / pingCount else -1L,
        )
      }

      val responseJson = buildJsonObject {
        put("ok", true)
        put("protocol", protocol)
        put("framing", framing)
        put("host", host)
        put("port", port)
        put("sent", stats.sent)
        put("finalDelayMs", stats.finalDelayMs)
        put("minDelayMs", stats.minSeenDelayMs)
        put("peakDelayMs", stats.peakDelayMs)
        put("pingCount", stats.pingCount)
        put("avgPingMs", stats.avgPingMs)
      }

      GatewaySession.InvokeResult.ok(responseJson.toString())
    } catch (e: Exception) {
      Log.e(TAG, "osc.sendBatch failed", e)
      nodeInvokeError("OSC_SEND_BATCH_FAILED", e.message ?: "osc.sendBatch failed")
    }
  }

  suspend fun handleOscDiscover(paramsJson: String?): GatewaySession.InvokeResult {
    return try {
      val params = if (paramsJson.isNullOrBlank()) {
        JsonObject(emptyMap())
      } else {
        parseJsonParamsObject(paramsJson)
          ?: return nodeInvokeError("INVALID_REQUEST", "osc.discover requires a JSON object")
      }

      val port = (params.intParam("port") ?: 3032).coerceIn(1, 65535)
      val timeoutMs = (params.intParam("timeoutMs") ?: 350).coerceIn(50, 5_000)
      val probePing = params.boolParam("probePing") ?: true
      val explicitSubnet = params.stringParam("subnet")

      val prefixes = if (explicitSubnet != null) {
        val parts = explicitSubnet.trim().trimEnd('.').split('.')
        if (parts.size < 3) {
          return nodeInvokeError("INVALID_REQUEST", "subnet must look like '10.101.90'")
        }
        listOf("${parts[0]}.${parts[1]}.${parts[2]}")
      } else {
        detectLocalSubnets()
      }

      if (prefixes.isEmpty()) {
        return nodeInvokeError("DISCOVERY_FAILED", "no active IPv4 subnets found on device")
      }

      val discovered = withContext(Dispatchers.IO) {
        scanSubnets(
          prefixes = prefixes,
          port = port,
          timeoutMs = timeoutMs,
          probePing = probePing,
        )
      }

      val result = buildJsonObject {
        put("ok", true)
        put("port", port)
        put(
          "subnetsScanned",
          buildJsonArray {
            prefixes.forEach { add(JsonPrimitive("$it.0/24")) }
          },
        )
        put("count", discovered.size)
        put(
          "consoles",
          buildJsonArray {
            discovered.forEach { add(it) }
          },
        )
      }

      GatewaySession.InvokeResult.ok(result.toString())
    } catch (e: Exception) {
      Log.e(TAG, "osc.discover failed", e)
      nodeInvokeError("OSC_DISCOVER_FAILED", e.message ?: "osc.discover failed")
    }
  }

  /** Closes and clears all cached persistent TCP sockets (e.g., on disconnect/teardown). */
  fun closeAllConnections() {
    val toClose = mutableListOf<PooledTcpConnection>()
    if (tcpPoolMutex.tryLock()) {
      try {
        toClose.addAll(tcpPool.values)
        tcpPool.clear()
      } finally {
        tcpPoolMutex.unlock()
      }
    } else {
      toClose.addAll(tcpPool.values.toList())
      tcpPool.clear()
    }
    toClose.forEach { conn ->
      runCatching { conn.socket.close() }
    }
  }

  private suspend fun <T> withTcpSocket(
    host: String,
    port: Int,
    persistent: Boolean,
    timeoutMs: Int,
    block: suspend (Socket) -> T,
  ): T {
    if (!persistent) {
      Socket().use { socket ->
        socket.tcpNoDelay = true
        socket.connect(InetSocketAddress(host, port), timeoutMs)
        return block(socket)
      }
    }

    val key = "$host:$port"
    var attempt = 0
    while (true) {
      val conn = getOrCreateTcpConnection(key, host, port, timeoutMs)
      try {
        return conn.mutex.withLock {
          drainInputBuffer(conn.socket.getInputStream())
          block(conn.socket)
        }
      } catch (e: Exception) {
        removeTcpConnection(key, conn)
        if (attempt >= 1) throw e
        attempt++
      }
    }
  }

  private fun drainInputBuffer(input: InputStream) {
    val scratch = ByteArray(1024)
    while (input.available() > 0) {
      val read = input.read(scratch, 0, minOf(scratch.size, input.available()))
      if (read <= 0) break
    }
  }

  private suspend fun sendTcpOsc(
    host: String,
    port: Int,
    rawPacket: ByteArray,
    framing: String,
    persistent: Boolean,
    timeoutMs: Int,
    expectReply: Boolean,
    replyTimeoutMs: Int,
    maxReplies: Int,
    replyIdleMs: Int,
  ): List<DecodedOscMessage> {
    val framedBytes = frameTcpPacket(rawPacket, framing)
    return withTcpSocket(host = host, port = port, persistent = persistent, timeoutMs = timeoutMs) { socket ->
      socket.getOutputStream().apply {
        write(framedBytes)
        flush()
      }
      if (expectReply) {
        readTcpReplies(socket, framing, replyTimeoutMs, maxReplies, replyIdleMs)
      } else {
        emptyList()
      }
    }
  }

  private suspend fun getOrCreateTcpConnection(
    key: String,
    host: String,
    port: Int,
    timeoutMs: Int,
  ): PooledTcpConnection {
    tcpPoolMutex.withLock {
      val existing = tcpPool[key]
      if (existing != null && existing.socket.isConnected && !existing.socket.isClosed) {
        return existing
      }
      existing?.let { runCatching { it.socket.close() } }
      tcpPool.remove(key)
    }

    val socket = Socket().apply {
      tcpNoDelay = true
      keepAlive = true
      connect(InetSocketAddress(host, port), timeoutMs)
    }
    val created = PooledTcpConnection(socket)

    tcpPoolMutex.withLock {
      val race = tcpPool[key]
      if (race != null && race.socket.isConnected && !race.socket.isClosed) {
        runCatching { socket.close() }
        return race
      }
      tcpPool[key] = created
      return created
    }
  }

  private suspend fun removeTcpConnection(key: String, conn: PooledTcpConnection) {
    tcpPoolMutex.withLock {
      if (tcpPool[key] === conn) {
        tcpPool.remove(key)
      }
    }
    runCatching { conn.socket.close() }
  }

  private fun readTcpReplies(
    socket: Socket,
    framing: String,
    replyTimeoutMs: Int,
    maxReplies: Int,
    replyIdleMs: Int,
  ): List<DecodedOscMessage> {
    val results = mutableListOf<DecodedOscMessage>()
    val input = socket.getInputStream()

    while (results.size < maxReplies) {
      socket.soTimeout = if (results.isEmpty()) replyTimeoutMs else replyIdleMs
      val frameBytes = try {
        when (framing) {
          "slip" -> readSlipFrame(input)
          "length" -> readLengthPrefixedFrame(input)
          else -> readRawChunk(input)
        }
      } catch (_: SocketTimeoutException) {
        break
      }

      if (frameBytes == null || frameBytes.isEmpty()) break
      for (msg in decodeOscMessages(frameBytes)) {
        results.add(msg)
        if (results.size >= maxReplies) break
      }
    }

    return results
  }

  internal fun readSlipFrame(input: InputStream): ByteArray? {
    val buffer = ByteArrayOutputStream()
    var started = false

    while (true) {
      val b = input.read()
      if (b == -1) {
        return if (buffer.size() > 0) buffer.toByteArray() else null
      }
      when (b) {
        SLIP_END -> {
          if (started && buffer.size() > 0) {
            return buffer.toByteArray()
          }
          started = true
        }
        SLIP_ESC -> {
          started = true
          when (val next = input.read()) {
            -1 -> return if (buffer.size() > 0) buffer.toByteArray() else null
            SLIP_ESC_END -> buffer.write(SLIP_END)
            SLIP_ESC_ESC -> buffer.write(SLIP_ESC)
            else -> buffer.write(next)
          }
        }
        else -> {
          started = true
          buffer.write(b)
        }
      }
    }
  }

  private fun readLengthPrefixedFrame(input: InputStream): ByteArray? {
    val header = ByteArray(4)
    if (!readExact(input, header, 0, 4)) return null
    val len = ByteBuffer.wrap(header).int
    if (len <= 0 || len > 1_048_576) return null
    val body = ByteArray(len)
    if (!readExact(input, body, 0, len)) return null
    return body
  }

  private fun readRawChunk(input: InputStream): ByteArray? {
    val buf = ByteArray(4096)
    val n = input.read(buf)
    return if (n > 0) buf.copyOf(n) else null
  }

  private fun readExact(input: InputStream, dst: ByteArray, offset: Int, length: Int): Boolean {
    var readTotal = 0
    while (readTotal < length) {
      val n = input.read(dst, offset + readTotal, length - readTotal)
      if (n <= 0) return false
      readTotal += n
    }
    return true
  }

  private fun sendUdpOsc(
    host: String,
    port: Int,
    rawPacket: ByteArray,
    expectReply: Boolean,
    replyTimeoutMs: Int,
    maxReplies: Int,
    replyIdleMs: Int,
  ): List<DecodedOscMessage> {
    DatagramSocket().use { socket ->
      socket.broadcast = true
      val target = InetAddress.getByName(host)
      val packet = DatagramPacket(rawPacket, rawPacket.size, target, port)
      socket.send(packet)

      if (!expectReply) return emptyList()

      val replies = mutableListOf<DecodedOscMessage>()
      val recvBuf = ByteArray(8192)
      while (replies.size < maxReplies) {
        socket.soTimeout = if (replies.isEmpty()) replyTimeoutMs else replyIdleMs
        val recvPacket = DatagramPacket(recvBuf, recvBuf.size)
        try {
          socket.receive(recvPacket)
          val bytes = recvPacket.data.copyOfRange(recvPacket.offset, recvPacket.offset + recvPacket.length)
          for (msg in decodeOscMessages(bytes)) {
            replies.add(msg)
            if (replies.size >= maxReplies) break
          }
        } catch (_: SocketTimeoutException) {
          break
        }
      }
      return replies
    }
  }

  private suspend fun scanSubnets(
    prefixes: List<String>,
    port: Int,
    timeoutMs: Int,
    probePing: Boolean,
  ): List<JsonObject> = coroutineScope {
    val semaphore = Semaphore(48)
    val pingFrame = if (probePing) {
      frameTcpPacket(buildOscPacket("/eos/ping", listOf("openclaw")), "slip")
    } else {
      null
    }

    val targets = prefixes.flatMap { prefix ->
      (1..254).map { hostOctet -> "$prefix.$hostOctet" }
    }

    targets.map { ip ->
      async {
        semaphore.withPermit {
          probeHost(ip, port, timeoutMs, pingFrame)
        }
      }
    }.awaitAll().filterNotNull()
  }

  private fun probeHost(
    ip: String,
    port: Int,
    timeoutMs: Int,
    pingFrame: ByteArray?,
  ): JsonObject? {
    val startNs = System.nanoTime()
    return try {
      Socket().use { socket ->
        socket.tcpNoDelay = true
        socket.connect(InetSocketAddress(ip, port), timeoutMs)
        val latencyMs = ((System.nanoTime() - startNs) / 1_000_000L).coerceAtLeast(1L)

        var replyMsg: DecodedOscMessage? = null
        if (pingFrame != null) {
          socket.getOutputStream().apply {
            write(pingFrame)
            flush()
          }
          socket.soTimeout = timeoutMs
          val frame = runCatching { readSlipFrame(socket.getInputStream()) }.getOrNull()
          if (frame != null) {
            replyMsg = decodeOscMessages(frame).firstOrNull()
          }
        }

        buildJsonObject {
          put("host", ip)
          put("port", port)
          put("latencyMs", latencyMs)
          put("oscVerified", replyMsg != null)
          if (replyMsg != null) {
            put("reply", replyMsg.toJsonObject())
          }
        }
      }
    } catch (_: Exception) {
      null
    }
  }

  private fun detectLocalSubnets(): List<String> {
    val subnets = LinkedHashSet<String>()
    val interfaces = runCatching { NetworkInterface.getNetworkInterfaces() }.getOrNull() ?: return emptyList()
    while (interfaces.hasMoreElements()) {
      val iface = interfaces.nextElement()
      if (!iface.isUp || iface.isLoopback) continue
      val addrs = iface.inetAddresses
      while (addrs.hasMoreElements()) {
        val addr = addrs.nextElement()
        if (addr is Inet4Address && !addr.isLoopbackAddress && addr.isSiteLocalAddress) {
          val parts = addr.hostAddress?.split('.') ?: continue
          if (parts.size == 4) {
            subnets.add("${parts[0]}.${parts[1]}.${parts[2]}")
          }
        }
      }
    }
    return subnets.toList()
  }

  internal fun frameTcpPacket(rawPacket: ByteArray, framing: String): ByteArray {
    return when (framing) {
      "slip" -> slipEncode(rawPacket)
      "length" -> {
        val buf = ByteBuffer.allocate(4 + rawPacket.size)
        buf.putInt(rawPacket.size)
        buf.put(rawPacket)
        buf.array()
      }
      else -> rawPacket
    }
  }

  internal fun slipEncode(data: ByteArray): ByteArray {
    val out = ByteArrayOutputStream(data.size + 8)
    out.write(SLIP_END)
    for (b in data) {
      when (b.toInt() and 0xFF) {
        SLIP_END -> {
          out.write(SLIP_ESC)
          out.write(SLIP_ESC_END)
        }
        SLIP_ESC -> {
          out.write(SLIP_ESC)
          out.write(SLIP_ESC_ESC)
        }
        else -> out.write(b.toInt())
      }
    }
    out.write(SLIP_END)
    return out.toByteArray()
  }

  /** Minimal OSC 1.0 packet builder (address + type tags + args). */
  internal fun buildOscPacket(address: String, args: List<Any>): ByteArray {
    val addressBytes = oscString(address)
    val typeTag = StringBuilder(",")
    val argBytes = mutableListOf<Byte>()

    for (arg in args) {
      when (arg) {
        is Int -> {
          typeTag.append("i")
          argBytes.addAll(intToBytes(arg).asList())
        }
        is Float -> {
          typeTag.append("f")
          argBytes.addAll(floatToBytes(arg).asList())
        }
        is String -> {
          typeTag.append("s")
          argBytes.addAll(oscString(arg).asList())
        }
        is Boolean -> {
          typeTag.append(if (arg) "T" else "F")
        }
        else -> Unit
      }
    }

    val typeTagBytes = oscString(typeTag.toString())
    return addressBytes + typeTagBytes + argBytes.toByteArray()
  }

  /** Backward-compatible single-message decoder for existing unit tests. */
  internal fun decodeOscPacket(bytes: ByteArray): DecodedOscMessage? =
    decodeOscMessages(bytes).firstOrNull()

  /** Decodes a single OSC 1.0 message or recursively unpacks an OSC #bundle packet. */
  internal fun decodeOscMessages(bytes: ByteArray): List<DecodedOscMessage> {
    val (header, afterHeader) = readOscString(bytes, 0) ?: return emptyList()

    if (header == "#bundle") {
      // Skip 8-byte NTP timetag immediately following "#bundle "
      var cursor = afterHeader + 8
      val messages = mutableListOf<DecodedOscMessage>()
      while (cursor + 4 <= bytes.size) {
        val elemLen = ByteBuffer.wrap(bytes, cursor, 4).int
        cursor += 4
        if (elemLen <= 0 || cursor + elemLen > bytes.size) break
        val slice = bytes.copyOfRange(cursor, cursor + elemLen)
        messages.addAll(decodeOscMessages(slice))
        cursor += elemLen
      }
      return messages
    }

    if (!header.startsWith("/")) return emptyList()
    if (afterHeader >= bytes.size) {
      return listOf(DecodedOscMessage(header, ",", emptyList()))
    }

    val (typeTags, argStart) = readOscString(bytes, afterHeader)
      ?: return listOf(DecodedOscMessage(header, ",", emptyList()))
    if (!typeTags.startsWith(",")) {
      return listOf(DecodedOscMessage(header, ",", emptyList()))
    }

    var cursor = argStart
    val args = mutableListOf<Any?>()
    for (tag in typeTags.drop(1)) {
      when (tag) {
        'i' -> {
          if (cursor + 4 > bytes.size) break
          args.add(ByteBuffer.wrap(bytes, cursor, 4).int)
          cursor += 4
        }
        'f' -> {
          if (cursor + 4 > bytes.size) break
          args.add(ByteBuffer.wrap(bytes, cursor, 4).float)
          cursor += 4
        }
        's' -> {
          val (str, nextCursor) = readOscString(bytes, cursor) ?: break
          args.add(str)
          cursor = nextCursor
        }
        'T' -> args.add(true)
        'F' -> args.add(false)
        'N' -> args.add(null)
        else -> Unit
      }
    }

    return listOf(DecodedOscMessage(header, typeTags, args))
  }

  private fun readOscString(bytes: ByteArray, start: Int): Pair<String, Int>? {
    if (start < 0 || start >= bytes.size) return null
    var zeroIdx = start
    while (zeroIdx < bytes.size && bytes[zeroIdx].toInt() != 0) {
      zeroIdx++
    }
    if (zeroIdx >= bytes.size) return null
    val text = String(bytes, start, zeroIdx - start, Charsets.UTF_8)
    val rawLen = (zeroIdx - start) + 1
    val pad = (4 - (rawLen % 4)) % 4
    return text to (start + rawLen + pad)
  }

  private fun DecodedOscMessage.toJsonObject(): JsonObject = buildJsonObject {
    put("address", address)
    put(
      "args",
      buildJsonArray {
        args.forEach { arg ->
          when (arg) {
            is Int -> add(JsonPrimitive(arg))
            is Float -> add(JsonPrimitive(arg))
            is String -> add(JsonPrimitive(arg))
            is Boolean -> add(JsonPrimitive(arg))
            null -> add(JsonNull)
            else -> add(JsonPrimitive(arg.toString()))
          }
        }
      },
    )
  }

  private fun oscString(s: String): ByteArray {
    val bytes = s.toByteArray(Charsets.UTF_8) + 0
    val pad = (4 - (bytes.size % 4)) % 4
    return bytes + ByteArray(pad)
  }

  private fun intToBytes(v: Int): ByteArray =
    byteArrayOf(
      (v ushr 24).toByte(),
      (v ushr 16).toByte(),
      (v ushr 8).toByte(),
      v.toByte(),
    )

  private fun floatToBytes(v: Float): ByteArray =
    intToBytes(java.lang.Float.floatToIntBits(v))

  private fun JsonObject.stringParam(key: String): String? =
    (this[key] as? JsonPrimitive)?.content?.trim()?.takeIf { it.isNotEmpty() }

  private fun JsonObject.intParam(key: String): Int? =
    (this[key] as? JsonPrimitive)?.content?.trim()?.toIntOrNull()

  private fun JsonObject.boolParam(key: String): Boolean? {
    val raw = (this[key] as? JsonPrimitive)?.content?.trim()?.lowercase() ?: return null
    return when (raw) {
      "true", "1" -> true
      "false", "0" -> false
      else -> null
    }
  }

  private fun JsonElement.toOscArg(): Any? {
    val prim = this as? JsonPrimitive ?: return null
    return when {
      prim.isString -> prim.content
      prim.content == "true" -> true
      prim.content == "false" -> false
      prim.content.contains('.') || prim.content.contains('e', ignoreCase = true) -> prim.content.toFloatOrNull()
      else -> prim.content.toIntOrNull()
    }
  }

  companion object {
    private const val TAG = "OscSendHandler"
    private const val SLIP_END = 0xC0
    private const val SLIP_ESC = 0xDB
    private const val SLIP_ESC_END = 0xDC
    private const val SLIP_ESC_ESC = 0xDD
  }
}
