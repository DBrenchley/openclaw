import Foundation
import Network
import Darwin

/// Handles "osc.send", "osc.sendBatch", and "osc.discover" node commands on iOS.
/// Defaults to TCP with OSC 1.1 SLIP framing (port 3032) for ETC Ion / Eos consoles,
/// supporting persistent socket reuse, adaptive batch pacing, multi-packet reply streaming, and UDP.
public actor OscSendHandler {

    // MARK: - SLIP & OSC Constants
    private static let slipEnd: UInt8 = 0xC0
    private static let slipEsc: UInt8 = 0xDB
    private static let slipEscEnd: UInt8 = 0xDC
    private static let slipEscEsc: UInt8 = 0xDD

    // MARK: - Internal Models
    public struct DecodedOscMessage: Sendable {
        public let address: String
        public let typeTags: String
        public let args: [OscArgValue]

        func toDictionary() -> [String: Any] {
            var jsonArgs: [Any] = []
            for arg in args {
                switch arg {
                case .int(let v): jsonArgs.append(v)
                case .float(let v): jsonArgs.append(v)
                case .string(let v): jsonArgs.append(v)
                case .bool(let v): jsonArgs.append(v)
                case .null: jsonArgs.append(NSNull())
                }
            }
            return [
                "address": address,
                "args": jsonArgs
            ]
        }
    }

    public enum OscArgValue: Sendable {
        case int(Int32)
        case float(Float)
        case string(String)
        case bool(Bool)
        case null
    }

    public enum OscHandlerError: LocalizedError {
        case invalidRequest(String)
        case sendFailed(String)
        case batchFailed(String)
        case discoveryFailed(String)
        case timeout

        public var errorDescription: String? {
            switch self {
            case .invalidRequest(let msg): return msg
            case .sendFailed(let msg): return msg
            case .batchFailed(let msg): return msg
            case .discoveryFailed(let msg): return msg
            case .timeout: return "Socket operation timed out"
            }
        }
    }

    private final class PooledTcpConnection {
        let connection: NWConnection
        var isClosed = false
        var readBuffer = Data()

        init(connection: NWConnection) {
            self.connection = connection
        }

        func close() {
            guard !isClosed else { return }
            isClosed = true
            connection.cancel()
        }
    }

    private var tcpPool: [String: PooledTcpConnection] = [:]
    private let networkQueue = DispatchQueue(label: "ai.openclaw.osc.network", qos: .userInitiated)

    public init() {}

    // MARK: - Public Command Entry Points

    /// Handles "osc.send" command with JSON parameters string and returns JSON response string.
    public func handleOscSend(paramsJson: String?) async throws -> String {
        guard let params = parseJsonObject(paramsJson) else {
            throw OscHandlerError.invalidRequest("osc.send requires a JSON object")
        }

        let protocolName = (stringParam(params, "protocol") ?? "tcp").lowercased()
        guard protocolName == "tcp" || protocolName == "udp" else {
            throw OscHandlerError.invalidRequest("protocol must be \"tcp\" or \"udp\"")
        }

        let defaultPort = protocolName == "tcp" ? 3032 : 9000
        let host = stringParam(params, "host") ?? "127.0.0.1"
        let port = min(max(intParam(params, "port") ?? defaultPort, 1), 65535)

        guard let address = stringParam(params, "address") else {
            throw OscHandlerError.invalidRequest("osc.send requires \"address\"")
        }

        let defaultFraming = protocolName == "tcp" ? "slip" : "raw"
        let framing = (stringParam(params, "framing") ?? defaultFraming).lowercased()
        guard framing == "slip" || framing == "length" || framing == "raw" else {
            throw OscHandlerError.invalidRequest("framing must be \"slip\", \"length\", or \"raw\"")
        }

        let persistent = boolParam(params, "persistent") ?? (protocolName == "tcp")
        let timeoutMs = min(max(intParam(params, "timeoutMs") ?? 3000, 100), 30_000)
        let expectReply = boolParam(params, "expectReply") ?? false
        let replyTimeoutMs = min(max(intParam(params, "replyTimeoutMs") ?? 1000, 50), 30_000)
        let maxReplies = min(max(intParam(params, "maxReplies") ?? 1, 1), 256)
        let replyIdleMs = min(max(intParam(params, "replyIdleMs") ?? 150, 10), 5_000)

        let rawArgs = (params["args"] as? [Any]) ?? []
        let oscArgs = rawArgs.compactMap { toOscArg($0) }
        let rawPacket = buildOscPacket(address: address, args: oscArgs)

        let replies: [DecodedOscMessage]
        if protocolName == "tcp" {
            replies = try await sendTcpOsc(
                host: host,
                port: port,
                rawPacket: rawPacket,
                framing: framing,
                persistent: persistent,
                timeoutMs: timeoutMs,
                expectReply: expectReply,
                replyTimeoutMs: replyTimeoutMs,
                maxReplies: maxReplies,
                replyIdleMs: replyIdleMs
            )
        } else {
            replies = try await sendUdpOsc(
                host: host,
                port: port,
                rawPacket: rawPacket,
                expectReply: expectReply,
                replyTimeoutMs: replyTimeoutMs,
                maxReplies: maxReplies,
                replyIdleMs: replyIdleMs
            )
        }

        var response: [String: Any] = [
            "ok": true,
            "protocol": protocolName,
            "framing": framing,
            "host": host,
            "port": port,
            "address": address
        ]

        if expectReply {
            if let first = replies.first {
                response["reply"] = first.toDictionary()
            }
            response["replies"] = replies.map { $0.toDictionary() }
        }

        return try serializeJsonObject(response)
    }

    /// Handles "osc.sendBatch" with adaptive backpressure pacing and periodic /eos/ping probes.
    public func handleOscSendBatch(paramsJson: String?) async throws -> String {
        guard let params = parseJsonObject(paramsJson) else {
            throw OscHandlerError.invalidRequest("osc.sendBatch requires a JSON object")
        }

        let protocolName = (stringParam(params, "protocol") ?? "tcp").lowercased()
        guard protocolName == "tcp" || protocolName == "udp" else {
            throw OscHandlerError.invalidRequest("protocol must be \"tcp\" or \"udp\"")
        }

        let defaultPort = protocolName == "tcp" ? 3032 : 9000
        let host = stringParam(params, "host") ?? "127.0.0.1"
        let port = min(max(intParam(params, "port") ?? defaultPort, 1), 65535)
        let defaultFraming = protocolName == "tcp" ? "slip" : "raw"
        let framing = (stringParam(params, "framing") ?? defaultFraming).lowercased()
        guard framing == "slip" || framing == "length" || framing == "raw" else {
            throw OscHandlerError.invalidRequest("framing must be \"slip\", \"length\", or \"raw\"")
        }

        let persistent = boolParam(params, "persistent") ?? (protocolName == "tcp")
        let timeoutMs = min(max(intParam(params, "timeoutMs") ?? 3000, 100), 30_000)
        let adaptive = boolParam(params, "adaptive") ?? true
        let initialDelayMs = Int64(min(max(intParam(params, "delayMs") ?? 15, 0), 5_000))
        let minDelayMs = Int64(min(max(intParam(params, "minDelayMs") ?? 3, 0), 5_000))
        let maxDelayMs = Int64(min(max(intParam(params, "maxDelayMs") ?? 150, Int(minDelayMs)), 10_000))
        let pingEvery = min(max(intParam(params, "pingEvery") ?? 25, 0), 1_000)
        let pingWarnMs = Int64(min(max(intParam(params, "pingWarnMs") ?? 50, 5), 10_000))

        guard let commands = params["commands"] as? [Any] else {
            throw OscHandlerError.invalidRequest("osc.sendBatch requires a \"commands\" array")
        }

        struct BatchItem {
            let address: String
            let rawPacket: Data
            let explicitDelayMs: Int64?
        }

        var items: [BatchItem] = []
        items.reserveCapacity(commands.count)

        for (idx, el) in commands.enumerated() {
            guard let obj = el as? [String: Any] else {
                throw OscHandlerError.invalidRequest("commands[\(idx)] must be a JSON object")
            }
            guard let addr = stringParam(obj, "address") else {
                throw OscHandlerError.invalidRequest("commands[\(idx)] missing \"address\"")
            }
            let args = ((obj["args"] as? [Any]) ?? []).compactMap { toOscArg($0) }
            let overrideDelay: Int64? = intParam(obj, "delayMs").map { Int64(min(max($0, 0), 10_000)) }
            items.append(BatchItem(
                address: addr,
                rawPacket: buildOscPacket(address: addr, args: args),
                explicitDelayMs: overrideDelay
            ))
        }

        var currentDelay = initialDelayMs
        var minSeen = initialDelayMs
        var peakSeen = initialDelayMs
        var writeEmaNs: Double = 0.0
        var cleanStreak = 0
        var pingCount = 0
        var totalPingMs: Int64 = 0

        if protocolName == "tcp" {
            let key = "\(host):\(port)"
            let pooledConn: PooledTcpConnection
            if persistent {
                pooledConn = try await getOrCreateTcpConnection(key: key, host: host, port: port, timeoutMs: timeoutMs)
            } else {
                let rawConn = try await openTcpConnection(host: host, port: port, timeoutMs: timeoutMs)
                pooledConn = PooledTcpConnection(connection: rawConn)
            }

            defer {
                if !persistent {
                    pooledConn.close()
                }
            }

            let pingBytes: Data? = (pingEvery > 0)
                ? frameTcpPacket(rawPacket: buildOscPacket(address: "/eos/ping", args: [.string("batch_probe")]), framing: framing)
                : nil

            do {
                for (index, item) in items.enumerated() {
                    let framed = frameTcpPacket(rawPacket: item.rawPacket, framing: framing)
                    let tWrite0 = DispatchTime.now().uptimeNanoseconds
                    try await sendData(framed, on: pooledConn.connection, timeoutMs: timeoutMs)
                    let writeNs = max(Int64(DispatchTime.now().uptimeNanoseconds - tWrite0), 1)

                    if adaptive && item.explicitDelayMs == nil {
                        if writeEmaNs == 0.0 {
                            writeEmaNs = Double(writeNs)
                        } else {
                            if Double(writeNs) > writeEmaNs * 2.2 && writeNs > 1_500_000 {
                                let bumped = Int64(Double(currentDelay) * 1.5) + 2
                                currentDelay = min(max(bumped, minDelayMs), maxDelayMs)
                                cleanStreak = 0
                            } else {
                                cleanStreak += 1
                                if cleanStreak >= 5 && currentDelay > minDelayMs {
                                    currentDelay = max(currentDelay - 1, minDelayMs)
                                    cleanStreak = 0
                                }
                            }
                            writeEmaNs = (0.2 * Double(writeNs)) + (0.8 * writeEmaNs)
                        }
                    }

                    if let pingBytes = pingBytes, pingEvery > 0, (index + 1) % pingEvery == 0, index < items.count - 1 {
                        let tPing0 = DispatchTime.now().uptimeNanoseconds
                        try await sendData(pingBytes, on: pooledConn.connection, timeoutMs: timeoutMs)
                        _ = try? await readTcpReplies(
                            pooled: pooledConn,
                            framing: framing,
                            replyTimeoutMs: 400,
                            maxReplies: 1,
                            replyIdleMs: 25
                        )
                        let pingMs = Int64((DispatchTime.now().uptimeNanoseconds - tPing0) / 1_000_000)
                        pingCount += 1
                        totalPingMs += pingMs

                        if adaptive {
                            if pingMs > pingWarnMs {
                                let bumped = Int64(Double(currentDelay) * 1.75) + 4
                                currentDelay = min(max(bumped, minDelayMs), maxDelayMs)
                                cleanStreak = 0
                            } else if pingMs < (pingWarnMs / 2) && currentDelay > minDelayMs {
                                currentDelay = max(currentDelay - 1, minDelayMs)
                            }
                        }
                    }

                    if currentDelay < minSeen { minSeen = currentDelay }
                    if currentDelay > peakSeen { peakSeen = currentDelay }

                    let sleepMs = item.explicitDelayMs ?? currentDelay
                    if sleepMs > 0 && index < items.count - 1 {
                        try await Task.sleep(nanoseconds: UInt64(sleepMs) * 1_000_000)
                    }
                }
            } catch {
                if persistent {
                    removeTcpConnection(key: key, conn: pooledConn)
                }
                throw error
            }
        } else {
            let udpConn = try await openUdpConnection(host: host, port: port, timeoutMs: timeoutMs)
            defer { udpConn.cancel() }

            for (index, item) in items.enumerated() {
                try await sendData(item.rawPacket, on: udpConn, timeoutMs: timeoutMs)
                let sleepMs = item.explicitDelayMs ?? currentDelay
                if sleepMs > 0 && index < items.count - 1 {
                    try await Task.sleep(nanoseconds: UInt64(sleepMs) * 1_000_000)
                }
            }
        }

        let avgPingMs: Int64 = pingCount > 0 ? (totalPingMs / Int64(pingCount)) : -1
        let response: [String: Any] = [
            "ok": true,
            "protocol": protocolName,
            "framing": framing,
            "host": host,
            "port": port,
            "sent": items.count,
            "finalDelayMs": currentDelay,
            "minDelayMs": minSeen,
            "peakDelayMs": peakSeen,
            "pingCount": pingCount,
            "avgPingMs": avgPingMs
        ]
        return try serializeJsonObject(response)
    }

    /// Scans active IPv4 /24 subnets (or an explicit subnet) for ETC Eos/Ion consoles on TCP port 3032.
    public func handleOscDiscover(paramsJson: String?) async throws -> String {
        let params: [String: Any]
        if let raw = paramsJson, !raw.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            guard let parsed = parseJsonObject(raw) else {
                throw OscHandlerError.invalidRequest("osc.discover requires a JSON object")
            }
            params = parsed
        } else {
            params = [:]
        }

        let port = min(max(intParam(params, "port") ?? 3032, 1), 65535)
        let timeoutMs = min(max(intParam(params, "timeoutMs") ?? 350, 50), 5_000)
        let probePing = boolParam(params, "probePing") ?? true
        let explicitSubnet = stringParam(params, "subnet")

        let prefixes: [String]
        if let sub = explicitSubnet {
            let trimmed = sub.trimmingCharacters(in: .whitespacesAndNewlines).trimmingCharacters(in: CharacterSet(charactersIn: "."))
            let parts = trimmed.split(separator: ".")
            guard parts.count >= 3 else {
                throw OscHandlerError.invalidRequest("subnet must look like \"10.101.90\"")
            }
            prefixes = ["\(parts[0]).\(parts[1]).\(parts[2])"]
        } else {
            prefixes = detectLocalSubnets()
        }

        guard !prefixes.isEmpty else {
            throw OscHandlerError.discoveryFailed("no active IPv4 subnets found on device")
        }

        let discovered = await scanSubnets(prefixes: prefixes, port: port, timeoutMs: timeoutMs, probePing: probePing)

        let result: [String: Any] = [
            "ok": true,
            "port": port,
            "subnetsScanned": prefixes.map { "\($0).0/24" },
            "count": discovered.count,
            "consoles": discovered
        ]
        return try serializeJsonObject(result)
    }

    /// Closes and clears all cached persistent TCP connections (call on gateway disconnect/teardown).
    public func closeAllConnections() {
        for (_, conn) in tcpPool {
            conn.close()
        }
        tcpPool.removeAll()
    }

    // MARK: - TCP & UDP Transport Helpers

    private func sendTcpOsc(
        host: String,
        port: Int,
        rawPacket: Data,
        framing: String,
        persistent: Bool,
        timeoutMs: Int,
        expectReply: Bool,
        replyTimeoutMs: Int,
        maxReplies: Int,
        replyIdleMs: Int
    ) async throws -> [DecodedOscMessage] {
        let framedBytes = frameTcpPacket(rawPacket: rawPacket, framing: framing)

        if !persistent {
            let conn = try await openTcpConnection(host: host, port: port, timeoutMs: timeoutMs)
            let pooled = PooledTcpConnection(connection: conn)
            defer { pooled.close() }

            try await sendData(framedBytes, on: conn, timeoutMs: timeoutMs)
            if expectReply {
                return try await readTcpReplies(
                    pooled: pooled,
                    framing: framing,
                    replyTimeoutMs: replyTimeoutMs,
                    maxReplies: maxReplies,
                    replyIdleMs: replyIdleMs
                )
            }
            return []
        }

        let key = "\(host):\(port)"
        var attempt = 0
        while true {
            let pooled = try await getOrCreateTcpConnection(key: key, host: host, port: port, timeoutMs: timeoutMs)
            do {
                // Drain stale unsolicited bytes buffered prior to this request
                pooled.readBuffer.removeAll(keepingCapacity: true)
                try await sendData(framedBytes, on: pooled.connection, timeoutMs: timeoutMs)
                if expectReply {
                    return try await readTcpReplies(
                        pooled: pooled,
                        framing: framing,
                        replyTimeoutMs: replyTimeoutMs,
                        maxReplies: maxReplies,
                        replyIdleMs: replyIdleMs
                    )
                }
                return []
            } catch {
                removeTcpConnection(key: key, conn: pooled)
                if attempt >= 1 {
                    throw error
                }
                attempt += 1
            }
        }
    }

    private func getOrCreateTcpConnection(
        key: String,
        host: String,
        port: Int,
        timeoutMs: Int
    ) async throws -> PooledTcpConnection {
        if let existing = tcpPool[key], !existing.isClosed, existing.connection.state == .ready {
            return existing
        }
        if let stale = tcpPool.removeValue(forKey: key) {
            stale.close()
        }

        let nwConn = try await openTcpConnection(host: host, port: port, timeoutMs: timeoutMs)
        let created = PooledTcpConnection(connection: nwConn)
        tcpPool[key] = created
        return created
    }

    private func removeTcpConnection(key: String, conn: PooledTcpConnection) {
        if tcpPool[key] === conn {
            tcpPool.removeValue(forKey: key)
        }
        conn.close()
    }

    private func openTcpConnection(host: String, port: Int, timeoutMs: Int) async throws -> NWConnection {
        let tcpOptions = NWProtocolTCP.Options()
        tcpOptions.noDelay = true
        tcpOptions.enableKeepalive = true
        tcpOptions.connectionTimeout = max(1, (timeoutMs + 999) / 1000)

        let params = NWParameters(tls: nil, tcp: tcpOptions)
        guard let nwPort = NWEndpoint.Port(rawValue: UInt16(port)) else {
            throw OscHandlerError.invalidRequest("Invalid port \(port)")
        }

        let connection = NWConnection(host: NWEndpoint.Host(host), port: nwPort, using: params)
        try await waitUntilReady(connection: connection, timeoutMs: timeoutMs)
        return connection
    }

    private func openUdpConnection(host: String, port: Int, timeoutMs: Int) async throws -> NWConnection {
        let udpOptions = NWProtocolUDP.Options()
        let params = NWParameters(dtls: nil, udp: udpOptions)
        guard let nwPort = NWEndpoint.Port(rawValue: UInt16(port)) else {
            throw OscHandlerError.invalidRequest("Invalid port \(port)")
        }

        let connection = NWConnection(host: NWEndpoint.Host(host), port: nwPort, using: params)
        try await waitUntilReady(connection: connection, timeoutMs: timeoutMs)
        return connection
    }

    private func waitUntilReady(connection: NWConnection, timeoutMs: Int) async throws {
        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                    var resumed = false
                    connection.stateUpdateHandler = { state in
                        guard !resumed else { return }
                        switch state {
                        case .ready:
                            resumed = true
                            continuation.resume()
                        case .failed(let err):
                            resumed = true
                            continuation.resume(throwing: err)
                        case .cancelled:
                            resumed = true
                            continuation.resume(throwing: OscHandlerError.sendFailed("Connection cancelled"))
                        default:
                            break
                        }
                    }
                    connection.start(queue: self.networkQueue)
                }
            }

            group.addTask {
                try await Task.sleep(nanoseconds: UInt64(timeoutMs) * 1_000_000)
                connection.cancel()
                throw OscHandlerError.timeout
            }

            _ = try await group.next()
            group.cancelAll()
        }
    }

    private func sendData(_ data: Data, on connection: NWConnection, timeoutMs: Int) async throws {
        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                    connection.send(content: data, completion: .contentProcessed { error in
                        if let error = error {
                            continuation.resume(throwing: error)
                        } else {
                            continuation.resume()
                        }
                    })
                }
            }

            group.addTask {
                try await Task.sleep(nanoseconds: UInt64(timeoutMs) * 1_000_000)
                throw OscHandlerError.timeout
            }

            _ = try await group.next()
            group.cancelAll()
        }
    }

    private func receiveChunk(on connection: NWConnection, maxBytes: Int = 8192, timeoutMs: Int) async throws -> Data {
        try await withThrowingTaskGroup(of: Data.self) { group in
            group.addTask {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Data, Error>) in
                    connection.receive(minimumIncompleteLength: 1, maximumLength: maxBytes) { content, _, isComplete, error in
                        if let error = error {
                            continuation.resume(throwing: error)
                        } else if let content = content, !content.isEmpty {
                            continuation.resume(returning: content)
                        } else if isComplete {
                            continuation.resume(returning: Data())
                        } else {
                            continuation.resume(returning: Data())
                        }
                    }
                }
            }

            group.addTask {
                try await Task.sleep(nanoseconds: UInt64(timeoutMs) * 1_000_000)
                throw OscHandlerError.timeout
            }

            let result = try await group.next()!
            group.cancelAll()
            return result
        }
    }

    private func readTcpReplies(
        pooled: PooledTcpConnection,
        framing: String,
        replyTimeoutMs: Int,
        maxReplies: Int,
        replyIdleMs: Int
    ) async throws -> [DecodedOscMessage] {
        var results: [DecodedOscMessage] = []

        while results.count < maxReplies {
            let currentTimeout = results.isEmpty ? replyTimeoutMs : replyIdleMs
            let frameBytes: Data?
            do {
                switch framing {
                case "slip":
                    frameBytes = try await readSlipFrame(pooled: pooled, timeoutMs: currentTimeout)
                case "length":
                    frameBytes = try await readLengthPrefixedFrame(pooled: pooled, timeoutMs: currentTimeout)
                default:
                    let chunk = try await receiveChunk(on: pooled.connection, maxBytes: 4096, timeoutMs: currentTimeout)
                    frameBytes = chunk.isEmpty ? nil : chunk
                }
            } catch OscHandlerError.timeout {
                break
            }

            guard let bytes = frameBytes, !bytes.isEmpty else { break }
            if let decoded = decodeOscPacket(bytes) {
                results.append(decoded)
            }
        }

        return results
    }

    private func readSlipFrame(pooled: PooledTcpConnection, timeoutMs: Int) async throws -> Data? {
        var output = Data()
        var started = false
        var escapeNext = false

        while true {
            if pooled.readBuffer.isEmpty {
                let chunk = try await receiveChunk(on: pooled.connection, maxBytes: 4096, timeoutMs: timeoutMs)
                if chunk.isEmpty {
                    return output.isEmpty ? nil : output
                }
                pooled.readBuffer.append(chunk)
            }

            while !pooled.readBuffer.isEmpty {
                let b = pooled.readBuffer.removeFirst()
                if escapeNext {
                    escapeNext = false
                    switch b {
                    case Self.slipEscEnd: output.append(Self.slipEnd)
                    case Self.slipEscEsc: output.append(Self.slipEsc)
                    default: output.append(b)
                    }
                    continue
                }

                switch b {
                case Self.slipEnd:
                    if started && !output.isEmpty {
                        return output
                    }
                    started = true
                case Self.slipEsc:
                    started = true
                    escapeNext = true
                default:
                    started = true
                    output.append(b)
                }
            }
        }
    }

    private func readLengthPrefixedFrame(pooled: PooledTcpConnection, timeoutMs: Int) async throws -> Data? {
        while pooled.readBuffer.count < 4 {
            let chunk = try await receiveChunk(on: pooled.connection, maxBytes: 4096, timeoutMs: timeoutMs)
            if chunk.isEmpty { return nil }
            pooled.readBuffer.append(chunk)
        }

        let header = pooled.readBuffer.prefix(4)
        let len = header.withUnsafeBytes { ptr -> Int32 in
            Int32(bigEndian: ptr.load(as: Int32.self))
        }
        guard len > 0 && len <= 1_048_576 else { return nil }
        let totalNeeded = 4 + Int(len)

        while pooled.readBuffer.count < totalNeeded {
            let chunk = try await receiveChunk(on: pooled.connection, maxBytes: 4096, timeoutMs: timeoutMs)
            if chunk.isEmpty { return nil }
            pooled.readBuffer.append(chunk)
        }

        pooled.readBuffer.removeFirst(4)
        let body = Data(pooled.readBuffer.prefix(Int(len)))
        pooled.readBuffer.removeFirst(Int(len))
        return body
    }

    private func sendUdpOsc(
        host: String,
        port: Int,
        rawPacket: Data,
        expectReply: Bool,
        replyTimeoutMs: Int,
        maxReplies: Int,
        replyIdleMs: Int
    ) async throws -> [DecodedOscMessage] {
        let connection = try await openUdpConnection(host: host, port: port, timeoutMs: max(replyTimeoutMs, 1000))
        defer { connection.cancel() }

        try await sendData(rawPacket, on: connection, timeoutMs: max(replyTimeoutMs, 1000))
        if !expectReply { return [] }

        var replies: [DecodedOscMessage] = []
        while replies.count < maxReplies {
            let currentTimeout = replies.isEmpty ? replyTimeoutMs : replyIdleMs
            do {
                let bytes = try await receiveChunk(on: connection, maxBytes: 8192, timeoutMs: currentTimeout)
                if bytes.isEmpty { break }
                if let decoded = decodeOscPacket(bytes) {
                    replies.append(decoded)
                }
            } catch OscHandlerError.timeout {
                break
            }
        }
        return replies
    }

    // MARK: - Subnet Discovery

    private func scanSubnets(
        prefixes: [String],
        port: Int,
        timeoutMs: Int,
        probePing: Bool
    ) async -> [[String: Any]] {
        let pingFrame: Data? = probePing
            ? frameTcpPacket(rawPacket: buildOscPacket(address: "/eos/ping", args: [.string("openclaw")]), framing: "slip")
            : nil

        let targets = prefixes.flatMap { prefix in
            (1...254).map { "\(prefix).\($0)" }
        }

        let maxConcurrent = 48
        var found: [[String: Any]] = []

        await withTaskGroup(of: [String: Any]?.self) { group in
            var index = 0
            for _ in 0..<min(maxConcurrent, targets.count) {
                let ip = targets[index]
                index += 1
                group.addTask {
                    await self.probeHost(ip: ip, port: port, timeoutMs: timeoutMs, pingFrame: pingFrame)
                }
            }

            while let result = await group.next() {
                if let consoleInfo = result {
                    found.append(consoleInfo)
                }
                if index < targets.count {
                    let ip = targets[index]
                    index += 1
                    group.addTask {
                        await self.probeHost(ip: ip, port: port, timeoutMs: timeoutMs, pingFrame: pingFrame)
                    }
                }
            }
        }

        return found
    }

    private func probeHost(
        ip: String,
        port: Int,
        timeoutMs: Int,
        pingFrame: Data?
    ) async -> [String: Any]? {
        let startNs = DispatchTime.now().uptimeNanoseconds
        do {
            let conn = try await openTcpConnection(host: ip, port: port, timeoutMs: timeoutMs)
            let pooled = PooledTcpConnection(connection: conn)
            defer { pooled.close() }

            let latencyMs = max(Int64((DispatchTime.now().uptimeNanoseconds - startNs) / 1_000_000), 1)
            var replyMsg: DecodedOscMessage? = nil

            if let ping = pingFrame {
                try await sendData(ping, on: conn, timeoutMs: timeoutMs)
                if let frame = try? await readSlipFrame(pooled: pooled, timeoutMs: timeoutMs) {
                    replyMsg = decodeOscPacket(frame)
                }
            }

            var entry: [String: Any] = [
                "host": ip,
                "port": port,
                "latencyMs": latencyMs,
                "oscVerified": replyMsg != nil
            ]
            if let reply = replyMsg {
                entry["reply"] = reply.toDictionary()
            }
            return entry
        } catch {
            return nil
        }
    }

    private func detectLocalSubnets() -> [String] {
        var subnets: [String] = []
        var seen = Set<String>()
        var ifaddr: UnsafeMutablePointer<ifaddrs>?

        guard getifaddrs(&ifaddr) == 0, let firstAddr = ifaddr else {
            return []
        }
        defer { freeifaddrs(ifaddr) }

        var ptr: UnsafeMutablePointer<ifaddrs>? = firstAddr
        while let current = ptr {
            let flags = Int32(current.pointee.ifa_flags)
            let isUp = (flags & IFF_UP) != 0
            let isLoopback = (flags & IFF_LOOPBACK) != 0

            if isUp && !isLoopback, let addr = current.pointee.ifa_addr, addr.pointee.sa_family == UInt8(AF_INET) {
                var hostname = [CChar](repeating: 0, count: Int(NI_MAXHOST))
                if getnameinfo(addr, socklen_t(addr.pointee.sa_len), &hostname, socklen_t(hostname.count), nil, 0, NI_NUMERICHOST) == 0 {
                    let ipString = String(cString: hostname)
                    let parts = ipString.split(separator: ".")
                    if parts.count == 4 {
                        let prefix = "\(parts[0]).\(parts[1]).\(parts[2])"
                        if !seen.contains(prefix) {
                            seen.insert(prefix)
                            subnets.append(prefix)
                        }
                    }
                }
            }
            ptr = current.pointee.ifa_next
        }
        return subnets
    }

    // MARK: - OSC & SLIP Binary Encoding / Decoding

    public func frameTcpPacket(rawPacket: Data, framing: String) -> Data {
        switch framing {
        case "slip":
            return slipEncode(rawPacket)
        case "length":
            var out = Data(capacity: 4 + rawPacket.count)
            var lenBE = Int32(rawPacket.count).bigEndian
            withUnsafeBytes(of: &lenBE) { out.append(contentsOf: $0) }
            out.append(rawPacket)
            return out
        default:
            return rawPacket
        }
    }

    public func slipEncode(_ data: Data) -> Data {
        var out = Data(capacity: data.count + 8)
        out.append(Self.slipEnd)
        for b in data {
            switch b {
            case Self.slipEnd:
                out.append(Self.slipEsc)
                out.append(Self.slipEscEnd)
            case Self.slipEsc:
                out.append(Self.slipEsc)
                out.append(Self.slipEscEsc)
            default:
                out.append(b)
            }
        }
        out.append(Self.slipEnd)
        return out
    }

    public func buildOscPacket(address: String, args: [OscArgValue]) -> Data {
        let addressBytes = oscString(address)
        var typeTag = ","
        var argBytes = Data()

        for arg in args {
            switch arg {
            case .int(let v):
                typeTag.append("i")
                var be = v.bigEndian
                withUnsafeBytes(of: &be) { argBytes.append(contentsOf: $0) }
            case .float(let v):
                typeTag.append("f")
                var be = v.bitPattern.bigEndian
                withUnsafeBytes(of: &be) { argBytes.append(contentsOf: $0) }
            case .string(let s):
                typeTag.append("s")
                argBytes.append(oscString(s))
            case .bool(let flag):
                typeTag.append(flag ? "T" : "F")
            case .null:
                typeTag.append("N")
            }
        }

        var packet = Data()
        packet.append(addressBytes)
        packet.append(oscString(typeTag))
        packet.append(argBytes)
        return packet
    }

    public func decodeOscPacket(_ bytes: Data) -> DecodedOscMessage? {
        guard let (address, afterAddress) = readOscString(bytes, start: 0), address.hasPrefix("/") else {
            return nil
        }
        if afterAddress >= bytes.count {
            return DecodedOscMessage(address: address, typeTags: ",", args: [])
        }

        guard let (typeTags, argStart) = readOscString(bytes, start: afterAddress), typeTags.hasPrefix(",") else {
            return DecodedOscMessage(address: address, typeTags: ",", args: [])
        }

        var cursor = argStart
        var args: [OscArgValue] = []

        for tag in typeTags.dropFirst() {
            switch tag {
            case "i":
                guard cursor + 4 <= bytes.count else { break }
                let val = bytes[cursor..<(cursor + 4)].withUnsafeBytes {
                    Int32(bigEndian: $0.load(as: Int32.self))
                }
                args.append(.int(val))
                cursor += 4
            case "f":
                guard cursor + 4 <= bytes.count else { break }
                let bits = bytes[cursor..<(cursor + 4)].withUnsafeBytes {
                    UInt32(bigEndian: $0.load(as: UInt32.self))
                }
                args.append(.float(Float(bitPattern: bits)))
                cursor += 4
            case "s":
                guard let (str, nextCursor) = readOscString(bytes, start: cursor) else { break }
                args.append(.string(str))
                cursor = nextCursor
            case "T":
                args.append(.bool(true))
            case "F":
                args.append(.bool(false))
            case "N":
                args.append(.null)
            default:
                break
            }
        }

        return DecodedOscMessage(address: address, typeTags: typeTags, args: args)
    }

    private func readOscString(_ bytes: Data, start: Int) -> (String, Int)? {
        guard start >= 0 && start < bytes.count else { return nil }
        var zeroIdx = start
        while zeroIdx < bytes.count && bytes[zeroIdx] != 0 {
            zeroIdx += 1
        }
        guard zeroIdx < bytes.count else { return nil }
        guard let text = String(data: bytes[start..<zeroIdx], encoding: .utf8) else { return nil }
        let rawLen = (zeroIdx - start) + 1
        let pad = (4 - (rawLen % 4)) % 4
        return (text, start + rawLen + pad)
    }

    private func oscString(_ s: String) -> Data {
        var bytes = Data(s.utf8)
        bytes.append(0)
        let pad = (4 - (bytes.count % 4)) % 4
        if pad > 0 {
            bytes.append(contentsOf: [UInt8](repeating: 0, count: pad))
        }
        return bytes
    }

    // MARK: - JSON Parsing Helpers

    private func parseJsonObject(_ raw: String?) -> [String: Any]? {
        guard let raw = raw?.trimmingCharacters(in: .whitespacesAndNewlines),
              !raw.isEmpty,
              let data = raw.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data, options: []) as? [String: Any] else {
            return nil
        }
        return obj
    }

    private func serializeJsonObject(_ obj: [String: Any]) throws -> String {
        let data = try JSONSerialization.data(withJSONObject: obj, options: [])
        return String(data: data, encoding: .utf8) ?? "{\"ok\":true}"
    }

    private func stringParam(_ dict: [String: Any], _ key: String) -> String? {
        if let str = dict[key] as? String {
            let trimmed = str.trimmingCharacters(in: .whitespacesAndNewlines)
            return trimmed.isEmpty ? nil : trimmed
        }
        return nil
    }

    private func intParam(_ dict: [String: Any], _ key: String) -> Int? {
        if let num = dict[key] as? NSNumber {
            return num.intValue
        }
        if let str = dict[key] as? String {
            return Int(str.trimmingCharacters(in: .whitespacesAndNewlines))
        }
        return nil
    }

    private func boolParam(_ dict: [String: Any], _ key: String) -> Bool? {
        if let flag = dict[key] as? Bool {
            return flag
        }
        if let num = dict[key] as? NSNumber {
            return num.boolValue
        }
        if let str = dict[key] as? String {
            switch str.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() {
            case "true", "1": return true
            case "false", "0": return false
            default: return nil
            }
        }
        return nil
    }

    private func toOscArg(_ element: Any) -> OscArgValue? {
        if let str = element as? String {
            return .string(str)
        }
        if let num = element as? NSNumber {
            // Check CFBooleanGetTypeID to distinguish Bool from Int/Float in Foundation JSONSerialization
            if CFGetTypeID(num) == CFBooleanGetTypeID() {
                return .bool(num.boolValue)
            }
            let objCType = String(cString: num.objCType)
            if objCType == "f" || objCType == "d" {
                return .float(num.floatValue)
            }
            return .int(num.int32Value)
        }
        return nil
    }
}
