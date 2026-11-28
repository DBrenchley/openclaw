import Foundation
import Network
import os

/// Handles "osc.send", "osc.sendBatch", and "osc.discover" node commands.
/// Defaults to TCP with OSC 1.1 SLIP framing (port 3032) for ETC Ion / Eos consoles,
/// with persistent socket reuse, multi-packet reply streaming, and UDP support.
actor OscSendHandler {
    typealias InvokeTuple = (ok: Bool, payloadJSON: String?, errorCode: String?, errorMessage: String?)

    struct DecodedOscMessage: Sendable {
        let address: String
        let typeTags: String
        let args: [OscArgValue]

        func toJSONObject() -> [String: Any] {
            let jsonArgs: [Any] = args.map { arg in
                switch arg {
                case .int(let v): return v
                case .float(let v): return v
                case .string(let v): return v
                case .bool(let v): return v
                case .null: return NSNull()
                }
            }
            return [
                "address": address,
                "args": jsonArgs
            ]
        }
    }

    enum OscArgValue: Sendable {
        case int(Int32)
        case float(Float32)
        case string(String)
        case bool(Bool)
        case null
    }

    private struct DiscoveredConsole: Sendable {
        let host: String
        let port: Int
        let latencyMs: Int64
        let oscVerified: Bool
        let reply: DecodedOscMessage?

        func toJSONObject() -> [String: Any] {
            var obj: [String: Any] = [
                "host": host,
                "port": port,
                "latencyMs": latencyMs,
                "oscVerified": oscVerified
            ]
            if let reply {
                obj["reply"] = reply.toJSONObject()
            }
            return obj
        }
    }

    private final class PooledTcpConnection: @unchecked Sendable {
        let connection: NWConnection
        let queue: DispatchQueue
        var receiveBuffer = Data()
        var isClosed = false

        init(connection: NWConnection, queue: DispatchQueue) {
            self.connection = connection
            self.queue = queue
        }

        func close() {
            guard !isClosed else { return }
            isClosed = true
            connection.cancel()
        }
    }

    private enum OscError: LocalizedError {
        case invalidRequest(String)
        case sendFailed(String)
        case batchFailed(String)
        case discoveryFailed(String)
        case timeout

        var errorCode: String {
            switch self {
            case .invalidRequest: return "INVALID_REQUEST"
            case .sendFailed: return "OSC_SEND_FAILED"
            case .batchFailed: return "OSC_SEND_BATCH_FAILED"
            case .discoveryFailed: return "OSC_DISCOVER_FAILED"
            case .timeout: return "OSC_TIMEOUT"
            }
        }

        var errorDescription: String? {
            switch self {
            case .invalidRequest(let msg),
                 .sendFailed(let msg),
                 .batchFailed(let msg),
                 .discoveryFailed(let msg):
                return msg
            case .timeout:
                return "OSC operation timed out"
            }
        }
    }

    private static let slipEnd: UInt8 = 0xC0
    private static let slipEsc: UInt8 = 0xDB
    private static let slipEscEnd: UInt8 = 0xDC
    private static let slipEscEsc: UInt8 = 0xDD

    private var tcpPool: [String: PooledTcpConnection] = [:]

    // MARK: - Public Node Command Handlers

    func handleOscSend(paramsJson: String?) async -> InvokeTuple {
        do {
            guard let params = parseParamsObject(paramsJson) else {
                throw OscError.invalidRequest("osc.send requires a JSON object")
            }

            let protocolStr = (stringParam(params, "protocol") ?? "tcp").lowercased()
            guard protocolStr == "tcp" || protocolStr == "udp" else {
                throw OscError.invalidRequest("protocol must be \"tcp\" or \"udp\"")
            }

            let defaultPort = protocolStr == "tcp" ? 3032 : 9000
            let host = stringParam(params, "host") ?? "127.0.0.1"
            let port = clamp(intParam(params, "port") ?? defaultPort, min: 1, max: 65535)
            guard let address = stringParam(params, "address") else {
                throw OscError.invalidRequest("osc.send requires \"address\"")
            }

            let defaultFraming = protocolStr == "tcp" ? "slip" : "raw"
            let framing = (stringParam(params, "framing") ?? defaultFraming).lowercased()
            guard framing == "slip" || framing == "length" || framing == "raw" else {
                throw OscError.invalidRequest("framing must be \"slip\", \"length\", or \"raw\"")
            }

            let persistent = boolParam(params, "persistent") ?? (protocolStr == "tcp")
            let timeoutMs = clamp(intParam(params, "timeoutMs") ?? 3000, min: 100, max: 30_000)
            let expectReply = boolParam(params, "expectReply") ?? false
            let replyTimeoutMs = clamp(intParam(params, "replyTimeoutMs") ?? 1000, min: 50, max: 30_000)
            let maxReplies = clamp(intParam(params, "maxReplies") ?? 1, min: 1, max: 256)
            let replyIdleMs = clamp(intParam(params, "replyIdleMs") ?? 150, min: 10, max: 5_000)

            let rawArgs = (params["args"] as? [Any]) ?? []
            let oscArgs = rawArgs.compactMap { toOscArg($0) }
            let rawPacket = buildOscPacket(address: address, args: oscArgs)

            let replies: [DecodedOscMessage]
            if protocolStr == "tcp" {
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
                    timeoutMs: timeoutMs,
                    expectReply: expectReply,
                    replyTimeoutMs: replyTimeoutMs,
                    maxReplies: maxReplies,
                    replyIdleMs: replyIdleMs
                )
            }

            var responseObj: [String: Any] = [
                "ok": true,
                "protocol": protocolStr,
                "framing": framing,
                "host": host,
                "port": port,
                "address": address
            ]

            if expectReply {
                if let first = replies.first {
                    responseObj["reply"] = first.toJSONObject()
                }
                responseObj["replies"] = replies.map { $0.toJSONObject() }
            }

            return okTuple(responseObj)
        } catch let err as OscError {
            return errorTuple(code: err.errorCode, message: err.localizedDescription)
        } catch {
            return errorTuple(code: "OSC_SEND_FAILED", message: error.localizedDescription)
        }
    }

    func handleOscSendBatch(paramsJson: String?) async -> InvokeTuple {
        do {
            guard let params = parseParamsObject(paramsJson) else {
                throw OscError.invalidRequest("osc.sendBatch requires a JSON object")
            }

            let protocolStr = (stringParam(params, "protocol") ?? "tcp").lowercased()
            guard protocolStr == "tcp" || protocolStr == "udp" else {
                throw OscError.invalidRequest("protocol must be \"tcp\" or \"udp\"")
            }

            let defaultPort = protocolStr == "tcp" ? 3032 : 9000
            let host = stringParam(params, "host") ?? "127.0.0.1"
            let port = clamp(intParam(params, "port") ?? defaultPort, min: 1, max: 65535)
            let defaultFraming = protocolStr == "tcp" ? "slip" : "raw"
            let framing = (stringParam(params, "framing") ?? defaultFraming).lowercased()
            guard framing == "slip" || framing == "length" || framing == "raw" else {
                throw OscError.invalidRequest("framing must be \"slip\", \"length\", or \"raw\"")
            }

            let persistent = boolParam(params, "persistent") ?? (protocolStr == "tcp")
            let timeoutMs = clamp(intParam(params, "timeoutMs") ?? 3000, min: 100, max: 30_000)
            let adaptive = boolParam(params, "adaptive") ?? true
            let initialDelayMs = Int64(clamp(intParam(params, "delayMs") ?? 15, min: 0, max: 5_000))
            let minDelayMs = Int64(clamp(intParam(params, "minDelayMs") ?? 3, min: 0, max: 5_000))
            let maxDelayMs = Int64(clamp(intParam(params, "maxDelayMs") ?? 150, min: Int(minDelayMs), max: 10_000))
            let pingEvery = clamp(intParam(params, "pingEvery") ?? 25, min: 0, max: 1_000)
            let pingWarnMs = Int64(clamp(intParam(params, "pingWarnMs") ?? 50, min: 5, max: 10_000))

            guard let commandsArray = params["commands"] as? [Any] else {
                throw OscError.invalidRequest("osc.sendBatch requires a \"commands\" array")
            }

            struct BatchItem {
                let rawPacket: Data
                let explicitDelayMs: Int64?
            }

            var items: [BatchItem] = []
            items.reserveCapacity(commandsArray.count)

            for (idx, el) in commandsArray.enumerated() {
                guard let obj = el as? [String: Any] else {
                    throw OscError.invalidRequest("commands[\(idx)] must be a JSON object")
                }
                guard let addr = stringParam(obj, "address") else {
                    throw OscError.invalidRequest("commands[\(idx)] missing \"address\"")
                }
                let args = ((obj["args"] as? [Any]) ?? []).compactMap { toOscArg($0) }
                let overrideDelay = intParam(obj, "delayMs").map { Int64(clamp($0, min: 0, max: 10_000)) }
                items.append(BatchItem(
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

            if protocolStr == "tcp" {
                let key = "\(host):\(port)"
                let conn: PooledTcpConnection
                if persistent {
                    conn = try await getOrCreateTcpConnection(key: key, host: host, port: port, timeoutMs: timeoutMs)
                } else {
                    conn = try await openTcpConnection(host: host, port: port, timeoutMs: timeoutMs)
                }
                defer {
                    if !persistent {
                        conn.close()
                    }
                }

                let pingBytes: Data? = (pingEvery > 0)
                    ? frameTcpPacket(buildOscPacket(address: "/eos/ping", args: [.string("batch_probe")]), framing: framing)
                    : nil

                do {
                    for (index, item) in items.enumerated() {
                        let framed = frameTcpPacket(item.rawPacket, framing: framing)
                        let tWrite0 = DispatchTime.now().uptimeNanoseconds
                        try await sendData(framed, on: conn, timeoutMs: timeoutMs)
                        let writeNs = max(1, Int64(DispatchTime.now().uptimeNanoseconds - tWrite0))

                        if adaptive && item.explicitDelayMs == nil {
                            if writeEmaNs == 0.0 {
                                writeEmaNs = Double(writeNs)
                            } else {
                                if Double(writeNs) > writeEmaNs * 2.2 && writeNs > 1_500_000 {
                                    currentDelay = min(maxDelayMs, max(minDelayMs, Int64(Double(currentDelay) * 1.5) + 2))
                                    cleanStreak = 0
                                } else {
                                    cleanStreak += 1
                                    if cleanStreak >= 5 && currentDelay > minDelayMs {
                                        currentDelay = max(minDelayMs, currentDelay - 1)
                                        cleanStreak = 0
                                    }
                                }
                                writeEmaNs = (0.2 * Double(writeNs)) + (0.8 * writeEmaNs)
                            }
                        }

                        if let pingBytes, pingEvery > 0, (index + 1) % pingEvery == 0, index < items.count - 1 {
                            let tPing0 = DispatchTime.now().uptimeNanoseconds
                            try await sendData(pingBytes, on: conn, timeoutMs: timeoutMs)
                            _ = try? await readTcpReplies(
                                on: conn,
                                framing: framing,
                                replyTimeoutMs: 400,
                                maxReplies: 1,
                                replyIdleMs: 25
                            )
                            let pingMs = Int64(DispatchTime.now().uptimeNanoseconds - tPing0) / 1_000_000
                            pingCount += 1
                            totalPingMs += pingMs

                            if adaptive {
                                if pingMs > pingWarnMs {
                                    currentDelay = min(maxDelayMs, max(minDelayMs, Int64(Double(currentDelay) * 1.75) + 4))
                                    cleanStreak = 0
                                } else if pingMs < (pingWarnMs / 2) && currentDelay > minDelayMs {
                                    currentDelay = max(minDelayMs, currentDelay - 1)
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
                        removeTcpConnection(key: key, expected: conn)
                    }
                    throw error
                }
            } else {
                for (index, item) in items.enumerated() {
                    _ = try await sendUdpOsc(
                        host: host,
                        port: port,
                        rawPacket: item.rawPacket,
                        timeoutMs: timeoutMs,
                        expectReply: false,
                        replyTimeoutMs: 100,
                        maxReplies: 1,
                        replyIdleMs: 50
                    )
                    let sleepMs = item.explicitDelayMs ?? currentDelay
                    if sleepMs > 0 && index < items.count - 1 {
                        try await Task.sleep(nanoseconds: UInt64(sleepMs) * 1_000_000)
                    }
                }
            }

            let responseObj: [String: Any] = [
                "ok": true,
                "protocol": protocolStr,
                "framing": framing,
                "host": host,
                "port": port,
                "sent": items.count,
                "finalDelayMs": currentDelay,
                "minDelayMs": minSeen,
                "peakDelayMs": peakSeen,
                "pingCount": pingCount,
                "avgPingMs": pingCount > 0 ? (totalPingMs / Int64(pingCount)) : -1
            ]
            return okTuple(responseObj)
        } catch let err as OscError {
            return errorTuple(code: err.errorCode, message: err.localizedDescription)
        } catch {
            return errorTuple(code: "OSC_SEND_BATCH_FAILED", message: error.localizedDescription)
        }
    }

    func handleOscDiscover(paramsJson: String?) async -> InvokeTuple {
        do {
            let params: [String: Any]
            if let raw = paramsJson?.trimmingCharacters(in: .whitespacesAndNewlines), !raw.isEmpty {
                guard let parsed = parseParamsObject(raw) else {
                    throw OscError.invalidRequest("osc.discover requires a JSON object")
                }
                params = parsed
            } else {
                params = [:]
            }

            let port = clamp(intParam(params, "port") ?? 3032, min: 1, max: 65535)
            let timeoutMs = clamp(intParam(params, "timeoutMs") ?? 350, min: 50, max: 5_000)
            let probePing = boolParam(params, "probePing") ?? true
            let explicitSubnet = stringParam(params, "subnet")

            let prefixes: [String]
            if let explicitSubnet {
                let parts = explicitSubnet.trimmingCharacters(in: CharacterSet(charactersIn: ". ")).split(separator: ".")
                guard parts.count >= 3 else {
                    throw OscError.invalidRequest("subnet must look like \"10.101.90\"")
                }
                prefixes = ["\(parts[0]).\(parts[1]).\(parts[2])"]
            } else {
                prefixes = detectLocalSubnets()
            }

            guard !prefixes.isEmpty else {
                return errorTuple(code: "DISCOVERY_FAILED", message: "no active IPv4 subnets found on device")
            }

            let discovered = await scanSubnets(
                prefixes: prefixes,
                port: port,
                timeoutMs: timeoutMs,
                probePing: probePing
            )

            let resultObj: [String: Any] = [
                "ok": true,
                "port": port,
                "subnetsScanned": prefixes.map { "\($0).0/24" },
                "count": discovered.count,
                "consoles": discovered.map { $0.toJSONObject() }
            ]
            return okTuple(resultObj)
        } catch let err as OscError {
            return errorTuple(code: err.errorCode, message: err.localizedDescription)
        } catch {
            return errorTuple(code: "OSC_DISCOVER_FAILED", message: error.localizedDescription)
        }
    }

    /// Closes and clears all cached persistent TCP sockets on disconnect or gateway switch.
    func closeAllConnections() {
        for conn in tcpPool.values {
            conn.close()
        }
        tcpPool.removeAll()
    }

    // MARK: - TCP & UDP Transport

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
        let framedBytes = frameTcpPacket(rawPacket, framing: framing)

        if !persistent {
            let conn = try await openTcpConnection(host: host, port: port, timeoutMs: timeoutMs)
            defer { conn.close() }
            try await sendData(framedBytes, on: conn, timeoutMs: timeoutMs)
            if expectReply {
                return try await readTcpReplies(
                    on: conn,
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
            let conn = try await getOrCreateTcpConnection(key: key, host: host, port: port, timeoutMs: timeoutMs)
            do {
                conn.receiveBuffer.removeAll(keepingCapacity: true)
                try await sendData(framedBytes, on: conn, timeoutMs: timeoutMs)
                if expectReply {
                    return try await readTcpReplies(
                        on: conn,
                        framing: framing,
                        replyTimeoutMs: replyTimeoutMs,
                        maxReplies: maxReplies,
                        replyIdleMs: replyIdleMs
                    )
                }
                return []
            } catch {
                removeTcpConnection(key: key, expected: conn)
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
        let created = try await openTcpConnection(host: host, port: port, timeoutMs: timeoutMs)
        tcpPool[key] = created
        return created
    }

    private func removeTcpConnection(key: String, expected: PooledTcpConnection) {
        if let current = tcpPool[key], current === expected {
            tcpPool.removeValue(forKey: key)
        }
        expected.close()
    }

    private func openTcpConnection(
        host: String,
        port: Int,
        timeoutMs: Int
    ) async throws -> PooledTcpConnection {
        guard let nwPort = NWEndpoint.Port(rawValue: UInt16(port)) else {
            throw OscError.invalidRequest("Invalid port: \(port)")
        }
        let tcpOptions = NWProtocolTCP.Options()
        tcpOptions.noDelay = true
        tcpOptions.enableKeepalive = true
        tcpOptions.connectionTimeout = max(1, timeoutMs / 1000)

        let params = NWParameters(tls: nil, tcp: tcpOptions)
        let connection = NWConnection(host: NWEndpoint.Host(host), port: nwPort, using: params)
        let queue = DispatchQueue(label: "ai.openclaw.osc.tcp.\(host).\(port)")
        let pooled = PooledTcpConnection(connection: connection, queue: queue)

        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            let settled = OSAllocatedUnfairLock(initialState: false)

            queue.asyncAfter(deadline: .now() + .milliseconds(timeoutMs)) {
                let didClaim = settled.withLock { state -> Bool in
                    if state { return false }
                    state = true
                    return true
                }
                if didClaim {
                    connection.cancel()
                    continuation.resume(throwing: OscError.timeout)
                }
            }

            connection.stateUpdateHandler = { state in
                switch state {
                case .ready:
                    let didClaim = settled.withLock { state -> Bool in
                        if state { return false }
                        state = true
                        return true
                    }
                    if didClaim {
                        continuation.resume(returning: ())
                    }
                case .failed(let error):
                    let didClaim = settled.withLock { state -> Bool in
                        if state { return false }
                        state = true
                        return true
                    }
                    if didClaim {
                        connection.cancel()
                        continuation.resume(throwing: error)
                    }
                case .cancelled:
                    let didClaim = settled.withLock { state -> Bool in
                        if state { return false }
                        state = true
                        return true
                    }
                    if didClaim {
                        continuation.resume(throwing: OscError.sendFailed("Connection cancelled"))
                    }
                default:
                    break
                }
            }

            connection.start(queue: queue)
        }

        return pooled
    }

    private func sendData(_ data: Data, on conn: PooledTcpConnection, timeoutMs: Int) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            let settled = OSAllocatedUnfairLock(initialState: false)
            let connection = conn.connection

            conn.queue.asyncAfter(deadline: .now() + .milliseconds(timeoutMs)) {
                let didClaim = settled.withLock { state -> Bool in
                    if state { return false }
                    state = true
                    return true
                }
                if didClaim {
                    continuation.resume(throwing: OscError.timeout)
                }
            }

            connection.send(content: data, completion: .contentProcessed { error in
                let didClaim = settled.withLock { state -> Bool in
                    if state { return false }
                    state = true
                    return true
                }
                guard didClaim else { return }
                if let error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: ())
                }
            })
        }
    }

    private func readTcpReplies(
        on conn: PooledTcpConnection,
        framing: String,
        replyTimeoutMs: Int,
        maxReplies: Int,
        replyIdleMs: Int
    ) async throws -> [DecodedOscMessage] {
        var results: [DecodedOscMessage] = []

        while results.count < maxReplies {
            let waitMs = results.isEmpty ? replyTimeoutMs : replyIdleMs

            if let extracted = extractNextFrame(from: &conn.receiveBuffer, framing: framing) {
                if let decoded = decodeOscPacket(extracted) {
                    results.append(decoded)
                }
                continue
            }

            do {
                let chunk = try await receiveChunk(on: conn, timeoutMs: waitMs)
                if chunk.isEmpty {
                    break
                }
                conn.receiveBuffer.append(chunk)
                while results.count < maxReplies,
                      let extracted = extractNextFrame(from: &conn.receiveBuffer, framing: framing) {
                    if let decoded = decodeOscPacket(extracted) {
                        results.append(decoded)
                    }
                }
            } catch OscError.timeout {
                break
            }
        }

        return results
    }

    private func receiveChunk(on conn: PooledTcpConnection, timeoutMs: Int) async throws -> Data {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Data, Error>) in
            let settled = OSAllocatedUnfairLock(initialState: false)
            let connection = conn.connection

            conn.queue.asyncAfter(deadline: .now() + .milliseconds(timeoutMs)) {
                let didClaim = settled.withLock { state -> Bool in
                    if state { return false }
                    state = true
                    return true
                }
                if didClaim {
                    continuation.resume(throwing: OscError.timeout)
                }
            }

            connection.receive(minimumIncompleteLength: 1, maximumLength: 8192) { content, _, isComplete, error in
                let didClaim = settled.withLock { state -> Bool in
                    if state { return false }
                    state = true
                    return true
                }
                guard didClaim else { return }
                if let error {
                    continuation.resume(throwing: error)
                } else if let content, !content.isEmpty {
                    continuation.resume(returning: content)
                } else if isComplete {
                    continuation.resume(returning: Data())
                } else {
                    continuation.resume(returning: Data())
                }
            }
        }
    }

    private func sendUdpOsc(
        host: String,
        port: Int,
        rawPacket: Data,
        timeoutMs: Int,
        expectReply: Bool,
        replyTimeoutMs: Int,
        maxReplies: Int,
        replyIdleMs: Int
    ) async throws -> [DecodedOscMessage] {
        guard let nwPort = NWEndpoint.Port(rawValue: UInt16(port)) else {
            throw OscError.invalidRequest("Invalid UDP port: \(port)")
        }
        let params = NWParameters.udp
        let connection = NWConnection(host: NWEndpoint.Host(host), port: nwPort, using: params)
        let queue = DispatchQueue(label: "ai.openclaw.osc.udp.\(host).\(port)")
        let pooled = PooledTcpConnection(connection: connection, queue: queue)
        defer { pooled.close() }

        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            let settled = OSAllocatedUnfairLock(initialState: false)

            queue.asyncAfter(deadline: .now() + .milliseconds(timeoutMs)) {
                let didClaim = settled.withLock { state -> Bool in
                    if state { return false }
                    state = true
                    return true
                }
                if didClaim {
                    connection.cancel()
                    continuation.resume(throwing: OscError.timeout)
                }
            }

            connection.stateUpdateHandler = { state in
                switch state {
                case .ready:
                    let didClaim = settled.withLock { state -> Bool in
                        if state { return false }
                        state = true
                        return true
                    }
                    if didClaim {
                        continuation.resume(returning: ())
                    }
                case .failed(let err):
                    let didClaim = settled.withLock { state -> Bool in
                        if state { return false }
                        state = true
                        return true
                    }
                    if didClaim {
                        continuation.resume(throwing: err)
                    }
                default:
                    break
                }
            }
            connection.start(queue: queue)
        }

        try await sendData(rawPacket, on: pooled, timeoutMs: timeoutMs)
        guard expectReply else { return [] }

        var replies: [DecodedOscMessage] = []
        while replies.count < maxReplies {
            let waitMs = replies.isEmpty ? replyTimeoutMs : replyIdleMs
            do {
                let chunk = try await receiveChunk(on: pooled, timeoutMs: waitMs)
                if chunk.isEmpty { break }
                if let decoded = decodeOscPacket(chunk) {
                    replies.append(decoded)
                }
            } catch OscError.timeout {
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
    ) async -> [DiscoveredConsole] {
        let pingFrame: Data? = probePing
            ? frameTcpPacket(buildOscPacket(address: "/eos/ping", args: [.string("openclaw")]), framing: "slip")
            : nil

        let targets = prefixes.flatMap { prefix in
            (1...254).map { "\(prefix).\($0)" }
        }

        var found: [DiscoveredConsole] = []
        let maxConcurrency = 48

        await withTaskGroup(of: DiscoveredConsole?.self) { group in
            var iterator = targets.makeIterator()
            for _ in 0..<maxConcurrency {
                guard let ip = iterator.next() else { break }
                group.addTask {
                    await self.probeHost(ip: ip, port: port, timeoutMs: timeoutMs, pingFrame: pingFrame)
                }
            }

            while let result = await group.next() {
                if let entry = result {
                    found.append(entry)
                }
                if let nextIp = iterator.next() {
                    group.addTask {
                        await self.probeHost(ip: nextIp, port: port, timeoutMs: timeoutMs, pingFrame: pingFrame)
                    }
                }
            }
        }

        return found.sorted { $0.host < $1.host }
    }

    private func probeHost(
        ip: String,
        port: Int,
        timeoutMs: Int,
        pingFrame: Data?
    ) async -> DiscoveredConsole? {
        let startNs = DispatchTime.now().uptimeNanoseconds
        guard let conn = try? await openTcpConnection(host: ip, port: port, timeoutMs: timeoutMs) else {
            return nil
        }
        defer { conn.close() }

        let latencyMs = max(1, Int64(DispatchTime.now().uptimeNanoseconds - startNs) / 1_000_000)
        var replyMsg: DecodedOscMessage?

        if let pingFrame {
            if (try? await sendData(pingFrame, on: conn, timeoutMs: timeoutMs)) != nil {
                if let replies = try? await readTcpReplies(
                    on: conn,
                    framing: "slip",
                    replyTimeoutMs: timeoutMs,
                    maxReplies: 1,
                    replyIdleMs: 50
                ) {
                    replyMsg = replies.first
                }
            }
        }

        return DiscoveredConsole(
            host: ip,
            port: port,
            latencyMs: latencyMs,
            oscVerified: replyMsg != nil,
            reply: replyMsg
        )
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
            defer { ptr = current.pointee.ifa_next }
            let flags = Int32(current.pointee.ifa_flags)
            let isUp = (flags & IFF_UP) != 0
            let isLoopback = (flags & IFF_LOOPBACK) != 0
            guard isUp && !isLoopback, let addr = current.pointee.ifa_addr else { continue }

            if addr.pointee.sa_family == UInt8(AF_INET) {
                var hostname = [CChar](repeating: 0, count: Int(NI_MAXHOST))
                let res = getnameinfo(
                    addr,
                    socklen_t(addr.pointee.sa_len),
                    &hostname,
                    socklen_t(hostname.count),
                    nil,
                    0,
                    NI_NUMERICHOST
                )
                if res == 0 {
                    let ipBytes = hostname.prefix { $0 != 0 }.map { UInt8(bitPattern: $0) }
                    let ip = String(decoding: ipBytes, as: UTF8.self)
                    let parts = ip.split(separator: ".")
                    if parts.count == 4 && !ip.hasPrefix("127.") && !ip.hasPrefix("169.254.") {
                        let prefix = "\(parts[0]).\(parts[1]).\(parts[2])"
                        if !seen.contains(prefix) {
                            seen.insert(prefix)
                            subnets.append(prefix)
                        }
                    }
                }
            }
        }

        return subnets
    }

    // MARK: - OSC 1.0 / 1.1 Packet & SLIP Framing

    private func frameTcpPacket(_ rawPacket: Data, framing: String) -> Data {
        switch framing {
        case "slip":
            return slipEncode(rawPacket)
        case "length":
            var out = Data(capacity: 4 + rawPacket.count)
            var lenBE = UInt32(rawPacket.count).bigEndian
            out.append(Data(bytes: &lenBE, count: 4))
            out.append(rawPacket)
            return out
        default:
            return rawPacket
        }
    }

    private func slipEncode(_ data: Data) -> Data {
        var out = Data(capacity: data.count + 8)
        out.append(Self.slipEnd)
        for byte in data {
            switch byte {
            case Self.slipEnd:
                out.append(Self.slipEsc)
                out.append(Self.slipEscEnd)
            case Self.slipEsc:
                out.append(Self.slipEsc)
                out.append(Self.slipEscEsc)
            default:
                out.append(byte)
            }
        }
        out.append(Self.slipEnd)
        return out
    }

    private func extractNextFrame(from buffer: inout Data, framing: String) -> Data? {
        guard !buffer.isEmpty else { return nil }

        switch framing {
        case "slip":
            var started = false
            var decoded = Data()
            var consumed = 0
            var idx = buffer.startIndex

            while idx < buffer.endIndex {
                let b = buffer[idx]
                consumed += 1
                idx = buffer.index(after: idx)

                switch b {
                case Self.slipEnd:
                    if started && !decoded.isEmpty {
                        buffer.removeFirst(consumed)
                        return decoded
                    }
                    started = true
                case Self.slipEsc:
                    started = true
                    guard idx < buffer.endIndex else {
                        return nil
                    }
                    let next = buffer[idx]
                    consumed += 1
                    idx = buffer.index(after: idx)
                    switch next {
                    case Self.slipEscEnd:
                        decoded.append(Self.slipEnd)
                    case Self.slipEscEsc:
                        decoded.append(Self.slipEsc)
                    default:
                        decoded.append(next)
                    }
                default:
                    started = true
                    decoded.append(b)
                }
            }
            return nil

        case "length":
            guard buffer.count >= 4 else { return nil }
            let len: UInt32 = buffer.prefix(4).withUnsafeBytes { raw in
                raw.loadUnaligned(as: UInt32.self).bigEndian
            }
            guard len > 0 && len <= 1_048_576 else {
                buffer.removeAll()
                return nil
            }
            let totalNeeded = 4 + Int(len)
            guard buffer.count >= totalNeeded else { return nil }
            let payload = Data(buffer.dropFirst(4).prefix(Int(len)))
            buffer.removeFirst(totalNeeded)
            return payload

        default:
            let payload = buffer
            buffer.removeAll()
            return payload
        }
    }

    private func buildOscPacket(address: String, args: [OscArgValue]) -> Data {
        var packet = oscString(address)
        var typeTags = ","
        var argData = Data()

        for arg in args {
            switch arg {
            case .int(let v):
                typeTags.append("i")
                var be = v.bigEndian
                argData.append(Data(bytes: &be, count: 4))
            case .float(let v):
                typeTags.append("f")
                var be = v.bitPattern.bigEndian
                argData.append(Data(bytes: &be, count: 4))
            case .string(let s):
                typeTags.append("s")
                argData.append(oscString(s))
            case .bool(let b):
                typeTags.append(b ? "T" : "F")
            case .null:
                typeTags.append("N")
            }
        }

        packet.append(oscString(typeTags))
        packet.append(argData)
        return packet
    }

    private func decodeOscPacket(_ bytes: Data) -> DecodedOscMessage? {
        guard let (address, afterAddress) = readOscString(bytes, start: 0), address.hasPrefix("/") else {
            return nil
        }
        guard afterAddress < bytes.count else {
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
                let slice = bytes[bytes.index(bytes.startIndex, offsetBy: cursor)..<bytes.index(bytes.startIndex, offsetBy: cursor + 4)]
                let val = slice.withUnsafeBytes { Int32(bitPattern: $0.loadUnaligned(as: UInt32.self).bigEndian) }
                args.append(.int(val))
                cursor += 4
            case "f":
                guard cursor + 4 <= bytes.count else { break }
                let slice = bytes[bytes.index(bytes.startIndex, offsetBy: cursor)..<bytes.index(bytes.startIndex, offsetBy: cursor + 4)]
                let bits = slice.withUnsafeBytes { $0.loadUnaligned(as: UInt32.self).bigEndian }
                args.append(.float(Float32(bitPattern: bits)))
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

    private func oscString(_ s: String) -> Data {
        var data = Data(s.utf8)
        data.append(0)
        let pad = (4 - (data.count % 4)) % 4
        if pad > 0 {
            data.append(contentsOf: [UInt8](repeating: 0, count: pad))
        }
        return data
    }

    private func readOscString(_ bytes: Data, start: Int) -> (String, Int)? {
        guard start >= 0 && start < bytes.count else { return nil }
        var zeroIdx = start
        while zeroIdx < bytes.count {
            let byte = bytes[bytes.index(bytes.startIndex, offsetBy: zeroIdx)]
            if byte == 0 { break }
            zeroIdx += 1
        }
        guard zeroIdx < bytes.count else { return nil }
        let startIndex = bytes.index(bytes.startIndex, offsetBy: start)
        let endIndex = bytes.index(bytes.startIndex, offsetBy: zeroIdx)
        let text = String(decoding: bytes[startIndex..<endIndex], as: UTF8.self)
        let rawLen = (zeroIdx - start) + 1
        let pad = (4 - (rawLen % 4)) % 4
        return (text, start + rawLen + pad)
    }

    // MARK: - JSON & Parameter Helpers

    private func parseParamsObject(_ jsonStr: String?) -> [String: Any]? {
        guard let jsonStr, let data = jsonStr.data(using: .utf8) else { return nil }
        return (try? JSONSerialization.jsonObject(with: data)) as? [String: Any]
    }

    private func stringParam(_ dict: [String: Any], _ key: String) -> String? {
        guard let raw = dict[key] as? String else { return nil }
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        return trimmed.isEmpty ? nil : trimmed
    }

    private func intParam(_ dict: [String: Any], _ key: String) -> Int? {
        if let v = dict[key] as? Int { return v }
        if let v = dict[key] as? Double { return Int(v) }
        if let s = dict[key] as? String { return Int(s.trimmingCharacters(in: .whitespacesAndNewlines)) }
        return nil
    }

    private func boolParam(_ dict: [String: Any], _ key: String) -> Bool? {
        if let v = dict[key] as? Bool { return v }
        if let v = dict[key] as? Int { return v != 0 }
        if let s = dict[key] as? String {
            switch s.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() {
            case "true", "1": return true
            case "false", "0": return false
            default: return nil
            }
        }
        return nil
    }

    private func toOscArg(_ value: Any) -> OscArgValue? {
        if value is NSNull { return .null }
        if let b = value as? Bool { return .bool(b) }
        if let s = value as? String { return .string(s) }
        if let num = value as? NSNumber {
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

    private func clamp(_ value: Int, min minVal: Int, max maxVal: Int) -> Int {
        Swift.max(minVal, Swift.min(maxVal, value))
    }

    private func okTuple(_ obj: [String: Any]) -> InvokeTuple {
        guard let data = try? JSONSerialization.data(withJSONObject: obj),
              let str = String(data: data, encoding: .utf8) else {
            return (ok: true, payloadJSON: "{\"ok\":true}", errorCode: nil, errorMessage: nil)
        }
        return (ok: true, payloadJSON: str, errorCode: nil, errorMessage: nil)
    }

    private func errorTuple(code: String, message: String) -> InvokeTuple {
        return (ok: false, payloadJSON: nil, errorCode: code, errorMessage: message)
    }
}
