import Foundation
import Network
import os

/// Handles "osc.send", "osc.sendBatch", and "osc.discover" node commands.
/// Defaults to TCP with OSC 1.1 SLIP framing (port 3032) for ETC Ion / Eos consoles,
/// with optional persistent socket reuse, multi-packet reply streaming, and UDP support.
actor OscSendHandler {
    private static let slipEnd: UInt8 = 0xC0
    private static let slipEsc: UInt8 = 0xDB
    private static let slipEscEnd: UInt8 = 0xDC
    private static let slipEscEsc: UInt8 = 0xDD

    private final class PooledTcpConnection {
        let connection: NWConnection
        var isBusy: Bool = false
        var waiters: [CheckedContinuation<Void, Never>] = []

        init(connection: NWConnection) {
            self.connection = connection
        }

        func acquire() async {
            if !isBusy {
                isBusy = true
                return
            }
            await withCheckedContinuation { continuation in
                waiters.append(continuation)
            }
        }

        func release() {
            if let next = waiters.first {
                waiters.removeFirst()
                next.resume()
            } else {
                isBusy = false
            }
        }
    }

    private struct DecodedOscMessage: Sendable {
        let address: String
        let typeTags: String
        let args: [OscValue]

        func toJsonObject() -> [String: Any] {
            var jsonArgs: [Any] = []
            for arg in args {
                switch arg {
                case let .int(v):
                    jsonArgs.append(v)
                case let .float(v):
                    jsonArgs.append(v)
                case let .string(v):
                    jsonArgs.append(v)
                case let .bool(v):
                    jsonArgs.append(v)
                case .null:
                    jsonArgs.append(NSNull())
                }
            }
            return [
                "address": address,
                "args": jsonArgs,
            ]
        }
    }

    private enum OscValue: Sendable {
        case int(Int32)
        case float(Float)
        case string(String)
        case bool(Bool)
        case null
    }

    private struct DiscoveredConsole: Sendable {
        let host: String
        let port: Int
        let latencyMs: Int
        let oscVerified: Bool
        let reply: DecodedOscMessage?

        func toJsonObject() -> [String: Any] {
            var dict: [String: Any] = [
                "host": host,
                "port": port,
                "latencyMs": latencyMs,
                "oscVerified": oscVerified,
            ]
            if let reply {
                dict["reply"] = reply.toJsonObject()
            }
            return dict
        }
    }

    private enum OscHandlerError: LocalizedError {
        case invalidRequest(String)
        case sendFailed(String)
        case discoveryFailed(String)

        var errorDescription: String? {
            switch self {
            case let .invalidRequest(msg),
                 let .sendFailed(msg),
                 let .discoveryFailed(msg):
                return msg
            }
        }
    }

    private var tcpPool: [String: PooledTcpConnection] = [:]

    /// Closes and clears all cached persistent TCP sockets (e.g., on disconnect/teardown).
    func closeAllConnections() {
        for (_, pooled) in tcpPool {
            pooled.connection.cancel()
        }
        tcpPool.removeAll()
    }

    // MARK: - osc.send

    func handleOscSend(paramsJson: String?) async throws -> String {
        guard let params = Self.parseJsonParamsObject(paramsJson) else {
            throw OscHandlerError.invalidRequest("osc.send requires a JSON object")
        }

        let protocolName = (Self.stringParam(params, "protocol") ?? "tcp").lowercased()
        guard protocolName == "tcp" || protocolName == "udp" else {
            throw OscHandlerError.invalidRequest("protocol must be \"tcp\" or \"udp\"")
        }

        let defaultPort = (protocolName == "tcp") ? 3032 : 9000
        let host = Self.stringParam(params, "host") ?? "127.0.0.1"
        let port = Self.clamp(Self.intParam(params, "port") ?? defaultPort, min: 1, max: 65535)

        guard let address = Self.stringParam(params, "address") else {
            throw OscHandlerError.invalidRequest("osc.send requires \"address\"")
        }

        let defaultFraming = (protocolName == "tcp") ? "slip" : "raw"
        let framing = (Self.stringParam(params, "framing") ?? defaultFraming).lowercased()
        guard framing == "slip" || framing == "length" || framing == "raw" else {
            throw OscHandlerError.invalidRequest("framing must be \"slip\", \"length\", or \"raw\"")
        }

        let persistent = Self.boolParam(params, "persistent") ?? (protocolName == "tcp")
        let timeoutMs = Self.clamp(Self.intParam(params, "timeoutMs") ?? 3000, min: 100, max: 30_000)
        let expectReply = Self.boolParam(params, "expectReply") ?? false
        let replyTimeoutMs = Self.clamp(Self.intParam(params, "replyTimeoutMs") ?? 1000, min: 50, max: 30_000)
        let maxReplies = Self.clamp(Self.intParam(params, "maxReplies") ?? 1, min: 1, max: 256)
        let replyIdleMs = Self.clamp(Self.intParam(params, "replyIdleMs") ?? 150, min: 10, max: 5_000)

        let args = Self.parseOscArgs(params["args"] as? [Any])
        let rawPacket = Self.buildOscPacket(address: address, args: args)

        let replies: [DecodedOscMessage]
        do {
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
        } catch {
            throw OscHandlerError.sendFailed(error.localizedDescription)
        }

        var responseObj: [String: Any] = [
            "ok": true,
            "protocol": protocolName,
            "framing": framing,
            "host": host,
            "port": port,
            "address": address,
        ]
        if expectReply {
            if let first = replies.first {
                responseObj["reply"] = first.toJsonObject()
            }
            responseObj["replies"] = replies.map { $0.toJsonObject() }
        }

        return try Self.encodeJsonObject(responseObj)
    }

    // MARK: - osc.sendBatch

    func handleOscSendBatch(paramsJson: String?) async throws -> String {
        guard let params = Self.parseJsonParamsObject(paramsJson) else {
            throw OscHandlerError.invalidRequest("osc.sendBatch requires a JSON object")
        }

        let protocolName = (Self.stringParam(params, "protocol") ?? "tcp").lowercased()
        guard protocolName == "tcp" || protocolName == "udp" else {
            throw OscHandlerError.invalidRequest("protocol must be \"tcp\" or \"udp\"")
        }

        let defaultPort = (protocolName == "tcp") ? 3032 : 9000
        let host = Self.stringParam(params, "host") ?? "127.0.0.1"
        let port = Self.clamp(Self.intParam(params, "port") ?? defaultPort, min: 1, max: 65535)

        let defaultFraming = (protocolName == "tcp") ? "slip" : "raw"
        let framing = (Self.stringParam(params, "framing") ?? defaultFraming).lowercased()
        guard framing == "slip" || framing == "length" || framing == "raw" else {
            throw OscHandlerError.invalidRequest("framing must be \"slip\", \"length\", or \"raw\"")
        }

        let persistent = Self.boolParam(params, "persistent") ?? (protocolName == "tcp")
        let timeoutMs = Self.clamp(Self.intParam(params, "timeoutMs") ?? 3000, min: 100, max: 30_000)
        let adaptive = Self.boolParam(params, "adaptive") ?? true
        let initialDelayMs = Self.clamp(Self.intParam(params, "delayMs") ?? 15, min: 0, max: 5_000)
        let minDelayMs = Self.clamp(Self.intParam(params, "minDelayMs") ?? 3, min: 0, max: 5_000)
        let maxDelayMs = Self.clamp(Self.intParam(params, "maxDelayMs") ?? 150, min: minDelayMs, max: 10_000)
        let pingEvery = Self.clamp(Self.intParam(params, "pingEvery") ?? 25, min: 0, max: 1_000)
        let pingWarnMs = Self.clamp(Self.intParam(params, "pingWarnMs") ?? 50, min: 5, max: 10_000)

        guard let commands = params["commands"] as? [Any] else {
            throw OscHandlerError.invalidRequest("osc.sendBatch requires a \"commands\" array")
        }

        struct BatchItem {
            let address: String
            let rawPacket: Data
            let explicitDelayMs: Int?
        }

        var items: [BatchItem] = []
        items.reserveCapacity(commands.count)

        for (idx, el) in commands.enumerated() {
            guard let obj = el as? [String: Any] else {
                throw OscHandlerError.invalidRequest("commands[\(idx)] must be a JSON object")
            }
            guard let addr = Self.stringParam(obj, "address") else {
                throw OscHandlerError.invalidRequest("commands[\(idx)] missing \"address\"")
            }
            let args = Self.parseOscArgs(obj["args"] as? [Any])
            let overrideDelay = Self.intParam(obj, "delayMs").map { Self.clamp($0, min: 0, max: 10_000) }
            items.append(BatchItem(
                address: addr,
                rawPacket: Self.buildOscPacket(address: addr, args: args),
                explicitDelayMs: overrideDelay
            ))
        }

        var currentDelay = initialDelayMs
        var minSeen = initialDelayMs
        var peakSeen = initialDelayMs
        var writeEmaNs: Double = 0.0
        var cleanStreak = 0
        var pingCount = 0
        var totalPingMs = 0

        func runTcpWriteLoop(on connection: NWConnection) async throws {
            let pingBytes: Data? = (pingEvery > 0 && protocolName == "tcp")
                ? Self.frameTcpPacket(
                    rawPacket: Self.buildOscPacket(address: "/eos/ping", args: [.string("batch_probe")]),
                    framing: framing
                )
                : nil

            for (index, item) in items.enumerated() {
                let framed = Self.frameTcpPacket(rawPacket: item.rawPacket, framing: framing)
                let tWrite0 = DispatchTime.now().uptimeNanoseconds
                try await Self.sendData(framed, on: connection)
                let tWrite1 = DispatchTime.now().uptimeNanoseconds
                let writeNs = max(Int64(1), Int64(bitPattern: tWrite1 &- tWrite0))

                if adaptive && item.explicitDelayMs == nil {
                    if writeEmaNs == 0.0 {
                        writeEmaNs = Double(writeNs)
                    } else {
                        if Double(writeNs) > writeEmaNs * 2.2 && writeNs > 1_500_000 {
                            currentDelay = Self.clamp(Int(Double(currentDelay) * 1.5) + 2, min: minDelayMs, max: maxDelayMs)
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
                    try await Self.sendData(pingBytes, on: connection)
                    _ = try? await Self.readTcpReplies(
                        from: connection,
                        framing: framing,
                        replyTimeoutMs: 400,
                        maxReplies: 1,
                        replyIdleMs: 25
                    )
                    let tPing1 = DispatchTime.now().uptimeNanoseconds
                    let pingMs = Int(Int64(bitPattern: tPing1 &- tPing0) / 1_000_000)
                    pingCount += 1
                    totalPingMs += pingMs

                    if adaptive {
                        if pingMs > pingWarnMs {
                            currentDelay = Self.clamp(Int(Double(currentDelay) * 1.75) + 4, min: minDelayMs, max: maxDelayMs)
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
        }

        do {
            if protocolName == "tcp" {
                if persistent {
                    let key = "\(host):\(port)"
                    let pooled = try await getOrCreateTcpConnection(key: key, host: host, port: port, timeoutMs: timeoutMs)
                    await pooled.acquire()
                    do {
                        try await runTcpWriteLoop(on: pooled.connection)
                        pooled.release()
                    } catch {
                        pooled.release()
                        removeTcpConnection(key: key, pooled: pooled)
                        throw error
                    }
                } else {
                    let conn = try await Self.openConnection(host: host, port: port, useUdp: false, timeoutMs: timeoutMs)
                    defer { conn.cancel() }
                    try await runTcpWriteLoop(on: conn)
                }
            } else {
                let conn = try await Self.openConnection(host: host, port: port, useUdp: true, timeoutMs: timeoutMs)
                defer { conn.cancel() }
                for (index, item) in items.enumerated() {
                    try await Self.sendData(item.rawPacket, on: conn)
                    let sleepMs = item.explicitDelayMs ?? currentDelay
                    if sleepMs > 0 && index < items.count - 1 {
                        try await Task.sleep(nanoseconds: UInt64(sleepMs) * 1_000_000)
                    }
                }
            }
        } catch {
            throw OscHandlerError.sendFailed(error.localizedDescription)
        }

        let avgPingMs = pingCount > 0 ? (totalPingMs / pingCount) : -1
        let responseObj: [String: Any] = [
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
            "avgPingMs": avgPingMs,
        ]
        return try Self.encodeJsonObject(responseObj)
    }

    // MARK: - osc.discover

    func handleOscDiscover(paramsJson: String?) async throws -> String {
        let params: [String: Any]
        if let trimmed = paramsJson?.trimmingCharacters(in: .whitespacesAndNewlines), !trimmed.isEmpty {
            guard let parsed = Self.parseJsonParamsObject(trimmed) else {
                throw OscHandlerError.invalidRequest("osc.discover requires a JSON object")
            }
            params = parsed
        } else {
            params = [:]
        }

        let port = Self.clamp(Self.intParam(params, "port") ?? 3032, min: 1, max: 65535)
        let timeoutMs = Self.clamp(Self.intParam(params, "timeoutMs") ?? 350, min: 50, max: 5_000)
        let probePing = Self.boolParam(params, "probePing") ?? true
        let explicitSubnet = Self.stringParam(params, "subnet")

        let prefixes: [String]
        if let explicitSubnet {
            let trimmed = explicitSubnet.trimmingCharacters(in: CharacterSet(charactersIn: " ."))
            let parts = trimmed.split(separator: ".")
            guard parts.count >= 3 else {
                throw OscHandlerError.invalidRequest("subnet must look like \"10.101.90\"")
            }
            prefixes = ["\(parts[0]).\(parts[1]).\(parts[2])"]
        } else {
            prefixes = Self.detectLocalSubnets()
        }

        guard !prefixes.isEmpty else {
            throw OscHandlerError.discoveryFailed("no active IPv4 subnets found on device")
        }

        let discovered = await Self.scanSubnets(
            prefixes: prefixes,
            port: port,
            timeoutMs: timeoutMs,
            probePing: probePing
        )

        let result: [String: Any] = [
            "ok": true,
            "port": port,
            "subnetsScanned": prefixes.map { "\($0).0/24" },
            "count": discovered.count,
            "consoles": discovered.map { $0.toJsonObject() },
        ]
        return try Self.encodeJsonObject(result)
    }

    // MARK: - TCP / UDP Transport Helpers

    private func sendTcpOsc(
        host: String,
        port: Int,
        rawPacket: Data,
        framing: String,
        persistent: BooleanLiteralType,
        timeoutMs: Int,
        expectReply: Bool,
        replyTimeoutMs: Int,
        maxReplies: Int,
        replyIdleMs: Int
    ) async throws -> [DecodedOscMessage] {
        let framedBytes = Self.frameTcpPacket(rawPacket: rawPacket, framing: framing)

        if !persistent {
            let conn = try await Self.openConnection(host: host, port: port, useUdp: false, timeoutMs: timeoutMs)
            defer { conn.cancel() }
            try await Self.sendData(framedBytes, on: conn)
            guard expectReply else { return [] }
            return try await Self.readTcpReplies(
                from: conn,
                framing: framing,
                replyTimeoutMs: replyTimeoutMs,
                maxReplies: maxReplies,
                replyIdleMs: replyIdleMs
            )
        }

        let key = "\(host):\(port)"
        var attempt = 0
        while true {
            let pooled = try await getOrCreateTcpConnection(key: key, host: host, port: port, timeoutMs: timeoutMs)
            await pooled.acquire()
            do {
                try await Self.sendData(framedBytes, on: pooled.connection)
                let replies: [DecodedOscMessage]
                if expectReply {
                    replies = try await Self.readTcpReplies(
                        from: pooled.connection,
                        framing: framing,
                        replyTimeoutMs: replyTimeoutMs,
                        maxReplies: maxReplies,
                        replyIdleMs: replyIdleMs
                    )
                } else {
                    replies = []
                }
                pooled.release()
                return replies
            } catch {
                pooled.release()
                removeTcpConnection(key: key, pooled: pooled)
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
        if let existing = tcpPool[key], existing.connection.state == .ready {
            return existing
        }
        if let stale = tcpPool.removeValue(forKey: key) {
            stale.connection.cancel()
        }

        let conn = try await Self.openConnection(host: host, port: port, useUdp: false, timeoutMs: timeoutMs)
        if let race = tcpPool[key], race.connection.state == .ready {
            conn.cancel()
            return race
        }
        let created = PooledTcpConnection(connection: conn)
        tcpPool[key] = created
        return created
    }

    private func removeTcpConnection(key: String, pooled: PooledTcpConnection) {
        if tcpPool[key] === pooled {
            tcpPool.removeValue(forKey: key)
        }
        pooled.connection.cancel()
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
        let conn = try await Self.openConnection(host: host, port: port, useUdp: true, timeoutMs: replyTimeoutMs)
        defer { conn.cancel() }

        try await Self.sendData(rawPacket, on: conn)
        guard expectReply else { return [] }

        var replies: [DecodedOscMessage] = []
        while replies.count < maxReplies {
            let timeout = replies.isEmpty ? replyTimeoutMs : replyIdleMs
            guard let chunk = try? await Self.receiveChunk(from: conn, maxBytes: 8192, timeoutMs: timeout),
                  !chunk.isEmpty
            else {
                break
            }
            if let decoded = Self.decodeOscPacket(chunk) {
                replies.append(decoded)
            }
        }
        return replies
    }

    private static func openConnection(
        host: String,
        port: Int,
        useUdp: Bool,
        timeoutMs: Int
    ) async throws -> NWConnection {
        guard let nwPort = NWEndpoint.Port(rawValue: UInt16(port)) else {
            throw OscHandlerError.invalidRequest("Invalid port: \(port)")
        }
        let nwHost = NWEndpoint.Host(host)
        let parameters: NWParameters
        if useUdp {
            parameters = .udp
        } else {
            let tcpOptions = NWProtocolTCP.Options()
            tcpOptions.noDelay = true
            tcpOptions.enableKeepalive = true
            tcpOptions.connectionTimeout = max(1, (timeoutMs + 999) / 1000)
            parameters = NWParameters(tls: nil, tcp: tcpOptions)
        }

        let connection = NWConnection(host: nwHost, port: nwPort, using: parameters)
        let queue = DispatchQueue(label: "ai.openclaw.osc.\(UUID().uuidString)")

        return try await withCheckedThrowingContinuation { continuation in
            let settled = OSAllocatedUnfairLock(initialState: false)

            let timeoutWork = DispatchWorkItem {
                let didClaim = settled.withLock { flag -> Bool in
                    guard !flag else { return false }
                    flag = true
                    return true
                }
                guard didClaim else { return }
                connection.cancel()
                continuation.resume(throwing: OscHandlerError.sendFailed("Connection timed out after \(timeoutMs)ms"))
            }
            queue.asyncAfter(deadline: .now() + .milliseconds(timeoutMs), execute: timeoutWork)

            connection.stateUpdateHandler = { state in
                switch state {
                case .ready:
                    let didClaim = settled.withLock { flag -> Bool in
                        guard !flag else { return false }
                        flag = true
                        return true
                    }
                    guard didClaim else { return }
                    timeoutWork.cancel()
                    continuation.resume(returning: connection)
                case let .failed(error):
                    let didClaim = settled.withLock { flag -> Bool in
                        guard !flag else { return false }
                        flag = true
                        return true
                    }
                    guard didClaim else { return }
                    timeoutWork.cancel()
                    connection.cancel()
                    continuation.resume(throwing: error)
                case .cancelled:
                    let didClaim = settled.withLock { flag -> Bool in
                        guard !flag else { return false }
                        flag = true
                        return true
                    }
                    guard didClaim else { return }
                    timeoutWork.cancel()
                    continuation.resume(throwing: OscHandlerError.sendFailed("Connection cancelled"))
                default:
                    break
                }
            }
            connection.start(queue: queue)
        }
    }

    private static func sendData(_ data: Data, on connection: NWConnection) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            connection.send(content: data, completion: .contentProcessed { error in
                if let error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: ())
                }
            })
        }
    }

    private static func receiveChunk(from connection: NWConnection, maxBytes: Int, timeoutMs: Int) async throws -> Data? {
        try await withThrowingTaskGroup(of: Data?.self) { group in
            group.addTask {
                try await withCheckedThrowingContinuation { continuation in
                    connection.receive(minimumIncompleteLength: 1, maximumLength: maxBytes) { content, _, isComplete, error in
                        if let error {
                            continuation.resume(throwing: error)
                        } else if let content, !content.isEmpty {
                            continuation.resume(returning: content)
                        } else if isComplete {
                            continuation.resume(returning: nil)
                        } else {
                            continuation.resume(returning: nil)
                        }
                    }
                }
            }
            group.addTask {
                try await Task.sleep(nanoseconds: UInt64(timeoutMs) * 1_000_000)
                throw OscHandlerError.sendFailed("Read timed out")
            }

            let first = try await group.next() ?? nil
            group.cancelAll()
            return first
        }
    }

    private static func readTcpReplies(
        from connection: NWConnection,
        framing: String,
        replyTimeoutMs: Int,
        maxReplies: Int,
        replyIdleMs: Int
    ) async throws -> [DecodedOscMessage] {
        var results: [DecodedOscMessage] = []
        var buffer = Data()

        while results.count < maxReplies {
            let timeout = results.isEmpty ? replyTimeoutMs : replyIdleMs

            if framing == "slip" {
                if let frame = extractSlipFrame(from: &buffer) {
                    if let decoded = decodeOscPacket(frame) {
                        results.append(decoded)
                    }
                    continue
                }
            } else if framing == "length" {
                if let frame = extractLengthPrefixedFrame(from: &buffer) {
                    if let decoded = decodeOscPacket(frame) {
                        results.append(decoded)
                    }
                    continue
                }
            }

            guard let chunk = try? await receiveChunk(from: connection, maxBytes: 4096, timeoutMs: timeout),
                  !chunk.isEmpty
            else {
                break
            }

            if framing == "raw" {
                if let decoded = decodeOscPacket(chunk) {
                    results.append(decoded)
                }
            } else {
                buffer.append(chunk)
            }
        }

        return results
    }

    private static func extractSlipFrame(from buffer: inout Data) -> Data? {
        var frame = Data()
        var started = false
        var idx = buffer.startIndex

        while idx < buffer.endIndex {
            let byte = buffer[idx]
            idx = buffer.index(after: idx)

            if byte == slipEnd {
                if started && !frame.isEmpty {
                    buffer.removeSubrange(buffer.startIndex ..< idx)
                    return frame
                }
                started = true
            } else if byte == slipEsc {
                started = true
                guard idx < buffer.endIndex else {
                    // Wait for escaped byte to arrive
                    return nil
                }
                let next = buffer[idx]
                idx = buffer.index(after: idx)
                if next == slipEscEnd {
                    frame.append(slipEnd)
                } else if next == slipEscEsc {
                    frame.append(slipEsc)
                } else {
                    frame.append(next)
                }
            } else {
                started = true
                frame.append(byte)
            }
        }

        return nil
    }

    private static func extractLengthPrefixedFrame(from buffer: inout Data) -> Data? {
        guard buffer.count >= 4 else { return nil }
        let len = buffer.prefix(4).withUnsafeBytes { raw -> Int in
            let be = raw.loadUnaligned(as: UInt32.self)
            return Int(UInt32(bigEndian: be))
        }
        guard len > 0, len <= 1_048_576 else {
            buffer.removeAll()
            return nil
        }
        guard buffer.count >= 4 + len else { return nil }
        let body = Data(buffer.dropFirst(4).prefix(len))
        buffer.removeFirst(4 + len)
        return body
    }

    // MARK: - Subnet Discovery

    private static func scanSubnets(
        prefixes: [String],
        port: Int,
        timeoutMs: Int,
        probePing: Bool
    ) async -> [DiscoveredConsole] {
        let pingFrame: Data? = probePing
            ? frameTcpPacket(rawPacket: buildOscPacket(address: "/eos/ping", args: [.string("openclaw")]), framing: "slip")
            : nil

        let targets = prefixes.flatMap { prefix in
            (1 ... 254).map { "\(prefix).\($0)" }
        }

        var results: [DiscoveredConsole] = []
        let maxConcurrency = 48

        await withTaskGroup(of: DiscoveredConsole?.self) { group in
            var index = 0
            let initialCount = min(maxConcurrency, targets.count)

            for _ in 0 ..< initialCount {
                let ip = targets[index]
                index += 1
                group.addTask {
                    await probeHost(ip: ip, port: port, timeoutMs: timeoutMs, pingFrame: pingFrame)
                }
            }

            while let result = await group.next() {
                if let console = result {
                    results.append(console)
                }
                if index < targets.count {
                    let nextIp = targets[index]
                    index += 1
                    group.addTask {
                        await probeHost(ip: nextIp, port: port, timeoutMs: timeoutMs, pingFrame: pingFrame)
                    }
                }
            }
        }

        return results
    }

    private static func probeHost(
        ip: String,
        port: Int,
        timeoutMs: Int,
        pingFrame: Data?
    ) async -> DiscoveredConsole? {
        let startNs = DispatchTime.now().uptimeNanoseconds
        do {
            let conn = try await openConnection(host: ip, port: port, useUdp: false, timeoutMs: timeoutMs)
            defer { conn.cancel() }

            let endNs = DispatchTime.now().uptimeNanoseconds
            let latencyMs = max(1, Int(Int64(bitPattern: endNs &- startNs) / 1_000_000))

            var replyMsg: DecodedOscMessage?
            if let pingFrame {
                try await sendData(pingFrame, on: conn)
                let replies = try? await readTcpReplies(
                    from: conn,
                    framing: "slip",
                    replyTimeoutMs: timeoutMs,
                    maxReplies: 1,
                    replyIdleMs: 50
                )
                replyMsg = replies?.first
            }

            return DiscoveredConsole(
                host: ip,
                port: port,
                latencyMs: latencyMs,
                oscVerified: replyMsg != nil,
                reply: replyMsg
            )
        } catch {
            return nil
        }
    }

    private static func detectLocalSubnets() -> [String] {
        var subnets: [String] = []
        var seen = Set<String>()
        var ifaddr: UnsafeMutablePointer<ifaddrs>?

        guard getifaddrs(&ifaddr) == 0, let firstAddr = ifaddr else {
            return []
        }
        defer { freeifaddrs(ifaddr) }

        var ptr: UnsafeMutablePointer<ifaddrs>? = firstAddr
        while let current = ptr {
            let interface = current.pointee
            let flags = Int32(interface.ifa_flags)
            let isUp = (flags & IFF_UP) != 0
            let isLoopback = (flags & IFF_LOOPBACK) != 0

            if isUp && !isLoopback, let addr = interface.ifa_addr, addr.pointee.sa_family == UInt8(AF_INET) {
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
                    let ip = hostname.withUnsafeBytes { rawBuffer -> String in
                        let bytes = rawBuffer.bindMemory(to: UInt8.self)
                        let length = bytes.firstIndex(of: 0) ?? bytes.count
                        return String(decoding: bytes.prefix(length), as: UTF8.self)
                    }
                    if isSiteLocalIPv4(ip) {
                        let parts = ip.split(separator: ".")
                        if parts.count == 4 {
                            let prefix = "\(parts[0]).\(parts[1]).\(parts[2])"
                            if seen.insert(prefix).inserted {
                                subnets.append(prefix)
                            }
                        }
                    }
                }
            }
            ptr = interface.ifa_next
        }

        return subnets
    }

    private static func isSiteLocalIPv4(_ ip: String) -> Bool {
        let parts = ip.split(separator: ".").compactMap { Int($0) }
        guard parts.count == 4 else { return false }
        if parts[0] == 10 { return true }
        if parts[0] == 172 && (16 ... 31).contains(parts[1]) { return true }
        if parts[0] == 192 && parts[1] == 168 { return true }
        return false
    }

    // MARK: - OSC 1.0 Binary Encoding / Decoding & SLIP Framing

    private static func frameTcpPacket(rawPacket: Data, framing: String) -> Data {
        switch framing {
        case "slip":
            return slipEncode(rawPacket)
        case "length":
            var out = Data(capacity: 4 + rawPacket.count)
            var bigLen = UInt32(rawPacket.count).bigEndian
            withUnsafeBytes(of: &bigLen) { out.append(contentsOf: $0) }
            out.append(rawPacket)
            return out
        default:
            return rawPacket
        }
    }

    private static func slipEncode(_ data: Data) -> Data {
        var out = Data(capacity: data.count + 8)
        out.append(slipEnd)
        for byte in data {
            if byte == slipEnd {
                out.append(slipEsc)
                out.append(slipEscEnd)
            } else if byte == slipEsc {
                out.append(slipEsc)
                out.append(slipEscEsc)
            } else {
                out.append(byte)
            }
        }
        out.append(slipEnd)
        return out
    }

    private static func buildOscPacket(address: String, args: [OscValue]) -> Data {
        let addressBytes = oscString(address)
        var typeTag = ","
        var argBytes = Data()

        for arg in args {
            switch arg {
            case let .int(v):
                typeTag.append("i")
                var be = v.bigEndian
                withUnsafeBytes(of: &be) { argBytes.append(contentsOf: $0) }
            case let .float(v):
                typeTag.append("f")
                var be = v.bitPattern.bigEndian
                withUnsafeBytes(of: &be) { argBytes.append(contentsOf: $0) }
            case let .string(v):
                typeTag.append("s")
                argBytes.append(oscString(v))
            case let .bool(v):
                typeTag.append(v ? "T" : "F")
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

    private static func decodeOscPacket(_ data: Data) -> DecodedOscMessage? {
        guard let (address, afterAddress) = readOscString(data, start: 0), address.hasPrefix("/") else {
            return nil
        }
        if afterAddress >= data.count {
            return DecodedOscMessage(address: address, typeTags: ",", args: [])
        }
        guard let (typeTags, argStart) = readOscString(data, start: afterAddress), typeTags.hasPrefix(",") else {
            return DecodedOscMessage(address: address, typeTags: ",", args: [])
        }

        var cursor = argStart
        var args: [OscValue] = []

        for tag in typeTags.dropFirst() {
            switch tag {
            case "i":
                guard cursor + 4 <= data.count else { break }
                let val = data.subdata(in: cursor ..< (cursor + 4)).withUnsafeBytes { raw -> Int32 in
                    Int32(bigEndian: raw.loadUnaligned(as: Int32.self))
                }
                args.append(.int(val))
                cursor += 4
            case "f":
                guard cursor + 4 <= data.count else { break }
                let bits = data.subdata(in: cursor ..< (cursor + 4)).withUnsafeBytes { raw -> UInt32 in
                    UInt32(bigEndian: raw.loadUnaligned(as: UInt32.self))
                }
                args.append(.float(Float(bitPattern: bits)))
                cursor += 4
            case "s":
                guard let (str, nextCursor) = readOscString(data, start: cursor) else { break }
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

    private static func oscString(_ str: String) -> Data {
        var bytes = Data(str.utf8)
        bytes.append(0)
        let pad = (4 - (bytes.count % 4)) % 4
        if pad > 0 {
            bytes.append(contentsOf: [UInt8](repeating: 0, count: pad))
        }
        return bytes
    }

    private static func readOscString(_ data: Data, start: Int) -> (String, Int)? {
        guard start >= 0, start < data.count else { return nil }
        var zeroIdx = start
        while zeroIdx < data.count && data[zeroIdx] != 0 {
            zeroIdx += 1
        }
        guard zeroIdx < data.count else { return nil }
        let strData = data.subdata(in: start ..< zeroIdx)
        guard let text = String(data: strData, encoding: .utf8) else { return nil }
        let rawLen = (zeroIdx - start) + 1
        let pad = (4 - (rawLen % 4)) % 4
        return (text, start + rawLen + pad)
    }

    // MARK: - JSON Parsing Helpers

    private static func parseJsonParamsObject(_ jsonStr: String?) -> [String: Any]? {
        guard let jsonStr,
              let data = jsonStr.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
        else {
            return nil
        }
        return obj
    }

    private static func encodeJsonObject(_ obj: [String: Any]) throws -> String {
        let data = try JSONSerialization.data(withJSONObject: obj, options: [.sortedKeys])
        return String(data: data, encoding: .utf8) ?? "{}"
    }

    private static func stringParam(_ dict: [String: Any], _ key: String) -> String? {
        guard let raw = dict[key] else { return nil }
        let str = "\(raw)".trimmingCharacters(in: .whitespacesAndNewlines)
        return str.isEmpty ? nil : str
    }

    private static func intParam(_ dict: [String: Any], _ key: String) -> Int? {
        if let i = dict[key] as? Int { return i }
        if let n = dict[key] as? NSNumber { return n.intValue }
        if let s = dict[key] as? String { return Int(s.trimmingCharacters(in: .whitespacesAndNewlines)) }
        return nil
    }

    private static func boolParam(_ dict: [String: Any], _ key: String) -> Bool? {
        if let b = dict[key] as? Bool { return b }
        if let n = dict[key] as? NSNumber { return n.boolValue }
        if let s = dict[key] as? String {
            switch s.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() {
            case "true", "1": return true
            case "false", "0": return false
            default: return nil
            }
        }
        return nil
    }

    private static func parseOscArgs(_ array: [Any]?) -> [OscValue] {
        guard let array else { return [] }
        var values: [OscValue] = []
        for item in array {
            if let str = item as? String {
                values.append(.string(str))
            } else if let num = item as? NSNumber {
                if CFGetTypeID(num) == CFBooleanGetTypeID() {
                    values.append(.bool(num.boolValue))
                } else if String(cString: num.objCType) == "f" || String(cString: num.objCType) == "d" {
                    values.append(.float(num.floatValue))
                } else {
                    values.append(.int(num.int32Value))
                }
            }
        }
        return values
    }

    private static func clamp(_ value: Int, min minVal: Int, max maxVal: Int) -> Int {
        Swift.max(minVal, Swift.min(maxVal, value))
    }
}
