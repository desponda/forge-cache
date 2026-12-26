import Foundation

struct PendingConsole {
    let lines: [String]
    let complete: Bool

    init(_ bytes: Data) throws {
        // A bare CR may be the first half of the Linux serial CRLF.
        // Decode only complete lines, even if a partial UTF-8 sequence follows.
        complete = bytes.last == 0x0a
        lines = try bytes.split(separator: 0x0a, omittingEmptySubsequences: false)
            .dropLast()
            .map { row in
                let text = row.last == 0x0d ? row.dropLast() : row
                guard let line = String(bytes: text, encoding: .utf8) else {
                    throw PendingEvidence.Fault.invalid("invalid serial UTF-8")
                }
                return line
            }
    }

    var ended: Bool {
        complete && lines.last == "FORGE_VM_EXIT=0"
    }
}

// A marker may be published only after the corresponding observation.
struct PendingEvidence {
    let phase: String
    let order: String
    let disks: [String]
    private(set) var boots: [String] = []
    private(set) var markers: [String] = []

    enum Fault: Error {
        case invalid(String)
    }

    private static let requests = ["offline", "owner", "voter"]
    private static let confirmations = ["offline-confirmed", "owner-confirmed", "voter-confirmed"]
    private static let requestMarkers = ["offline", "rejoin-owner", "rejoin-voter"]

    private static func header(phase: String, order: String) -> String {
        if order == "pooled" { return "HOST_POOL phase=\(phase)" }
        return "HOST_PENDING phase=\(phase) order=\(order)"
    }

    static func matchFreshDisks(_ text: String, order: String, disks: [String]) throws {
        let rows = text.split(whereSeparator: \.isNewline)
        guard text.hasSuffix("\n"), rows.count == 18,
              rows[0] == header(phase: "fresh", order: order) else {
            throw Fault.invalid("missing completed fresh launcher receipt")
        }
        for (index, disk) in disks.enumerated() {
            let row = rows[1 + index]
            guard row.hasPrefix("HOST_SLOT slot=\(index + 1) boot="), row.hasSuffix(" disk=\(disk)") else {
                throw Fault.invalid("reopen disk differs at slot \(index + 1)")
            }
        }
        let boot = rows[1].split(separator: " ")[2].dropFirst("boot=".count)
        for slot in 1...3 {
            guard rows[14 + slot].hasPrefix("LAN phase=fresh boot=\(boot) slot=\(slot) ") else {
                throw Fault.invalid("missing fresh terminal network receipt")
            }
        }
    }

    private static func context(_ node: Int, _ phase: String) -> (String, String, String) {
        if node <= 6 {
            return ("OWNER", "slot=\(node) phase=\(phase)", "192.0.2.\(4 * node - 2):\(19100 + node)")
        }
        let slot = node - 6
        return ("VOTER", "slot=\(slot) phase=\(phase)", "http://198.51.100.\(slot + 1):\(19200 + slot)")
    }

    private func ready(_ lines: [[String]], _ node: Int) throws -> String? {
        let (label, fields, endpoint) = Self.context(node, phase)
        let prefix = node == 0 ? "CONTROL_READY phase=\(phase) boot=" : "\(label)_READY \(fields) boot="
        let suffix = node == 0 ? "" : " endpoint=\(endpoint)"
        let found = lines[node].filter { $0.hasPrefix(node == 0 ? "CONTROL_READY " : "\(label)_READY ") }
        guard let row = found.first else { return nil }
        guard found.count == 1, row.hasPrefix(prefix), row.hasSuffix(suffix),
              row.utf8.count == prefix.utf8.count + 36 + suffix.utf8.count else {
            throw Fault.invalid("guest \(node + 1) readiness context")
        }
        let boot = String(row.dropFirst(prefix.count).prefix(36))
        guard let uuid = UUID(uuidString: boot), uuid.uuidString.lowercased() == boot,
              boot != "00000000-0000-0000-0000-000000000000" else {
            throw Fault.invalid("guest \(node + 1) boot ID")
        }
        return boot
    }

    private func witness(_ lines: [[String]], _ node: Int, _ event: String) throws -> String? {
        let (label, context, endpoint) = Self.context(node, phase)
        let head = "\(label)_\(event) "
        let found = lines[node].filter { $0.hasPrefix(head) }
        guard let row = found.first else { return nil }
        let prefix = "\(head)\(context) boot=\(boots[node]) endpoint=\(endpoint) pid="
        let suffix = event == "OFFLINE" ? " status=137" : ""
        let fields = row.dropFirst(prefix.count).dropLast(suffix.count).components(separatedBy: " birth=")
        guard found.count == 1, row.hasPrefix(prefix), row.hasSuffix(suffix),
              fields.count == 2, let pid = Int32(fields[0]), pid > 0, String(pid) == fields[0],
              let birth = UInt64(fields[1]), String(birth) == fields[1] else {
            throw Fault.invalid("guest \(node + 1) \(event) witness")
        }
        return row
    }

    private func witnesses(_ lines: [[String]], _ step: Int) throws -> [String?] {
        switch step {
        case 0: return [try witness(lines, 6, "OFFLINE"), try witness(lines, 9, "OFFLINE")]
        case 1: return [try witness(lines, 6, "REJOINED")]
        default: return [try witness(lines, 9, "REJOINED")]
        }
    }

    mutating func advance(
        _ lines: [[String]],
        publish: (String, [String]) throws -> Void
    ) throws {
        precondition(lines.count == 10 && disks.count == 10)
        for (index, rows) in lines.enumerated() {
            let exits = rows.filter { $0.hasPrefix("FORGE_VM_EXIT=") }
            // The controller unmounts after completion. Only the owner
            // and voter roles wait for the host's stop marker.
            let mayExit = if index == 0 {
                boots.first.map {
                    rows.suffix(2).elementsEqual([
                        "CONTROL_COMPLETE phase=\(phase) boot=\($0)", "FORGE_VM_EXIT=0",
                    ])
                } == true
            } else {
                markers.last == "stop"
            }
            guard exits.isEmpty || (exits == ["FORGE_VM_EXIT=0"] &&
                  mayExit) else {
                throw Fault.invalid("premature or failed guest exit")
            }
        }
        if markers.isEmpty {
            guard !lines[0].contains(where: { $0.hasPrefix("CONTROL_COMPLETE ") }) else {
                throw Fault.invalid("controller completed before go")
            }
            let ready = try lines.indices.compactMap { try ready(lines, $0) }
            guard ready.count == 10 else { return }
            guard Set(ready).count == 10 else { throw Fault.invalid("duplicate guest boot ID") }
            boots = ready
            let slots = boots.indices.map { "HOST_SLOT slot=\($0 + 1) boot=\(boots[$0]) disk=\(disks[$0])" }
            try publish("go", [Self.header(phase: phase, order: order)] + slots)
            markers.append("go")
        }

        let requests = lines[0].filter { $0.hasPrefix("QUORUM_GROWTH ") && $0.contains(" fault_request stage=") }
        if phase == "fresh" {
            guard requests.count <= 3, zip(requests, Self.requests).allSatisfy({
                $0.0.hasSuffix(" fault_request stage=\($0.1)")
            }) else { throw Fault.invalid("out-of-order outage request") }

            let offset = markers.count - 1
            if offset < 6 {
                let step = offset / 2
                guard requests.count <= step + 1 else { throw Fault.invalid("premature outage request") }
                if requests.count == step + 1 {
                    let observed = try witnesses(lines, step)
                    if offset % 2 == 0 {
                        guard observed.allSatisfy({ $0 == nil }) else {
                            throw Fault.invalid("role transition before its request marker")
                        }
                        let marker = Self.requestMarkers[step]
                        try publish(marker, [])
                        markers.append(marker)
                    } else {
                        let complete = observed.compactMap { $0 }
                        if complete.count == observed.count {
                            let marker = Self.confirmations[step]
                            try publish(marker, complete.map { "HOST_WITNESS \($0)" })
                            markers.append(marker)
                        }
                    }
                }
            }
        } else if !requests.isEmpty {
            throw Fault.invalid("outage request on reopen")
        }

        let complete = lines[0].filter { $0.hasPrefix("CONTROL_COMPLETE ") }
        if !complete.isEmpty && markers.last != "stop" {
            guard complete == ["CONTROL_COMPLETE phase=\(phase) boot=\(boots[0])"],
                  markers.count == (phase == "fresh" ? 7 : 1) else {
                throw Fault.invalid("controller completed before the expected markers")
            }
            try publish("stop", [])
            markers.append("stop")
        }
    }
}
