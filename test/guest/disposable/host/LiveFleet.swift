import CryptoKit
import Foundation

// Independent oracle for the exact 2 -> 3 -> 4 sequence. The v2 head
// includes every serving width, even though the receipt shows only the roster.
struct LiveRoster {
    let layout: String
    let fleet: String
    let roots: [String]
    let owners: [String]
    let heads: [String]
    var leader: Int { roots[0] < roots[1] ? 0 : 1 }

    static let zero = String(repeating: "0", count: 64)
    static func digest(_ data: Data) -> String {
        SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
    }
    static func digest(_ text: String) -> String { digest(Data(text.utf8)) }
    static func seal(_ body: String) -> String { body + "sha256 \(digest(body))\n" }

    init(cas: [String], actions: [String], roots: [String]) {
        self.roots = roots
        owners = zip([19101, 19102, 19103, 19104], cas).map { "\($0)=\($1)" }
        let action = "19201=\(actions[0]),19202=\(actions[1])"
        let map = Self.seal("forge-disposable-layout-v1\ncas \(owners.prefix(2).joined(separator: ","))\nactions \(action)\n")
        layout = Self.digest(map)
        var domain = Data("forge-disposable-rolling-root-v1\n".utf8)
        domain.append(contentsOf: SHA256.hash(data: Data(map.utf8)))
        let sorted = roots.sorted().joined(separator: ",")
        fleet = Self.digest(Self.seal("forge-disposable-live-fleet-v1\nbase \(Self.digest(domain))\nroots \(sorted)\n"))
        var chain = [Self.zero]
        for generation in 0...2 {
            let history = generation == 2 ? "widths 2 3 4\n" : ""
            let version = generation == 2 ? 2 : 1
            let operation = generation == 0 ? "initial" : "append"
            let members = owners.prefix(generation + 2).joined(separator: ",")
            chain.append(Self.digest("forge-disposable-roster-v\(version)\n\(layout) \(fleet) \(generation) \(chain.last!)\n\(operation)\n\(history)\(members)\n"))
        }
        heads = chain
    }

    func receipt(_ g: Int, _ state: String, _ edge: Int) -> String {
        let cas = owners.prefix(g + 2).map { "\"\($0)\"" }.joined(separator: ",")
        return "{\"base_sha256\":\"\(layout)\",\"cas\":[\(cas)],\"change\":\"\(g == 0 ? "initial" : "append")\","
            + "\"fleet_sha256\":\"\(fleet)\",\"generation\":\(g),\"head_sha256\":\"\(heads[g + 1])\","
            + "\"parent_sha256\":\"\(heads[g])\",\"phase\":\"\(state)\",\"proposal_root\":\"\(roots[leader])\","
            + "\"replaced_slot\":null,\"root_id\":\"\(roots[edge])\"}"
    }
}

// Track the rollout separately from VM supervision. Data markers are
// transferred exactly once and contain the original participant's receipt.
final class LiveProgress {
    typealias Mark = (String, Data) throws -> Void
    let phase: Phase
    var roster: LiveRoster?
    private(set) var generation: Int
    private(set) var batches: [String] = []
    private var prepared = Set<Int>()
    private var active = Set<Int>()
    private var verified = Set<Int>()
    private var rolling = false

    init(_ phase: Phase) {
        self.phase = phase
        generation = phase == .steady ? 2 : 0
    }

    var complete: Bool {
        if phase == .restored { return generation == 2 && verified.count == 2 && batches == ["return", "middle", "grown", "carry"] }
        if phase == .steady { return batches == ["steady", "middle-steady"] }
        return batches == (phase == .fresh ? ["seed"] : ["warm", "down"])
    }

    func begin(_ next: Int, _ mark: Mark) throws {
        try require(phase == .restored && verified.count == 2 && next == generation + 1
                    && (1...2).contains(next), "invalid live preparation boundary")
        try mark("prepare-\(next)", Data())
        rolling = true
        generation = next
        prepared.removeAll()
        active.removeAll()
        verified.removeAll()
    }

    func observe(_ fields: [String], edge: Int, mark: Mark) throws {
        guard let roster, (0...1).contains(edge), fields.first == "generation=\(generation)" else {
            throw Failure("unexpected growth generation or edge")
        }
        if fields.count == 1 {
            try require(active.count == 2 && verified.insert(edge).inserted, "invalid rolling verification")
            if verified.count == 2 {
                try mark("verified-\(generation)", Data())
                if rolling && generation == 1 { try begin(2, mark) }
            }
            return
        }
        guard fields.count == 3 else { throw Failure("invalid rolling receipt fields") }
        let state = fields[1] == "state=prepared" ? "prepared" : "active"
        try require(fields[1] == "state=\(state)" && fields[2] == "json=\(roster.receipt(generation, state, edge))",
                    "noncanonical or foreign rolling receipt")
        if state == "prepared" {
            try require(rolling && active.isEmpty && !prepared.contains(edge)
                        && (edge == roster.leader || prepared.contains(roster.leader)), "unexpected rolling prepare")
            prepared.insert(edge)
        } else {
            let gate = generation == 1 ? "middle" : "carry"
            try require(!active.contains(edge) && (!rolling || (prepared.count == 2
                        && (edge == 0 || (active.contains(0) && batches.contains(gate))))),
                        "early or duplicate activation")
            active.insert(edge)
        }
        try mark("\(state)-\(generation)-\(edge + 1)", Data((fields[2].dropFirst(5) + "\n").utf8))
        if rolling && state == "active" && edge == 0 {
            try mark("mixed-\(generation)", Data())
        }
    }

    func build(_ fields: [String], routesClosed: Bool, mark: Mark) throws {
        let expected: [String]
        switch phase {
        case .fresh: expected = ["seed"]
        case .reopen: expected = ["warm", "down"]
        case .restored: expected = ["return", "middle", "grown", "carry"]
        case .steady: expected = ["steady", "middle-steady"]
        }
        guard batches.count < expected.count else { throw Failure("extra Bazel batch") }
        let mode = expected[batches.count]
        let counts: [String]
        switch mode {
        case "seed": counts = ["first=2,0", "second=0,2"]
        case "down": counts = ["first=1,1", "second=1,1"]
        case "middle": counts = ["first=1,0", "second=0,1"]
        case "carry", "middle-steady": counts = ["first=0,1", "second=0,1"]
        default: counts = ["first=0,2", "second=0,2"]
        }
        try require(fields.count == 4 && Array(fields.prefix(3)) == ["mode=\(mode)"] + counts,
                    "incorrect live Bazel counts or mode")
        if mode == "down" {
            let values = fields[3].dropFirst(8).split(separator: ",")
            try require(routesClosed && fields[3].hasPrefix("refused=") && values.count == 2
                        && values.allSatisfy { v in Int(v).map { (1...99).contains($0) && String($0) == v } ?? false },
                        "missing stopped-shard refusal evidence")
        } else {
            try require(fields[3] == "refused=0,0" && !routesClosed, "unexpected upload refusal")
        }
        if mode == "middle" || mode == "grown" || mode == "carry" {
            try require(active == [0] && generation == (mode == "middle" ? 1 : 2),
                        "Bazel batch outside the staggered activation window")
        } else {
            try require(verified.count == 2, "Bazel batch before both roots verified")
        }
        batches.append(mode)
        if mode == "middle" || mode == "carry" {
            try mark("finish-\(generation)", Data())
        }
    }
}

func testLiveProgress() throws {
    try testLiveInventory()
    let pins = (1...8).map { String(repeating: String($0), count: 64) }
    let roster = LiveRoster(cas: Array(pins[0...3]), actions: Array(pins[4...5]), roots: [pins[7], pins[6]])
    let progress = LiveProgress(.restored)
    progress.roster = roster
    let noWrite: LiveProgress.Mark = { _, _ in }
    func receipt(_ generation: Int, _ state: String, _ edge: Int) -> [String] {
        ["generation=\(generation)", "state=\(state)", "json=\(roster.receipt(generation, state, edge))"]
    }
    func rejects(_ action: () throws -> Void) throws {
        do { try action() } catch { return }
        throw Failure("malformed or prematurely published growth evidence passed")
    }
    try rejects { try progress.begin(1, noWrite) }
    for edge in 0...1 { try progress.observe(receipt(0, "active", edge), edge: edge, mark: noWrite) }
    for edge in 0...1 { try progress.observe(["generation=0"], edge: edge, mark: noWrite) }
    try progress.build(["mode=return", "first=0,2", "second=0,2", "refused=0,0"], routesClosed: false, mark: noWrite)
    try progress.begin(1, noWrite)
    try rejects { try progress.observe(receipt(1, "prepared", 0), edge: 0, mark: noWrite) }
    try rejects { try progress.observe(receipt(1, "prepared", 0), edge: 1, mark: noWrite) }
    try progress.observe(receipt(1, "prepared", 1), edge: 1, mark: noWrite)
    try progress.observe(receipt(1, "prepared", 0), edge: 0, mark: noWrite)
    try progress.observe(receipt(1, "active", 0), edge: 0, mark: noWrite)
    try rejects { try progress.observe(receipt(1, "active", 1), edge: 1, mark: noWrite) }
    try rejects { try progress.build(["mode=middle", "first=0,1", "second=0,1", "refused=0,0"], routesClosed: false, mark: noWrite) }
    try progress.build(["mode=middle", "first=1,0", "second=0,1", "refused=0,0"], routesClosed: false, mark: noWrite)
    try progress.observe(receipt(1, "active", 1), edge: 1, mark: noWrite)
    try rejects { try progress.build(["mode=carry", "first=0,1", "second=0,1", "refused=0,0"], routesClosed: false, mark: noWrite) }
}
