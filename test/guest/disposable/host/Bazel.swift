// The storage cut and guest shutdown require an exact pair of completed
// builds from the client. The host already checked its boot and phase.
final class BazelEvidence {
    private let phase: Phase
    private var warm = false
    private var outage = false

    init(phase: Phase) { self.phase = phase }

    func observe(_ fields: ArraySlice<Substring>, checked: Bool, routesClosed: Bool) throws {
        let mode: String
        if checked {
            try require(phase == .reopen && routesClosed && !outage, "unexpected down batch")
            mode = "down"
        } else {
            try require(!warm && !routesClosed, "duplicate healthy batch")
            switch phase {
            case .fresh: mode = "seed"
            case .reopen: mode = "warm"
            case .restored: mode = "return"
            case .steady: throw Failure("steady phase is not a Bazel replay")
            }
        }
        let first = checked ? "1,1" : (phase == .fresh ? "2,0" : "0,2")
        let second = checked ? "1,1" : "0,2"
        try require(fields.map(String.init) == ["mode=\(mode)", "first=\(first)", "second=\(second)"],
                    "unexpected Bazel build counts")
        if checked { outage = true } else { warm = true }
    }

    func requireBatch(degraded: Bool) throws {
        try require(degraded ? outage : warm, "missing Bazel trial receipt")
    }
}
