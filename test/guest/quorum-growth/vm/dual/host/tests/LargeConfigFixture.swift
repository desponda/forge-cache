// From the repository root. Build only the offline host verifier fixture.
// host=test/guest/quorum-growth/vm/dual/host
// scratch=$(mktemp -d)
// xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
//   -module-cache-path "$scratch/cache" "$host/"{LargeConfig,Evidence,Verify,Files}.swift \
//   "$host/../../host/PendingEvidence.swift" "$host/tests/LargeConfigFixture.swift" -o "$scratch/large-config"
// "$scratch/large-config"

import CryptoKit
import Foundation

// Fixed wire vectors synthesized independently with packed little-endian
// fields and a full sort of the 65,536 ranked buckets.
private let bootstrap = Data(base64Encoded: """
Zm9yZ2UtY2F0YWxvZy1jb25maWctMkwAWwAAAAAAAAABAAAAAAAAAAkAAAAAAAAAAUsHAAAAAAAAAAJLCAAAAAAAAAADSwGd
SgEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBnkoCAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAp9KAwMD
AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwPC5e7013UI2SBJ53rUor2Y85H2EUx/ZNRd/5y3CHJD2w==
""", options: .ignoreUnknownCharacters)!

private let pending = Data(base64Encoded: """
Zm9yZ2UtY2F0YWxvZy1yb3V0ZXMtdjEAiHiH/g7SHSLQf+QKofiHB173GD7s3PZXGNLDHnKK++uZAAIBAAAAAAAAAABmb3Jn
ZS1tZW1iZXJzLXYxAAEAAAAAAAAAAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQECAgICAgICAgICAgICAgICAgIC
AgICAgICAgICAgICAgMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDuU74f38Zw1+Co2DKmaE2C9FIfftN1X2dnbVy
ErYDS79mb3JnZS1tZW1iZXJzLXYyAAIAAAAAAAAAAaBKoUqiSgEAAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEC
AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDBAQEBAQEBAQE
BAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQYGBgYGBgYGBgYGBgYGBgYG
BgYGBgYGBgYGBgYGBgYGtzhMNqXnjYgyNGxWScfaHaYxqQRairEpYHPFOJd3QuXGQbaHIgZO7g80KV4jF6bJrV2YNBlSSzNC
UZQL5kB7WA==
""", options: .ignoreUnknownCharacters)!

private let active = Data(base64Encoded: """
Zm9yZ2UtY2F0YWxvZy1yb3V0ZXMtdjEAiHiH/g7SHSLQf+QKofiHB173GD7s3PZXGNLDHnKK++sCAQAAAAAAAAAAAABmb3Jn
ZS1tZW1iZXJzLXYyAAIAAAAAAAAAAaBKoUqiSgEAAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQECAgICAgICAgIC
AgICAgICAgICAgICAgICAgICAgICAgMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDBAQEBAQEBAQEBAQEBAQEBAQE
BAQEBAQEBAQEBAQEBAQFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQYGBgYGBgYGBgYGBgYGBgYGBgYGBgYGBgYG
BgYGBgYGtzhMNqXnjYgyNGxWScfaHaYxqQRairEpYHPFOJd3QuWkNv9jY47S/6u25wCtbd5tSxeoKIoaThSSm/r4T67Q4g==
""", options: .ignoreUnknownCharacters)!

private let different = Data(base64Encoded: """
Zm9yZ2UtY2F0YWxvZy1yb3V0ZXMtdjEAiHiH/g7SHSLQf+QKofiHB173GD7s3PZXGNLDHnKK++sCAQAAAAAAAAAAAABmb3Jn
ZS1tZW1iZXJzLXYyAAIAAAAAAAAAAaBKoUqiSgEAAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQECAgICAgICAgIC
AgICAgICAgICAgICAgICAgICAgICAgMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDBAQEBAQEBAQEBAQEBAQEBAQE
BAQEBAQEBAQEBAQEBAQFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcH
BwcHBwcHGJqePTiVB+UAyIrn5eQYYknMzzO72Hts1zlAYsnDZ1kwHQM3ODVT8bUZ0SKyvVpTCBtgLW54p3pvnj00g05TbQ==
""", options: .ignoreUnknownCharacters)!

private func receipt(_ stage: String, _ label: String, _ data: Data, _ revision: Int) -> [String] {
    ["\(label) revision=\(revision) sha=\(sha(data))",
     "DUAL_LARGE_CONFIG phase=\(stage) revision=\(revision) data=\(data.base64EncodedString())"]
}

private func refuses(_ reason: String, _ run: () throws -> Void) throws {
    do { try run() }
    catch {
        try require(String(describing: error).contains(reason), "expected \(reason), got \(error)")
        return
    }
    throw Failure("accepted invalid CONFIG fixture: \(reason)")
}

// Keep the outer checksum valid so corruption reaches the nested checks.
private func reseal(_ record: Data) -> Data {
    let body = record.dropLast(32)
    return body + Data(SHA256.hash(data: body))
}

@main
private enum LargeConfigTests {
    static func main() throws {
        let prepared = receipt("prepared", "DUAL_PENDING", pending, 9)
        let committed = receipt("committed", "DUAL_COMMITTED", active, 17)
        let cold = receipt("cold", "DUAL_COLD", active, 17)
        let pins = (1...6).map { String(repeating: "0\($0)", count: 32) }
        for (stage, rows, revision, bytes) in [
            ("prepared", prepared + committed, 9, pending),
            ("committed", prepared + committed, 17, active),
            ("cold", cold, 17, active)
        ] {
            let result = try verifyLargeConfig(["DUAL_CONTROL_OTHER"] + rows, stage: stage, bootstrap: bootstrap)
            try require(result.pins == pins && result.revision == revision && result.bytes == bytes,
                        "wrong decoded \(stage) CONFIG")
        }
        try refuses("duplicate large CONFIG evidence") {
            _ = try verifyLargeConfig(prepared + [prepared[1]], stage: "prepared", bootstrap: bootstrap)
        }
        try refuses("revision or digest") {
            _ = try verifyLargeConfig([committed[0], cold[1], cold[0]], stage: "cold", bootstrap: bootstrap)
        }
        try refuses("revision or digest") {
            _ = try verifyLargeConfig([committed[0].replacingOccurrences(of: "revision=17", with: "revision=18"),
                                       committed[1]], stage: "committed", bootstrap: bootstrap)
        }
        try refuses("did not advance") {
            _ = try verifyLargeConfig(prepared + receipt("committed", "DUAL_COMMITTED", active, 9),
                                      stage: "committed", bootstrap: bootstrap)
        }
        try refuses("prepared successor") {
            _ = try verifyLargeConfig(prepared + receipt("committed", "DUAL_COMMITTED", different, 17),
                                      stage: "committed", bootstrap: bootstrap)
        }
        var damagedBootstrap = bootstrap
        damagedBootstrap[73] ^= 1
        try refuses("bootstrap envelope") {
            _ = try verifyLargeConfig(prepared, stage: "prepared", bootstrap: damagedBootstrap)
        }
        var swappedBootstrap = bootstrap
        swappedBootstrap.replaceSubrange(73..<105, with: bootstrap[107..<139])
        swappedBootstrap.replaceSubrange(107..<139, with: bootstrap[73..<105])
        try refuses("route envelope") {
            _ = try verifyLargeConfig(cold, stage: "cold", bootstrap: reseal(swappedBootstrap))
        }
        var wrongVoterPort = bootstrap
        wrongVoterPort[48] ^= 1
        try refuses("voter roster") {
            _ = try verifyLargeConfig(cold, stage: "cold", bootstrap: reseal(wrongVoterPort))
        }

        var swappedOwners = pending
        swappedOwners.replaceSubrange(255..<287, with: pending[287..<319])
        swappedOwners.replaceSubrange(287..<319, with: pending[255..<287])
        try refuses("successor owner pins") {
            let rows = receipt("prepared", "DUAL_PENDING", reseal(swappedOwners), 9)
            _ = try verifyLargeConfig(rows, stage: "prepared", bootstrap: bootstrap)
        }

        for (offset, replacement, reason): (Int, UInt8, String) in [
            (85, 3, "successor generation"),   // generation 2 -> 3
            (100, 2, "ports or weight"),       // destination weight 1 -> 2
            (198, 7, "membership map seal"),   // first byte of the fourth owner pin
            (325, 0, "membership map seal")    // final byte of the nested seal
        ] {
            var changed = active
            try require(changed[offset] != replacement, "mutation did not change the vector")
            changed[offset] = replacement
            try refuses(reason) {
                let rows = receipt("cold", "DUAL_COLD", reseal(changed), 17)
                _ = try verifyLargeConfig(rows, stage: "cold", bootstrap: bootstrap)
            }
        }
        try refuses("invalid or duplicate large CONFIG evidence") {
            let rows = receipt("cold", "DUAL_COLD", active, 17)
            _ = try verifyLargeConfig([rows[0], rows[1].replacingOccurrences(of: "revision=17", with: "revision=017")],
                                      stage: "cold", bootstrap: bootstrap)
        }
        let truncated = Data(active.dropLast())
        try refuses("invalid or duplicate large CONFIG evidence") {
            _ = try verifyLargeConfig(receipt("cold", "DUAL_COLD", truncated, 17),
                                      stage: "cold", bootstrap: bootstrap)
        }
        print("large CONFIG fixture passed")
    }
}
