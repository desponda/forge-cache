// Isolated ten-guest outage launcher. Run in one staged phase directory.
import Darwin
import Foundation
import Virtualization

let guestCount = 10
let bound = 64 * 1024
let root = URL(fileURLWithPath: FileManager.default.currentDirectoryPath, isDirectory: true)
func local(_ name: String) -> URL { root.appendingPathComponent(name) }

struct Failure: Error, CustomStringConvertible {
    let description: String
    init(_ message: String) { description = message }
}

func boundedBytes(_ url: URL, limit: Int) throws -> Data {
    let fd = open(url.path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC)
    guard fd >= 0 else { throw Failure("cannot open \(url.lastPathComponent)") }
    let file = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
    var info = stat()
    guard fstat(fd, &info) == 0, info.st_mode & S_IFMT == S_IFREG,
          info.st_size <= limit else {
        throw Failure("invalid or oversized \(url.lastPathComponent)")
    }
    let bytes = try file.read(upToCount: limit + 1) ?? Data()
    guard bytes.count <= limit else {
        throw Failure("oversized \(url.lastPathComponent)")
    }
    return bytes
}

func boundedRead(_ url: URL, limit: Int) throws -> String {
    guard let text = String(data: try boundedBytes(url, limit: limit), encoding: .utf8) else {
        throw Failure("invalid UTF-8 in \(url.lastPathComponent)")
    }
    return text
}

func serial() throws -> [PendingConsole] {
    try (1...guestCount).map { node in
        try PendingConsole(boundedBytes(local("node\(node).log"), limit: bound))
    }
}

func diskID(_ url: URL) throws -> String {
    var info = stat()
    guard lstat(url.path, &info) == 0, info.st_mode & S_IFMT == S_IFREG,
          info.st_size > 0, info.st_ino > 0 else {
        throw Failure("expected a nonempty regular image file")
    }
    return "\(UInt32(bitPattern: info.st_dev)):\(info.st_ino)"
}

// Every guest NIC is paired with a private UNIX datagram socket. A LAN
// connects only its control NIC and three fixed test guest NICs.
final class LAN {
    let queue = DispatchQueue(label: "guest-lan", qos: .userInitiated)
    var sources: [DispatchSourceRead] = []
    var sent: UInt64 = 0
    var dropped: UInt64 = 0
    var retries: UInt64 = 0

    init(group: Int, ports: [Int32]) {
        for (ingress, fd) in ports.enumerated() {
            let source = DispatchSource.makeReadSource(fileDescriptor: fd, queue: queue)
            source.setEventHandler { [self] in
                var frame = [UInt8](repeating: 0, count: 8192)
                for _ in 0..<64 {
                    let length = recv(fd, &frame, frame.count, MSG_DONTWAIT)
                    if length <= 0 {
                        if length == 0 || ![EAGAIN, EWOULDBLOCK, EINTR].contains(errno) {
                            source.cancel()
                        }
                        return
                    }
                    if length < 14 { dropped += 1; continue }
                    let id = Int(frame[4])
                    let target = id == 1 ? 0 : id - group * 3 - 1
                    for i in ports.indices where i != ingress && (frame[0] & 1 == 1 || i == target) {
                        var attempts = 0
                        while true {
                            if send(ports[i], &frame, length, MSG_DONTWAIT) == length {
                                sent += 1
                                break
                            }
                            guard [EAGAIN, EWOULDBLOCK, ENOBUFS].contains(errno), attempts < 20 else {
                                dropped += 1
                                break
                            }
                            attempts += 1
                            retries += 1
                            usleep(50)
                        }
                    }
                }
            }
            sources.append(source)
            source.resume()
        }
    }
}

final class Launcher: NSObject, VZVirtualMachineDelegate {
    let networks: [LAN]
    let diskURLs: [URL]
    var guests: [VZVirtualMachine] = []
    var stopped = Set<ObjectIdentifier>()
    var controlStopDeadline: DispatchTime?
    var serialDeadline: DispatchTime?
    var evidence: PendingEvidence
    var failing = false

    init(phase: String, order: String, disks: [URL], ids: [String], networks: [LAN]) {
        diskURLs = disks
        self.networks = networks
        evidence = PendingEvidence(phase: phase, order: order, disks: ids)
    }

    func fail(_ error: Error, status: Int32 = 1) {
        guard !failing else { return }
        failing = true
        FileHandle.standardError.write(Data("pending launcher: \(error)\n".utf8))
        for vm in guests where vm.canStop { vm.stop { _ in } }
        DispatchQueue.main.asyncAfter(deadline: .now() + 5) { exit(status) }
    }

    func virtualMachine(_ vm: VZVirtualMachine, didStopWithError error: Error) { fail(error) }

    func guestDidStop(_ vm: VZVirtualMachine) {
        guard !failing else { return }
        if evidence.markers.last != "stop" {
            guard vm === guests.first else {
                fail(Failure("owner or voter stopped before the stop marker"))
                return
            }
            controlStopDeadline = .now() + 2
        }
        stopped.insert(ObjectIdentifier(vm))
        if stopped.count == guestCount && serialDeadline == nil {
            // Delegate notification and delivery to the serial file are
            // separate. Use the normal bounded monitor to drain the tail.
            serialDeadline = .now() + 2
        }
    }

    private func finish() throws -> Never {
        guard try diskURLs.map(diskID) == evidence.disks else {
            throw Failure("disk image changed after attachment")
        }
        for (i, lan) in networks.enumerated() {
            lan.queue.sync {
                print("LAN phase=\(evidence.phase) boot=\(evidence.boots[0]) slot=\(i + 1) sent=\(lan.sent) dropped=\(lan.dropped) retries=\(lan.retries)")
            }
        }
        exit(0)
    }

    func monitor() {
        guard !failing else { return }
        do {
            let consoles = try serial()
            try evidence.advance(consoles.map(\.lines)) { marker, receipts in
                for row in receipts { print(row) }
                // Flush the observations before signalling the waiting guest.
                fflush(stdout)
                try Data().write(to: local("bin/\(marker)"), options: [.withoutOverwriting])
            }
            if let deadline = serialDeadline {
                if consoles.allSatisfy(\.ended) { try finish() }
                guard DispatchTime.now() < deadline else {
                    throw Failure("terminal serial receipt deadline")
                }
            }
            if let deadline = controlStopDeadline, evidence.markers.last != "stop",
               DispatchTime.now() >= deadline {
                throw Failure("controller stopped without matching completion")
            }
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.1, execute: monitor)
        } catch { fail(error) }
    }
}

func configure() throws -> Launcher {
    let phaseRow = try boundedRead(local("bin/settings"), limit: 7)
    guard CommandLine.arguments.dropFirst().elementsEqual(["3"]),
          ["fresh\n", "reopen\n"].contains(phaseRow),
          try boundedRead(local("bin/outage-mode"), limit: 0).isEmpty else {
        throw Failure("expected ./scale 3 with combined outage settings")
    }
    let phase = String(phaseRow.dropLast())
    let order: String
    var mode = stat()
    if lstat(local("bin/pooled-mode").path, &mode) == 0 {
        guard try boundedRead(local("bin/pooled-mode"), limit: 0).isEmpty else {
            throw Failure("expected an empty pooled mode marker")
        }
        for name in ["pending-order", "traffic-plan"] {
            guard lstat(local("bin/\(name)").path, &mode) != 0, errno == ENOENT else {
                throw Failure("pooled mode conflicts with \(name)")
            }
        }
        order = "pooled"
    } else {
        guard errno == ENOENT else { throw Failure("cannot inspect pooled mode marker") }
        let orderRow = try boundedRead(local("bin/pending-order"), limit: 19)
        guard ["guest-batch-first\n", "guest-stream-first\n"].contains(orderRow) else {
            throw Failure("expected pending loss settings")
        }
        order = String(orderRow.dropLast())
    }
    for marker in ["go", "stop", "offline", "offline-confirmed", "rejoin-owner",
                   "owner-confirmed", "rejoin-voter", "voter-confirmed"] {
        var info = stat()
        guard lstat(local("bin/\(marker)").path, &info) != 0, errno == ENOENT else {
            throw Failure("stale or inaccessible marker \(marker)")
        }
    }
    for node in 1...guestCount {
        guard try boundedRead(local("node\(node).log"), limit: 0).isEmpty else {
            throw Failure("serial logs must be empty")
        }
    }
    let disks = (1...guestCount).map { local("images/node\($0)/disk.img").resolvingSymlinksInPath() }
    let ids = try disks.map(diskID)
    guard Set(ids).count == guestCount else { throw Failure("disk image appears in multiple slots") }
    if phase == "reopen" {
        let fresh = root.deletingLastPathComponent().appendingPathComponent("fresh/host.log")
        try PendingEvidence.matchFreshDisks(try boundedRead(fresh, limit: bound), order: order, disks: ids)
    }

    let groups = 3
    var links: [[Int32]] = []
    for _ in 0..<(groups * 4) {
        var pair: [Int32] = [-1, -1]
        guard socketpair(AF_UNIX, SOCK_DGRAM, 0, &pair) == 0 else { throw Failure("socketpair") }
        for fd in pair {
            var size: Int32 = 512 * 1024
            _ = setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &size, socklen_t(MemoryLayout<Int32>.size))
            _ = setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &size, socklen_t(MemoryLayout<Int32>.size))
        }
        links.append(pair)
    }
    let lans = (0..<groups).map { group in
        LAN(group: group, ports: (0..<4).map { links[4 * group + $0][1] })
    }
    let launcher = Launcher(phase: phase, order: order, disks: disks, ids: ids, networks: lans)
    for id in 1...guestCount {
        let config = VZVirtualMachineConfiguration()
        config.cpuCount = id == 1 ? 3 : 1
        config.memorySize = id == 1 ? 1536 << 20 : max(640 << 20, VZVirtualMachineConfiguration.minimumAllowedMemorySize)
        let loader = VZLinuxBootLoader(kernelURL: local("Image"))
        loader.initialRamdiskURL = local("initrd")
        loader.commandLine = "console=hvc0 quiet rdinit=/forge-init panic=0 forgeid=\(id) forgegroups=\(groups)"
        config.bootLoader = loader
        config.entropyDevices = [VZVirtioEntropyDeviceConfiguration()]
        let fs = VZVirtioFileSystemDeviceConfiguration(tag: "tests")
        fs.share = VZSingleDirectoryShare(directory: VZSharedDirectory(url: local("bin"), readOnly: true))
        config.directorySharingDevices = [fs]
        let serial = VZVirtioConsoleDeviceSerialPortConfiguration()
        serial.attachment = VZFileHandleSerialPortAttachment(
            fileHandleForReading: nil, fileHandleForWriting: try FileHandle(forWritingTo: local("node\(id).log"))
        )
        config.serialPorts = [serial]
        config.networkDevices = (id == 1 ? Array(0..<groups) : [id - 2]).map { i in
            let nic = VZVirtioNetworkDeviceConfiguration()
            nic.macAddress = VZMACAddress(string: String(format: "02:46:43:00:%02x:%02x", id, i))!
            let link = id == 1 ? i * 4 : i / 3 * 4 + 1 + i % 3
            nic.attachment = VZFileHandleNetworkDeviceAttachment(
                fileHandle: FileHandle(fileDescriptor: links[link][0], closeOnDealloc: true)
            )
            return nic
        }
        let attachment = try VZDiskImageStorageDeviceAttachment(
            url: disks[id - 1], readOnly: false, cachingMode: .uncached, synchronizationMode: .full
        )
        guard try diskID(attachment.url) == ids[id - 1] else { throw Failure("image changed while attaching") }
        config.storageDevices = [VZVirtioBlockDeviceConfiguration(attachment: attachment)]
        try config.validate()
        let vm = VZVirtualMachine(configuration: config)
        vm.delegate = launcher
        launcher.guests.append(vm)
    }
    return launcher
}

do {
    let launcher = try configure()
    for vm in launcher.guests {
        vm.start { result in
            if case .failure(let error) = result { launcher.fail(error) }
        }
    }
    DispatchQueue.main.asyncAfter(deadline: .now() + 310) { launcher.fail(Failure("VM timeout"), status: 124) }
    launcher.monitor()
    dispatchMain()
} catch {
    FileHandle.standardError.write(Data("pending launcher: \(error)\n".utf8))
    exit(1)
}
