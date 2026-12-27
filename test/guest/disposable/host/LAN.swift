import Darwin
import Foundation

func guestMAC(_ slot: Int) -> [UInt8] { [2, 0x46, 0x43, 0, 1, UInt8(slot)] }

func nicPair() throws -> (guest: FileHandle, bridge: FileHandle) {
    var ends: [Int32] = [-1, -1]
    guard socketpair(AF_UNIX, SOCK_DGRAM, 0, &ends) == 0 else {
        throw systemFailure("create private NIC")
    }
    let guest = FileHandle(fileDescriptor: ends[0], closeOnDealloc: true)
    let bridge = FileHandle(fileDescriptor: ends[1], closeOnDealloc: true)
    for fd in ends {
        guard fcntl(fd, F_SETFD, FD_CLOEXEC) == 0 else {
            throw systemFailure("private NIC close-on-exec")
        }
        var size: Int32 = 512 << 10
        for option in [SO_RCVBUF, SO_SNDBUF] {
            guard setsockopt(fd, SOL_SOCKET, option, &size,
                             socklen_t(MemoryLayout<Int32>.size)) == 0 else {
                throw systemFailure("private NIC buffer")
            }
        }
    }
    return (guest, bridge)
}

final class LAN {
    private let queue = DispatchQueue(label: "disposable-private-lan")
    private let ends: [FileHandle]
    private let macs: [[UInt8]]
    private var sources: [DispatchSourceRead] = []
    private var excluded = Set<Int>()
    private var sent = 0
    private var drops = 0
    private var retries = 0

    init(_ ends: [FileHandle]) {
        self.ends = ends
        macs = ends.indices.map { guestMAC($0 + 1) }
        for (index, end) in ends.enumerated() {
            let descriptor = end.fileDescriptor
            let source = DispatchSource.makeReadSource(fileDescriptor: descriptor, queue: queue)
            source.setCancelHandler { withExtendedLifetime(end) {} }
            source.setEventHandler { [weak self] in self?.forward(index, descriptor) }
            sources.append(source)
        }
        for source in sources { source.activate() }
    }

    deinit { for source in sources { source.cancel() } }

    func exclude(_ index: Int) {
        queue.sync { _ = excluded.insert(index) }
    }

    func counts() -> (sent: Int, drops: Int, retries: Int) {
        queue.sync { (sent, drops, retries) }
    }

    private func forward(_ index: Int, _ fd: Int32) {
        var bytes = [UInt8](repeating: 0, count: 8192)
        for _ in 0..<32 {
            let count = recv(fd, &bytes, bytes.count, MSG_DONTWAIT)
            if count < 0 {
                if [EAGAIN, EWOULDBLOCK, EINTR].contains(errno) { return }
                if !excluded.contains(index) { drops += 1 }
                sources[index].cancel()
                return
            }
            if excluded.contains(index) { continue }
            guard count >= 14 && count < bytes.count,
                  bytes[6..<12].elementsEqual(macs[index]) else {
                drops += 1
                continue
            }
            let multicast = bytes[0] & 1 == 1
            let target = macs.firstIndex { bytes[..<6].elementsEqual($0) }
            guard multicast || target != nil else { drops += 1; continue }
            for peer in ends.indices where peer != index && !excluded.contains(peer)
                && (multicast || target == peer) {
                for attempt in 0...20 {
                    let result = send(ends[peer].fileDescriptor, &bytes, count, MSG_DONTWAIT)
                    if result == count { sent += 1; break }
                    if attempt == 20 || ![EAGAIN, EWOULDBLOCK, ENOBUFS, EINTR].contains(errno) {
                        drops += 1
                        break
                    }
                    retries += 1
                    usleep(50)
                }
            }
        }
    }
}
