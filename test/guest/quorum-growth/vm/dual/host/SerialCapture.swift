import Foundation
import Darwin

final class SerialCapture {
    static let limit = 1 << 20
    let writer: FileHandle
    private let reader: FileHandle
    private let output: FileHandle
    private let node: Int
    private var buffer = [UInt8](repeating: 0, count: 16 << 10)
    private var written = 0
    private var discard = false
    private var writerClosed = false
    private(set) var drained = false

    init(node: Int, output: FileHandle) throws {
        var ends: [Int32] = [-1, -1]
        guard pipe(&ends) == 0 else { throw systemFailure("node\(node) serial pipe") }
        reader = FileHandle(fileDescriptor: ends[0], closeOnDealloc: true)
        writer = FileHandle(fileDescriptor: ends[1], closeOnDealloc: true)
        self.node = node
        self.output = output
        for fd in ends {
            guard fcntl(fd, F_SETFD, FD_CLOEXEC) == 0 else {
                throw systemFailure("node\(node) serial close-on-exec")
            }
        }
        guard fcntl(ends[0], F_SETFL, O_NONBLOCK) == 0 else {
            throw systemFailure("node\(node) nonblocking serial reader")
        }
    }

    func closeWriter() throws {
        guard !writerClosed else { return }
        writerClosed = true
        try writer.close()
    }

    func poll() throws {
        guard !drained else { return }
        // Yield to other guests and the phase watchdog after at most 256 KiB.
        for _ in 0..<16 {
            let capacity = discard ? buffer.count : min(buffer.count, Self.limit - written + 1)
            let count = buffer.withUnsafeMutableBytes { bytes in
                Darwin.read(reader.fileDescriptor, bytes.baseAddress, capacity)
            }
            if count < 0 {
                switch errno {
                case EINTR: continue
                case EAGAIN, EWOULDBLOCK: return
                default: throw systemFailure("node\(node) serial read")
                }
            }
            if count == 0 {
                drained = true
                try output.close()
                return
            }
            if discard { continue }

            let accepted = min(count, Self.limit - written)
            if accepted != 0 {
                do {
                    try output.write(contentsOf: Data(buffer.prefix(accepted)))
                    written += accepted
                } catch {
                    // A failed file write can have persisted a partial prefix.
                    // Continue draining during teardown without writing again.
                    discard = true
                    throw Failure("node\(node) serial log write: \(error)")
                }
            }
            if accepted != count {
                discard = true
                throw Failure("node\(node) console exceeded its bound")
            }
        }
    }
}
