import Darwin
import Foundation

struct Failure: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
}

func require(_ condition: Bool, _ message: String) throws {
    if !condition { throw Failure(message) }
}

func systemFailure(_ operation: String) -> Failure {
    Failure("\(operation): \(String(cString: strerror(errno)))")
}

func directory(_ path: URL) throws {
    var info = stat()
    try require(lstat(path.path, &info) == 0 && info.st_mode & S_IFMT == S_IFDIR,
                "expected a real directory at \(path.path)")
}

@discardableResult
func regular(_ path: URL, limit: Int64, executable: Bool = false,
             singleLink: Bool = false) throws -> stat {
    var info = stat()
    try require(lstat(path.path, &info) == 0 && info.st_mode & S_IFMT == S_IFREG
                && info.st_size > 0 && info.st_size <= limit
                && (!singleLink || info.st_nlink == 1)
                && (!executable || info.st_mode & 0o111 != 0),
                "invalid staged file \(path.path)")
    return info
}

func diskID(_ path: URL) throws -> String {
    let info = try regular(path, limit: 8 << 30, singleLink: true)
    return "\(info.st_dev):\(info.st_ino)"
}

func absent(_ path: URL) throws {
    var info = stat()
    try require(lstat(path.path, &info) != 0 && errno == ENOENT,
                "output already exists or is inaccessible: \(path.path)")
}

func publish(_ path: URL, _ bytes: Data = Data()) throws {
    // The guest may read immediately after the filename appears. Publish
    // the complete file in one rename and refuse an existing destination.
    let temporary = path.deletingLastPathComponent().deletingLastPathComponent()
        .appendingPathComponent(".publish-\(UUID())")
    defer { try? FileManager.default.removeItem(at: temporary) }
    try bytes.write(to: temporary, options: .withoutOverwriting)
    guard renamex_np(temporary.path, path.path, UInt32(RENAME_EXCL)) == 0 else {
        throw systemFailure("publish \(path.lastPathComponent)")
    }
}

final class SerialCapture {
    private static let limit = 1 << 20
    let writer: FileHandle
    private let reader: FileHandle
    private let log: FileHandle
    private var pending = Data()
    private var written = 0
    private var writerClosed = false
    private(set) var drained = false
    var partialProtocolLine: Bool {
        pending.starts(with: "DLAB_".utf8) || pending.starts(with: "FORGE_VM_EXIT".utf8)
    }

    init(_ path: URL) throws {
        let fd = open(path.path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0o600)
        guard fd >= 0 else { throw systemFailure("create \(path.path)") }
        log = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
        var ends: [Int32] = [-1, -1]
        guard pipe(&ends) == 0 else { throw systemFailure("serial pipe") }
        reader = FileHandle(fileDescriptor: ends[0], closeOnDealloc: true)
        writer = FileHandle(fileDescriptor: ends[1], closeOnDealloc: true)
        for fd in ends {
            guard fcntl(fd, F_SETFD, FD_CLOEXEC) == 0 else {
                throw systemFailure("serial close-on-exec")
            }
        }
        guard fcntl(ends[0], F_SETFL, O_NONBLOCK) == 0 else {
            throw systemFailure("nonblocking serial reader")
        }
    }

    func closeWriter() throws {
        guard !writerClosed else { return }
        writerClosed = true
        try writer.close()
    }

    func poll(_ consume: (String) throws -> Void) throws {
        guard !drained else { return }
        var buffer = [UInt8](repeating: 0, count: 16 << 10)
        for _ in 0..<4 {
            let count = buffer.withUnsafeMutableBytes {
                Darwin.read(reader.fileDescriptor, $0.baseAddress, $0.count)
            }
            if count < 0 {
                if errno == EINTR { continue }
                if errno == EAGAIN || errno == EWOULDBLOCK { return }
                throw systemFailure("serial read")
            }
            if count == 0 {
                drained = true
                try log.close()
                return
            }
            let data = Data(buffer.prefix(count))
            let available = Self.limit - written
            try log.write(contentsOf: data.prefix(available))
            try require(count <= available, "serial output exceeds 1 MiB")
            written += count
            pending.append(data)
            while let newline = pending.firstIndex(of: 10) {
                var line = pending[..<newline]
                if line.last == 13 { line = line.dropLast() }
                if line.starts(with: "DLAB_".utf8) || line.starts(with: "FORGE_VM_EXIT".utf8) {
                    guard let text = String(data: line, encoding: .utf8) else {
                        throw Failure("invalid UTF-8 in serial protocol")
                    }
                    try consume(text)
                }
                pending.removeSubrange(...newline)
            }
            try require(pending.count <= 64 << 10, "serial line exceeds 64 KiB")
        }
    }
}
