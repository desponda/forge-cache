import Darwin
import Foundation

func systemFailure(_ operation: String) -> Failure {
    Failure("\(operation): \(String(cString: strerror(errno)))")
}

func bounded(_ url: URL, _ limit: Int = consoleLimit) throws -> Data {
    let fd = open(url.path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC)
    guard fd >= 0 else { throw systemFailure(url.path) }
    let file = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
    var info = stat()
    guard fstat(fd, &info) == 0, info.st_mode & S_IFMT == S_IFREG, info.st_size <= limit else {
        throw Failure("invalid or oversized file \(url.path)")
    }
    var result = Data()
    while let data = try file.read(upToCount: min(65536, limit + 1 - result.count)), !data.isEmpty {
        result.append(data)
        try require(result.count <= limit, "oversized file \(url.path)")
    }
    return result
}

func lines(_ url: URL, allowPartial: Bool = false) throws -> [String] {
    let data = try bounded(url)
    let console = try PendingConsole(data)
    try require(allowPartial || data.isEmpty || console.complete, "truncated \(url.lastPathComponent)")
    return console.lines
}

func diskID(_ url: URL) throws -> String {
    var info = stat()
    guard lstat(url.path, &info) == 0, info.st_mode & S_IFMT == S_IFREG,
          info.st_size == 768 << 20, info.st_ino > 0, info.st_nlink == 1 else {
        throw Failure("expected independent 768 MiB regular image at \(url.path)")
    }
    return "\(UInt32(bitPattern: info.st_dev)):\(info.st_ino)"
}

let baseMarks = ["peers-ready", "bootstrap-ready", "go"]
let freshMarks = baseMarks + ["arm-a", "@stop-b", "router-b-stopped", "check-a", "resume-a", "a-replaced",
    "offline", "offline-confirmed", "rejoin-owner", "owner-confirmed", "rejoin-voter", "voter-confirmed", "stop"]
let coldMarks = baseMarks + ["stop"]
let diskLossMarks = baseMarks + ["candidate-start", "candidate-ready", "owner4-routes-ready",
    "replace-go", "replace-done", "stop"]

let liveLossMarks = baseMarks + ["@stop-owner4", "owner4-cut", "owner4-routes-closed", "stop"]
