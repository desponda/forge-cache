import Darwin
import Foundation
import Virtualization

struct Failure: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
}

func systemFailure(_ operation: String) -> Failure {
    Failure("\(operation): \(String(cString: strerror(errno)))")
}

final class PreflightVM: NSObject, VZVirtualMachineDelegate {
    private var vm: VZVirtualMachine?
    private let capture: SerialCapture
    private let poller = DispatchSource.makeTimerSource(queue: .main)
    private let deadline: DispatchTime = .now() + 145
    private var drainDeadline: DispatchTime?
    private var status: Int32 = 0

    init(root: URL) throws {
        let config = VZVirtualMachineConfiguration()
        config.cpuCount = 3
        config.memorySize = 2048 << 20
        let loader = VZLinuxBootLoader(kernelURL: root.appendingPathComponent("Image"))
        loader.initialRamdiskURL = root.appendingPathComponent("initrd")
        loader.commandLine = "console=hvc0 quiet rdinit=/forge-init panic=0 forgeid=1 forgegroups=4"
        config.bootLoader = loader
        config.entropyDevices = [VZVirtioEntropyDeviceConfiguration()]
        config.networkDevices = []

        let filesystem = VZVirtioFileSystemDeviceConfiguration(tag: "tests")
        filesystem.share = VZSingleDirectoryShare(
            directory: VZSharedDirectory(url: root.appendingPathComponent("bin"), readOnly: true)
        )
        config.directorySharingDevices = [filesystem]

        let log = root.appendingPathComponent("serial.log")
        let fd = open(log.path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0o600)
        guard fd >= 0 else { throw systemFailure("create serial log") }
        capture = try SerialCapture(node: 1, output: FileHandle(fileDescriptor: fd, closeOnDealloc: true))
        let serial = VZVirtioConsoleDeviceSerialPortConfiguration()
        serial.attachment = VZFileHandleSerialPortAttachment(fileHandleForReading: nil, fileHandleForWriting: capture.writer)
        config.serialPorts = [serial]

        let image = root.appendingPathComponent("disk.img")
        var info = stat()
        guard lstat(image.path, &info) == 0, info.st_mode & S_IFMT == S_IFREG,
              info.st_nlink == 1, info.st_size == 768 << 20 else {
            throw Failure("expected the independent 768 MiB controller clone")
        }
        let attachment = try VZDiskImageStorageDeviceAttachment(url: image, readOnly: false,
                                                               cachingMode: .uncached, synchronizationMode: .full)
        config.storageDevices = [VZVirtioBlockDeviceConfiguration(attachment: attachment)]
        try config.validate()
        vm = VZVirtualMachine(configuration: config)
        super.init()
        vm?.delegate = self
    }

    func run() {
        poller.setEventHandler { self.poll() }
        poller.schedule(deadline: .now(), repeating: .milliseconds(30))
        poller.resume()
        vm?.start { result in
            if case .failure(let error) = result { self.fail(error) }
        }
    }

    func guestDidStop(_ virtualMachine: VZVirtualMachine) {
        DispatchQueue.main.async { self.detach() }
    }

    func virtualMachine(_ virtualMachine: VZVirtualMachine, didStopWithError error: Error) {
        fail(error)
    }

    private func detach() {
        guard drainDeadline == nil else { return }
        vm = nil
        drainDeadline = .now() + 4
        do { try capture.closeWriter() }
        catch { fail(error) }
    }

    private func fail(_ error: Error, code: Int32 = 1) {
        guard status == 0 else { return }
        status = code
        FileHandle.standardError.write(Data("controller preflight: \(error)\n".utf8))
        if let vm, vm.canStop {
            vm.stop { _ in self.detach() }
        } else {
            detach()
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 5) { exit(code) }
    }

    private func poll() {
        do {
            try capture.poll()
            if let drainDeadline {
                if capture.drained { exit(status) }
                if DispatchTime.now() >= drainDeadline { exit(status == 0 ? 1 : status) }
            } else if DispatchTime.now() >= deadline {
                fail(Failure("controller deadline expired"), code: 124)
            }
        } catch { fail(error) }
    }
}

@main
struct Main {
    static func main() {
        do {
            guard CommandLine.arguments.count == 2 else { throw Failure("usage: preflight-vm STAGE") }
            let root = URL(fileURLWithPath: CommandLine.arguments[1], isDirectory: true)
            let runner = try PreflightVM(root: root)
            runner.run()
            dispatchMain()
        } catch {
            FileHandle.standardError.write(Data("controller preflight: \(error)\n".utf8))
            exit(1)
        }
    }
}
