import Foundation

/// One invocation owns both pipes. A descendant retaining a pipe must not prevent cancellation.
final class ProcessInvocation: @unchecked Sendable {
    private let lock = NSLock()
    private let process = Process()
    private var continuation: CheckedContinuation<ProcessOutput, Error>?
    private var stopped: ControlClientError?
    private var timer: DispatchWorkItem?
    private var readers: [DispatchSourceRead] = []
    private var buffers = [Data(), Data()]
    private var eof = 0
    private var exitCode: Int32?

    func start(_ binary: String, _ arguments: [String], _ environment: [String: String],
               _ seconds: TimeInterval, _ callback: CheckedContinuation<ProcessOutput, Error>) {
        lock.lock()
        defer { lock.unlock() }
        if let stopped {
            callback.resume(throwing: stopped)
            return
        }
        continuation = callback
        let pipes = [Pipe(), Pipe()]
        process.executableURL = URL(fileURLWithPath: binary)
        process.arguments = arguments
        process.environment = environment
        process.standardOutput = pipes[0]
        process.standardError = pipes[1]
        process.terminationHandler = { [self] child in
            lock.withLock {
                exitCode = child.terminationStatus
                completeIfReady()
            }
        }
        do {
            try process.run()
        } catch {
            finish(.failure(error))
            return
        }

        for (index, pipe) in pipes.enumerated() {
            let handle = pipe.fileHandleForReading
            let fd = handle.fileDescriptor
            let reader = DispatchSource.makeReadSource(fileDescriptor: fd, queue: .global(qos: .userInitiated))
            reader.setCancelHandler { try? handle.close() }
            reader.setEventHandler { [self] in
                var bytes = [UInt8](repeating: 0, count: 65536)
                let count = read(fd, &bytes, bytes.count)
                if count < 0 && (errno == EINTR || errno == EAGAIN) { return }
                lock.withLock {
                    guard continuation != nil else { return }
                    if count > 0 {
                        buffers[index].append(contentsOf: bytes.prefix(count))
                    } else {
                        readers[index].cancel()
                        eof += 1
                        completeIfReady()
                    }
                }
            }
            readers.append(reader)
            reader.resume()
        }
        let deadline = DispatchWorkItem { [weak self] in self?.stop(.timedOut(seconds)) }
        timer = deadline
        DispatchQueue.global().asyncAfter(deadline: .now() + seconds, execute: deadline)
    }

    func stop(_ error: ControlClientError) {
        lock.withLock {
            stopped = error
            guard continuation != nil else { return }
            if process.isRunning {
                process.terminate()
                let child = process
                DispatchQueue.global().asyncAfter(deadline: .now() + 0.75) {
                    if child.isRunning { kill(child.processIdentifier, SIGKILL) }
                }
            }
            finish(.failure(error))
        }
    }

    // Called only with lock held. EOF and process termination can arrive in either order.
    private func completeIfReady() {
        guard eof == 2, let exitCode else { return }
        finish(.success(ProcessOutput(exitCode: exitCode, stdout: buffers[0], stderr: buffers[1])))
    }

    private func finish(_ result: Result<ProcessOutput, Error>) {
        guard let callback = continuation else { return }
        continuation = nil
        timer?.cancel()
        process.terminationHandler = nil
        for reader in readers { reader.cancel() }
        readers.removeAll()
        callback.resume(with: result)
    }
}
