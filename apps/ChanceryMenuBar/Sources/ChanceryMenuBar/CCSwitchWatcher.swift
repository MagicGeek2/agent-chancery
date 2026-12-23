import AppKit
import Foundation

/// Observes `~/.cc-switch/` filesystem metadata changes and macOS wake notifications so
/// `DashboardStore` refreshes immediately when the user switches or renames a card in CC Switch.
///
/// Privacy & architecture invariant: this watcher ONLY opens `O_EVTONLY` directory/file metadata
/// descriptors for invalidation hints — Swift NEVER opens or reads `cc-switch.db`.
@MainActor
final class CCSwitchWatcher {
    private final class Resources: @unchecked Sendable {
        private let lock = NSLock()
        private var sources: [DispatchSourceFileSystemObject] = []
        private var wakeObserver: NSObjectProtocol?

        func replaceSources(_ newSources: [DispatchSourceFileSystemObject]) {
            lock.lock()
            let old = sources
            sources = newSources
            lock.unlock()
            for src in old { src.cancel() }
        }

        func setWakeObserver(_ observer: NSObjectProtocol?) {
            lock.lock()
            let old = wakeObserver
            wakeObserver = observer
            lock.unlock()
            if let old {
                NSWorkspace.shared.notificationCenter.removeObserver(old)
            }
        }

        func sourceCount() -> Int {
            lock.lock()
            defer { lock.unlock() }
            return sources.count
        }

        func teardown() {
            lock.lock()
            let oldSources = sources
            let oldObserver = wakeObserver
            sources = []
            wakeObserver = nil
            lock.unlock()
            for src in oldSources { src.cancel() }
            if let oldObserver {
                NSWorkspace.shared.notificationCenter.removeObserver(oldObserver)
            }
        }
    }

    private let directoryURL: URL
    private let debounceNanoseconds: UInt64
    private let onChange: @MainActor () -> Void

    private let resources = Resources()
    private var debounceTask: Task<Void, Never>?
    private var isStarted = false
    private var pendingRearm = false

    init(
        directoryURL: URL = FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".cc-switch"),
        debounceMilliseconds: UInt64 = 350,
        onChange: @escaping @MainActor () -> Void
    ) {
        self.directoryURL = directoryURL
        self.debounceNanoseconds = debounceMilliseconds * 1_000_000
        self.onChange = onChange
    }

    deinit {
        debounceTask?.cancel()
        resources.teardown()
    }

    func start() {
        guard !isStarted else { return }
        isStarted = true
        armSources()
        let observer = NSWorkspace.shared.notificationCenter.addObserver(
            forName: NSWorkspace.didWakeNotification,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            Task { @MainActor [weak self] in
                self?.scheduleTrigger(rearm: true)
            }
        }
        resources.setWakeObserver(observer)
    }

    func stop() {
        isStarted = false
        pendingRearm = false
        debounceTask?.cancel()
        debounceTask = nil
        resources.teardown()
    }

    private func armSources() {
        guard isStarted else {
            resources.replaceSources([])
            return
        }
        let targets: [URL] = [
            directoryURL,
            directoryURL.appendingPathComponent("cc-switch.db"),
            directoryURL.appendingPathComponent("cc-switch.db-wal"),
            directoryURL.appendingPathComponent("cc-switch.db-shm"),
        ]
        var created: [DispatchSourceFileSystemObject] = []
        for url in targets {
            if let source = makeSource(for: url, isDirectory: url == directoryURL) {
                created.append(source)
            }
        }
        // If ~/.cc-switch didn't exist yet at launch, also watch its parent so directory creation re-arms us.
        if created.isEmpty {
            let parent = directoryURL.deletingLastPathComponent()
            if let parentSource = makeSource(for: parent, isDirectory: true) {
                created.append(parentSource)
            }
        }
        resources.replaceSources(created)
    }

    private func makeSource(for url: URL, isDirectory: Bool) -> DispatchSourceFileSystemObject? {
        let fd = open(url.path, O_EVTONLY)
        guard fd >= 0 else { return nil }
        let source = DispatchSource.makeFileSystemObjectSource(
            fileDescriptor: fd,
            eventMask: [.write, .extend, .rename, .delete, .attrib, .revoke],
            queue: DispatchQueue.global(qos: .utility)
        )
        source.setEventHandler { [weak self, weak source] in
            let flags = source?.data ?? []
            // Directory writes cover new -wal/-shm creation; delete/rename/revoke cover atomic DB/WAL replacement.
            let needsRearm = isDirectory || flags.contains(.delete) || flags.contains(.rename) || flags.contains(.revoke)
            Task { @MainActor [weak self] in
                self?.scheduleTrigger(rearm: needsRearm)
            }
        }
        source.setCancelHandler {
            close(fd)
        }
        source.resume()
        return source
    }

    private func scheduleTrigger(rearm: Bool) {
        guard isStarted else { return }
        if rearm { pendingRearm = true }
        debounceTask?.cancel()
        let delay = debounceNanoseconds
        debounceTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: delay)
            guard !Task.isCancelled, let self, self.isStarted else { return }
            if self.pendingRearm || self.resources.sourceCount() < 4 {
                self.pendingRearm = false
                self.armSources()
            }
            self.onChange()
        }
    }
}
