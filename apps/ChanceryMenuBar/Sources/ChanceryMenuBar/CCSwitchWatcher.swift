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
    private let debounce: Duration
    private let onChange: @MainActor () -> Void

    private let resources = Resources()
    private var debounceTask: Task<Void, Never>?
    private var isStarted = false
    private var timing = RefreshTiming()
    private var lastStamps: [Stamp?] = []

    struct RefreshTiming {
        private var lastEvent: ContinuousClock.Instant?
        private var lastRefresh: ContinuousClock.Instant?
        private var sustained = false

        mutating func deadline(at now: ContinuousClock.Instant, debounce: Duration) -> ContinuousClock.Instant {
            if let lastEvent, now - lastEvent > .seconds(5) {
                self = RefreshTiming()
            }
            lastEvent = now
            guard let lastRefresh else { return now + debounce }
            return max(now + debounce, lastRefresh + .seconds(sustained ? 5 : 2))
        }

        mutating func fired(at now: ContinuousClock.Instant) {
            sustained = lastRefresh != nil
            lastRefresh = now
        }
    }

    private struct Stamp: Equatable {
        let inode: ino_t
        let size: off_t
        let seconds: time_t
        let nanoseconds: Int

        init?(_ url: URL) {
            var info = stat()
            guard lstat(url.path, &info) == 0 else { return nil }
            inode = info.st_ino
            size = info.st_size
            seconds = info.st_mtimespec.tv_sec
            nanoseconds = info.st_mtimespec.tv_nsec
        }
    }

    private var databaseFiles: [URL] {
        ["cc-switch.db", "cc-switch.db-wal"].map { directoryURL.appendingPathComponent($0) }
    }

    init(
        directoryURL: URL = FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".cc-switch"),
        debounceMilliseconds: UInt64 = 350,
        onChange: @escaping @MainActor () -> Void
    ) {
        self.directoryURL = directoryURL
        self.debounce = .milliseconds(debounceMilliseconds)
        self.onChange = onChange
    }

    deinit {
        debounceTask?.cancel()
        resources.teardown()
    }

    func start() {
        guard !isStarted else { return }
        isStarted = true
        lastStamps = databaseFiles.map(Stamp.init)
        timing = RefreshTiming()
        armSources()
        let observer = NSWorkspace.shared.notificationCenter.addObserver(
            forName: NSWorkspace.didWakeNotification,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            Task { @MainActor [weak self] in
                self?.scheduleTrigger(rearm: true, wake: true)
            }
        }
        resources.setWakeObserver(observer)
    }

    func stop() {
        isStarted = false
        debounceTask?.cancel()
        debounceTask = nil
        resources.teardown()
    }

    private func armSources() {
        guard isStarted else {
            resources.replaceSources([])
            return
        }
        // Even read-only SQLite clients generate attribute events on the shared memory file.
        let targets = [directoryURL] + databaseFiles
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
            eventMask: [.write, .extend, .rename, .delete, .revoke],
            queue: .main
        )
        source.setEventHandler { [weak self, weak source] in
            let flags = source?.data ?? []
            // A new WAL or replacement DB needs a new descriptor before the next write.
            let needsRearm = isDirectory || flags.contains(.delete) || flags.contains(.rename) || flags.contains(.revoke)
            self?.scheduleTrigger(rearm: needsRearm, directWrite: !isDirectory)
        }
        source.setCancelHandler {
            close(fd)
        }
        source.resume()
        return source
    }

    private func scheduleTrigger(rearm: Bool, directWrite: Bool = false, wake: Bool = false) {
        guard isStarted else { return }
        if rearm { armSources() }
        let stamps = databaseFiles.map(Stamp.init)
        guard wake || directWrite || stamps != lastStamps else { return }
        lastStamps = stamps
        if wake {
            debounceTask?.cancel()
            debounceTask = nil
            timing = RefreshTiming()
            onChange()
            return
        }
        // Track every write for quiet-period detection without pushing back a scheduled refresh.
        let deadline = timing.deadline(at: .now, debounce: debounce)
        guard debounceTask == nil else { return }
        debounceTask = Task { @MainActor [weak self] in
            try? await Task.sleep(until: deadline, clock: .continuous)
            guard !Task.isCancelled, let self, self.isStarted else { return }
            self.debounceTask = nil
            self.timing.fired(at: .now)
            self.onChange()
        }
    }
}
