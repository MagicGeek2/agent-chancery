import AppKit
import Foundation

/// Event-driven filesystem metadata watcher for the Chancery Mode B state root.
///
/// Architecture & safety invariants:
/// - Opens ONLY `O_EVTONLY` descriptors on directory/file metadata (NEVER reads SQLite directly).
/// - NEVER watches `*-shm` and NEVER subscribes to `.attrib` (prevents kqueue self-excitation loops
///   from read-only SQLite clients touching WAL shared-memory headers).
/// - Computes a pure `lstat` `StateStamp` so safety-net timers spawn ZERO `chancery control`
///   subprocesses when nothing on disk changed.
@MainActor
final class StateRootWatcher {
    struct FileStamp: Equatable, Sendable {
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

    struct StateStamp: Equatable, Sendable {
        let entries: [FileStamp?]
    }

    private final class Resources: @unchecked Sendable {
        private let lock = NSLock()
        private var sources: [DispatchSourceFileSystemObject] = []

        func replaceSources(_ newSources: [DispatchSourceFileSystemObject]) {
            lock.lock()
            let old = sources
            sources = newSources
            lock.unlock()
            for src in old { src.cancel() }
        }

        func teardown() {
            replaceSources([])
        }
    }

    private var stateDirURL: URL
    private let ccSwitchDirURL: URL
    private let observationsDirURL: URL
    private let debounce: Duration
    private let onChange: @MainActor () -> Void

    private let resources = Resources()
    private var debounceTask: Task<Void, Never>?
    private var isStarted = false
    private var timing = CCSwitchWatcher.RefreshTiming()
    private var lastObservedStamp: StateStamp?

    private var watchedFiles: [URL] {
        let storeDir = stateDirURL.appendingPathComponent("store", isDirectory: true)
        return [
            storeDir.appendingPathComponent("state.sqlite3"),
            storeDir.appendingPathComponent("state.sqlite3-wal"),
            stateDirURL.appendingPathComponent("policy.toml"),
            stateDirURL.appendingPathComponent("model-catalog.toml"),
            stateDirURL.appendingPathComponent("pricing-override.json"),
            stateDirURL.appendingPathComponent("calendar_override.json"),
            stateDirURL.appendingPathComponent("maintenance.json"),
        ]
    }

    private var stampedFiles: [URL] {
        watchedFiles + [
            ccSwitchDirURL.appendingPathComponent("cc-switch.db"),
            ccSwitchDirURL.appendingPathComponent("cc-switch.db-wal"),
            observationsDirURL,
        ]
    }

    init(
        stateDir: String,
        ccSwitchDirURL: URL = FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".cc-switch"),
        observationsDirURL: URL? = nil,
        debounceMilliseconds: UInt64 = 350,
        onChange: @escaping @MainActor () -> Void
    ) {
        self.stateDirURL = URL(fileURLWithPath: stateDir, isDirectory: true)
        self.ccSwitchDirURL = ccSwitchDirURL
        if let observationsDirURL {
            self.observationsDirURL = observationsDirURL
        } else {
            let xdgConfig = ProcessInfo.processInfo.environment["XDG_CONFIG_HOME"].flatMap {
                $0.isEmpty ? nil : URL(fileURLWithPath: $0, isDirectory: true)
            } ?? FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".config", isDirectory: true)
            self.observationsDirURL = xdgConfig.appendingPathComponent("agent-chancery/observations", isDirectory: true)
        }
        self.debounce = .milliseconds(debounceMilliseconds)
        self.onChange = onChange
    }

    deinit {
        debounceTask?.cancel()
        resources.teardown()
    }

    func currentStamp() -> StateStamp {
        StateStamp(entries: stampedFiles.map(FileStamp.init))
    }

    func updateStateDir(_ stateDir: String) {
        let next = URL(fileURLWithPath: stateDir, isDirectory: true)
        guard next != stateDirURL else { return }
        stateDirURL = next
        if isStarted {
            lastObservedStamp = currentStamp()
            timing = CCSwitchWatcher.RefreshTiming()
            armSources()
        }
    }

    func start() {
        guard !isStarted else { return }
        isStarted = true
        lastObservedStamp = currentStamp()
        timing = CCSwitchWatcher.RefreshTiming()
        armSources()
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
        let storeDir = stateDirURL.appendingPathComponent("store", isDirectory: true)
        let directories: [URL] = [stateDirURL, storeDir, observationsDirURL]
        var created: [DispatchSourceFileSystemObject] = []
        for dir in directories {
            if let source = makeSource(for: dir, isDirectory: true) {
                created.append(source)
            }
        }
        for file in watchedFiles {
            if let source = makeSource(for: file, isDirectory: false) {
                created.append(source)
            }
        }
        if created.isEmpty {
            let parent = stateDirURL.deletingLastPathComponent()
            if let parentSource = makeSource(for: parent, isDirectory: true) {
                created.append(parentSource)
            }
        }
        resources.replaceSources(created)
    }

    private func makeSource(for url: URL, isDirectory: Bool) -> DispatchSourceFileSystemObject? {
        let fd = open(url.path, O_EVTONLY)
        guard fd >= 0 else { return nil }
        // Explicitly omit `.attrib`: read-only SQLite snapshots and Finder metadata reads must never trigger refreshes.
        let source = DispatchSource.makeFileSystemObjectSource(
            fileDescriptor: fd,
            eventMask: [.write, .extend, .rename, .delete, .revoke],
            queue: .main
        )
        source.setEventHandler { [weak self, weak source] in
            let flags = source?.data ?? []
            let needsRearm = isDirectory || flags.contains(.delete) || flags.contains(.rename) || flags.contains(.revoke)
            self?.scheduleTrigger(rearm: needsRearm, directWrite: !isDirectory)
        }
        source.setCancelHandler {
            close(fd)
        }
        source.resume()
        return source
    }

    private func scheduleTrigger(rearm: Bool, directWrite: Bool) {
        guard isStarted else { return }
        if rearm { armSources() }
        let stamp = currentStamp()
        // Only trigger when real file size/inode/mtime changed (or a direct write landed on a watched DB/WAL/policy file).
        guard stamp != lastObservedStamp || directWrite else { return }
        lastObservedStamp = stamp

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
