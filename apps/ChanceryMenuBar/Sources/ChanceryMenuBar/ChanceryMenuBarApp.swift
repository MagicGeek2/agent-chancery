import AppKit
import SwiftUI
import ChanceryControlCore

final class AppDelegate: NSObject, NSApplicationDelegate {
    private static let reopenNotification = Notification.Name("com.agentchancery.menubar.reopen")

    static func shouldActivateOnLaunch(_ arguments: [String]) -> Bool {
        !arguments.contains("--background")
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
        let activate = Self.shouldActivateOnLaunch(CommandLine.arguments)
        // Prevent duplicate menubar icons when the user double-clicks the .app icon again.
        if let bundleId = Bundle.main.bundleIdentifier {
            let others = NSRunningApplication.runningApplications(withBundleIdentifier: bundleId)
                .filter { $0.processIdentifier != ProcessInfo.processInfo.processIdentifier }
            if let existing = others.first {
                if activate {
                    DistributedNotificationCenter.default().post(name: Self.reopenNotification, object: nil)
                    existing.activate(options: [.activateAllWindows])
                }
                NSApp.terminate(nil)
                return
            }
        }

        DistributedNotificationCenter.default().addObserver(
            self,
            selector: #selector(handleDistributedReopen),
            name: Self.reopenNotification,
            object: nil
        )

        if activate {
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.15) {
                NSApp.activate()
            }
        }
    }

    @MainActor
    @objc private func handleDistributedReopen() {
        NSApp.activate()
        NotificationCenter.default.post(name: .openChanceryDashboardWindow, object: nil)
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        if !flag {
            NotificationCenter.default.post(name: .openChanceryDashboardWindow, object: nil)
        }
        NSApp.activate()
        return true
    }
}

extension Notification.Name {
    static let openChanceryDashboardWindow = Notification.Name("chancery.openDashboardWindow")
}

@main
struct ChanceryMenuBarApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) private var appDelegate
    @State private var store: DashboardStore

    init() {
        let args = CommandLine.arguments
        let explicitDemo: Bool? = args.contains("--demo") ? true : (args.contains("--live") ? false : nil)
        var explicitBinary: String?
        var explicitStateDir: String?
        if let idx = args.firstIndex(of: "--binary"), idx + 1 < args.count {
            explicitBinary = args[idx + 1]
        }
        if let idx = args.firstIndex(of: "--state-dir"), idx + 1 < args.count {
            explicitStateDir = args[idx + 1]
        }
        _store = State(
            initialValue: DashboardStore(
                explicitBinary: explicitBinary,
                explicitStateDir: explicitStateDir,
                explicitDemoMode: explicitDemo
            )
        )
    }

    var body: some Scene {
        Window(DashboardWindowView.windowTitle, id: "dashboard") {
            DashboardWindowView(store: store)
        }
        .defaultSize(width: 1080, height: 680)
        .windowResizability(.contentMinSize)
        .commands {
            CommandGroup(replacing: .newItem) {
                Button("新增临时规则...") {
                    store.openNewOverrideSheet()
                }
                .keyboardShortcut("n", modifiers: .command)
                .disabled(store.connectionState.isLegacyMode)
            }
            CommandGroup(after: .appSettings) {
                Button("连接与偏好设置...") {
                    store.presentSettings()
                }
                .keyboardShortcut(",", modifiers: .command)
            }
            CommandMenu("控制面") {
                Button("命令面板...") {
                    store.presentCommandPalette()
                }
                .keyboardShortcut("k", modifiers: .command)

                Button(store.isInspectorPresented ? "隐藏详情检查器" : "显示详情检查器") {
                    store.isInspectorPresented.toggle()
                }
                .keyboardShortcut("i", modifiers: .command)

                Divider()

                Button("刷新快照") {
                    Task { await store.refreshSnapshot(manual: true) }
                }
                .keyboardShortcut("r", modifiers: .command)

                Button("显式刷新额度") {
                    Task { await store.refreshSnapshot(refreshQuota: true) }
                }
                .keyboardShortcut("r", modifiers: [.command, .shift])

                Divider()

                ForEach(Array(DashboardStore.Tab.allCases.enumerated()), id: \.element.id) { index, tab in
                    Button(tab.rawValue) {
                        store.selectedTab = tab
                    }
                    .keyboardShortcut(KeyEquivalent(Character("\(index + 1)")), modifiers: .command)
                }
            }
        }

        MenuBarExtra {
            MenuBarPopoverView(store: store)
        } label: {
            MenuBarBrandView(store: store)
        }
        .menuBarExtraStyle(.window)
    }
}
