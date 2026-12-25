import AppKit
import SwiftUI
import ChanceryControlCore

@MainActor
final class AppDelegate: NSObject, NSApplicationDelegate, NSMenuItemValidation {
    private static let reopenNotification = Notification.Name("com.agentchancery.menubar.reopen")

    private var store: DashboardStore?
    private var statusController: MenuBarStatusController?
    private var windowController: DashboardWindowController?
    private var openWindowObserver: NSObjectProtocol?

    nonisolated static func shouldActivateOnLaunch(_ arguments: [String]) -> Bool {
        !arguments.contains("--background")
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
        let args = CommandLine.arguments
        let activate = Self.shouldActivateOnLaunch(args)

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

        // Menu-bar agent app: never pin a permanent Dock icon even when launched outside a .app bundle.
        NSApp.setActivationPolicy(.accessory)

        let explicitDemo: Bool? = args.contains("--demo") ? true : (args.contains("--live") ? false : nil)
        var explicitBinary: String?
        var explicitStateDir: String?
        if let idx = args.firstIndex(of: "--binary"), idx + 1 < args.count {
            explicitBinary = args[idx + 1]
        }
        if let idx = args.firstIndex(of: "--state-dir"), idx + 1 < args.count {
            explicitStateDir = args[idx + 1]
        }

        let dashboardStore = DashboardStore(
            explicitBinary: explicitBinary,
            explicitStateDir: explicitStateDir,
            explicitDemoMode: explicitDemo
        )
        let winController = DashboardWindowController(store: dashboardStore)
        let barController = MenuBarStatusController(store: dashboardStore) { [weak winController] tab, openSettings in
            winController?.openDashboard(tab: tab, openSettings: openSettings)
        }

        self.store = dashboardStore
        self.windowController = winController
        self.statusController = barController

        setupMainMenu()

        DistributedNotificationCenter.default().addObserver(
            self,
            selector: #selector(handleDistributedReopen),
            name: Self.reopenNotification,
            object: nil
        )

        openWindowObserver = NotificationCenter.default.addObserver(
            forName: .openChanceryDashboardWindow,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            Task { @MainActor [weak self] in
                self?.windowController?.openDashboard()
            }
        }

        if activate {
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.1) { [weak self] in
                self?.windowController?.openDashboard()
            }
        }
    }

    func applicationWillTerminate(_ notification: Notification) {
        if let openWindowObserver {
            NotificationCenter.default.removeObserver(openWindowObserver)
            self.openWindowObserver = nil
        }
        DistributedNotificationCenter.default().removeObserver(self)
        store?.stopTimers()
        statusController?.teardown()
    }

    func applicationShouldTerminateAfterLastWindowClosed(_ sender: NSApplication) -> Bool {
        // Closing the Control Center window tears down its SwiftUI hierarchy while keeping the menu bar agent alive.
        false
    }

    @objc private func handleDistributedReopen() {
        windowController?.openDashboard()
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        if !flag {
            windowController?.openDashboard()
        } else {
            NSApp.activate(ignoringOtherApps: true)
        }
        return true
    }

    // MARK: - Native Main Menu & Keyboard Shortcuts

    private func setupMainMenu() {
        let mainMenu = NSMenu()

        // App menu
        let appMenuItem = NSMenuItem()
        let appMenu = NSMenu(title: "机枢院")
        let settingsItem = NSMenuItem(title: "连接与偏好设置...", action: #selector(actionOpenSettings), keyEquivalent: ",")
        settingsItem.target = self
        appMenu.addItem(settingsItem)
        appMenu.addItem(.separator())
        appMenu.addItem(NSMenuItem(title: "隐藏机枢院", action: #selector(NSApplication.hide(_:)), keyEquivalent: "h"))
        appMenu.addItem(.separator())
        appMenu.addItem(NSMenuItem(title: "退出机枢院", action: #selector(NSApplication.terminate(_:)), keyEquivalent: "q"))
        appMenuItem.submenu = appMenu
        mainMenu.addItem(appMenuItem)

        // File menu
        let fileMenuItem = NSMenuItem()
        let fileMenu = NSMenu(title: "文件")
        let newOverrideItem = NSMenuItem(title: "新增临时规则...", action: #selector(actionNewOverride), keyEquivalent: "n")
        newOverrideItem.target = self
        fileMenu.addItem(newOverrideItem)
        fileMenu.addItem(.separator())
        fileMenu.addItem(NSMenuItem(title: "关闭窗口", action: #selector(NSWindow.performClose(_:)), keyEquivalent: "w"))
        fileMenuItem.submenu = fileMenu
        mainMenu.addItem(fileMenuItem)

        // Edit menu (keeps Copy/Paste/Undo/Select All native in TextFields)
        let editMenuItem = NSMenuItem()
        let editMenu = NSMenu(title: "编辑")
        editMenu.addItem(NSMenuItem(title: "撤销", action: Selector(("undo:")), keyEquivalent: "z"))
        let redo = NSMenuItem(title: "重做", action: Selector(("redo:")), keyEquivalent: "Z")
        redo.keyEquivalentModifierMask = [.command, .shift]
        editMenu.addItem(redo)
        editMenu.addItem(.separator())
        editMenu.addItem(NSMenuItem(title: "剪切", action: #selector(NSText.cut(_:)), keyEquivalent: "x"))
        editMenu.addItem(NSMenuItem(title: "拷贝", action: #selector(NSText.copy(_:)), keyEquivalent: "c"))
        editMenu.addItem(NSMenuItem(title: "粘贴", action: #selector(NSText.paste(_:)), keyEquivalent: "v"))
        editMenu.addItem(NSMenuItem(title: "全选", action: #selector(NSText.selectAll(_:)), keyEquivalent: "a"))
        editMenuItem.submenu = editMenu
        mainMenu.addItem(editMenuItem)

        // Control Plane menu
        let controlMenuItem = NSMenuItem()
        let controlMenu = NSMenu(title: "控制面")

        let paletteItem = NSMenuItem(title: "命令面板...", action: #selector(actionCommandPalette), keyEquivalent: "k")
        paletteItem.target = self
        controlMenu.addItem(paletteItem)

        let inspectorItem = NSMenuItem(title: "切换详情检查器", action: #selector(actionToggleInspector), keyEquivalent: "i")
        inspectorItem.target = self
        controlMenu.addItem(inspectorItem)

        controlMenu.addItem(.separator())

        let refreshItem = NSMenuItem(title: "刷新快照", action: #selector(actionRefreshSnapshot), keyEquivalent: "r")
        refreshItem.target = self
        controlMenu.addItem(refreshItem)

        let probeItem = NSMenuItem(title: "显式刷新额度", action: #selector(actionRefreshQuota), keyEquivalent: "R")
        probeItem.keyEquivalentModifierMask = [.command, .shift]
        probeItem.target = self
        controlMenu.addItem(probeItem)

        controlMenu.addItem(.separator())

        for (index, tab) in DashboardStore.Tab.allCases.enumerated() {
            let tabItem = NSMenuItem(title: tab.rawValue, action: #selector(actionSelectTab(_:)), keyEquivalent: "\(index + 1)")
            tabItem.tag = index
            tabItem.target = self
            controlMenu.addItem(tabItem)
        }

        controlMenuItem.submenu = controlMenu
        mainMenu.addItem(controlMenuItem)

        NSApp.mainMenu = mainMenu
    }

    func validateMenuItem(_ menuItem: NSMenuItem) -> Bool {
        guard let store else { return false }
        if menuItem.action == #selector(actionNewOverride) {
            return !store.connectionState.isLegacyMode
        }
        if menuItem.action == #selector(actionToggleInspector) {
            menuItem.title = store.isInspectorPresented ? "隐藏详情检查器" : "显示详情检查器"
        }
        return true
    }

    @objc private func actionOpenSettings() {
        windowController?.openDashboard(openSettings: true)
    }

    @objc private func actionNewOverride() {
        guard let store, !store.connectionState.isLegacyMode else { return }
        windowController?.openDashboard()
        store.openNewOverrideSheet()
    }

    @objc private func actionCommandPalette() {
        guard let store else { return }
        windowController?.openDashboard()
        store.presentCommandPalette()
    }

    @objc private func actionToggleInspector() {
        guard let store else { return }
        windowController?.openDashboard()
        store.isInspectorPresented.toggle()
    }

    @objc private func actionRefreshSnapshot() {
        guard let store else { return }
        Task { await store.refreshSnapshot(manual: true) }
    }

    @objc private func actionRefreshQuota() {
        guard let store else { return }
        Task { await store.refreshSnapshot(refreshQuota: true) }
    }

    @objc private func actionSelectTab(_ sender: NSMenuItem) {
        let tabs = DashboardStore.Tab.allCases
        guard sender.tag >= 0, sender.tag < tabs.count else { return }
        windowController?.openDashboard(tab: tabs[sender.tag])
    }
}

extension Notification.Name {
    static let openChanceryDashboardWindow = Notification.Name("chancery.openDashboardWindow")
}

@main
enum ChanceryMenuBarApp {
    @MainActor
    static func main() {
        let app = NSApplication.shared
        let delegate = AppDelegate()
        app.delegate = delegate
        withExtendedLifetime(delegate) {
            app.run()
        }
    }
}
