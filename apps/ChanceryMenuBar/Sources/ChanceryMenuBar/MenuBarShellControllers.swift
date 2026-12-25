import AppKit
import SwiftUI
import ChanceryControlCore

/// Native AppKit status bar controller (`NSStatusItem` + lazily created/destroyed `NSPopover`).
///
/// Replacing SwiftUI `MenuBarExtra` eliminates macOS 27's status-item KVO replicant loop and keeps
/// resident memory at ~10 MB with 0.0% idle CPU when neither the popover nor the dashboard is open.
@MainActor
final class MenuBarStatusController: NSObject, NSPopoverDelegate {
    private let store: DashboardStore
    private let openDashboardHandler: (DashboardStore.Tab?, Bool) -> Void
    private let statusItem: NSStatusItem
    private var popover: NSPopover?
    private var lastState: DashboardStore.MenuBarDisplayState?

    init(
        store: DashboardStore,
        openDashboard: @escaping (DashboardStore.Tab?, Bool) -> Void
    ) {
        self.store = store
        self.openDashboardHandler = openDashboard
        self.statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        super.init()

        if let button = statusItem.button {
            button.target = self
            button.action = #selector(handleStatusButtonClick(_:))
            button.sendAction(on: [.leftMouseUp, .rightMouseUp])
            button.imagePosition = .imageLeading
            button.setAccessibilityIdentifier("chancery.menuBar")
            button.font = NSFont.monospacedDigitSystemFont(ofSize: 11, weight: .medium)
        }

        apply(store.menuBarDisplayState)
        store.onMenuBarStateChanged = { [weak self] state in
            self?.apply(state)
        }
    }

    func teardown() {
        store.onMenuBarStateChanged = nil
        closePopover()
        NSStatusBar.system.removeStatusItem(statusItem)
    }

    func apply(_ state: DashboardStore.MenuBarDisplayState) {
        guard state != lastState else { return }
        lastState = state
        guard let button = statusItem.button else { return }

        if let template = BrandIconCatalog.menuBarAstrolabeTemplate() {
            button.image = template
        } else if let symbol = NSImage(systemSymbolName: state.fallbackSymbol, accessibilityDescription: nil) {
            symbol.isTemplate = true
            button.image = symbol
        }

        if let badge = state.badgeText, !badge.isEmpty {
            button.title = " \(badge)"
        } else if state.overlaySymbol != nil {
            button.title = " •"
        } else {
            button.title = ""
        }

        button.toolTip = state.accessibilityLabel
        button.setAccessibilityLabel(state.accessibilityLabel)
        button.setAccessibilityTitle(state.accessibilityLabel)
    }

    @objc private func handleStatusButtonClick(_ sender: NSStatusBarButton) {
        let event = NSApp.currentEvent
        if event?.type == .rightMouseUp || (event?.modifierFlags.contains(.control) == true) {
            closePopover()
            showContextMenu(for: sender)
            return
        }
        togglePopover(relativeTo: sender)
    }

    private func togglePopover(relativeTo button: NSStatusBarButton) {
        if let existing = popover, existing.isShown {
            closePopover()
            return
        }
        openPopover(relativeTo: button)
    }

    private func openPopover(relativeTo button: NSStatusBarButton) {
        closePopover()
        store.setPopoverVisible(true)

        let hosting = NSHostingController(
            rootView: MenuBarPopoverView(
                store: store,
                onOpenDashboard: { [weak self] tab, openSettings in
                    self?.closePopover()
                    self?.openDashboardHandler(tab, openSettings)
                },
                onDismissPopover: { [weak self] in
                    self?.closePopover()
                }
            )
        )
        let pop = NSPopover()
        pop.behavior = .transient
        pop.animates = true
        pop.contentSize = NSSize(width: 376, height: 520)
        pop.contentViewController = hosting
        pop.delegate = self
        self.popover = pop

        pop.show(relativeTo: button.bounds, of: button, preferredEdge: .minY)
        pop.contentViewController?.view.window?.makeKey()
    }

    func closePopover() {
        guard let pop = popover else { return }
        popover = nil
        pop.delegate = nil
        if pop.isShown {
            pop.performClose(nil)
        }
        pop.contentViewController = nil
        store.setPopoverVisible(false)
    }

    func popoverDidClose(_ notification: Notification) {
        if let pop = popover {
            popover = nil
            pop.delegate = nil
            pop.contentViewController = nil
        }
        store.setPopoverVisible(false)
    }

    private func showContextMenu(for button: NSStatusBarButton) {
        let menu = NSMenu()
        let openItem = NSMenuItem(title: "打开机枢院控制中心", action: #selector(menuOpenDashboard), keyEquivalent: "")
        openItem.target = self
        menu.addItem(openItem)

        menu.addItem(.separator())

        let refreshItem = NSMenuItem(title: "刷新快照", action: #selector(menuRefreshSnapshot), keyEquivalent: "")
        refreshItem.target = self
        menu.addItem(refreshItem)

        let probeItem = NSMenuItem(title: "显式刷新额度", action: #selector(menuRefreshQuota), keyEquivalent: "")
        probeItem.target = self
        menu.addItem(probeItem)

        menu.addItem(.separator())

        let quitItem = NSMenuItem(title: "退出机枢院", action: #selector(menuQuit), keyEquivalent: "q")
        quitItem.target = self
        menu.addItem(quitItem)

        statusItem.menu = menu
        button.performClick(nil)
        statusItem.menu = nil
    }

    @objc private func menuOpenDashboard() {
        openDashboardHandler(nil, false)
    }

    @objc private func menuRefreshSnapshot() {
        Task { await store.refreshSnapshot(manual: true) }
    }

    @objc private func menuRefreshQuota() {
        Task { await store.refreshSnapshot(refreshQuota: true) }
    }

    @objc private func menuQuit() {
        NSApp.terminate(nil)
    }
}

/// Lazily creates the main Control Center `NSWindow` and tears down the entire SwiftUI view hierarchy
/// when closed so memory returns to the ~10-14 MB menu-bar baseline.
@MainActor
final class DashboardWindowController: NSObject, NSWindowDelegate {
    private let store: DashboardStore
    private var window: NSWindow?

    init(store: DashboardStore) {
        self.store = store
        super.init()
    }

    var isVisible: Bool {
        window?.isVisible == true
    }

    func openDashboard(tab: DashboardStore.Tab? = nil, openSettings: Bool = false) {
        if let tab {
            store.selectedTab = tab
        }
        if openSettings {
            store.presentSettings()
        }
        store.setDashboardVisible(true)

        let targetWindow: NSWindow
        if let existing = window {
            targetWindow = existing
        } else {
            let hosting = NSHostingController(rootView: DashboardWindowView(store: store))
            hosting.sizingOptions = [.minSize]
            let win = NSWindow(
                contentRect: NSRect(x: 0, y: 0, width: 1080, height: 680),
                styleMask: [.titled, .closable, .miniaturizable, .resizable, .fullSizeContentView],
                backing: .buffered,
                defer: false
            )
            win.title = DashboardWindowView.windowTitle
            win.minSize = NSSize(width: 960, height: 580)
            win.toolbarStyle = .unified
            win.isReleasedWhenClosed = false
            win.contentViewController = hosting
            win.delegate = self
            win.setContentSize(NSSize(width: 1080, height: 680))
            if !win.setFrameUsingName("ChanceryDashboardWindow") || !Self.isFrameOnAnyScreen(win.frame) {
                win.center()
            }
            _ = win.setFrameAutosaveName("ChanceryDashboardWindow")
            self.window = win
            targetWindow = win
        }

        NSApp.activate(ignoringOtherApps: true)
        if targetWindow.isMiniaturized {
            targetWindow.deminiaturize(nil)
        }
        targetWindow.makeKeyAndOrderFront(nil)
        targetWindow.orderFrontRegardless()
    }

    private static func isFrameOnAnyScreen(_ frame: NSRect) -> Bool {
        NSScreen.screens.contains { $0.visibleFrame.intersects(frame) }
    }

    func closeDashboard() {
        window?.close()
    }

    func windowWillClose(_ notification: Notification) {
        if let closing = window {
            window = nil
            closing.delegate = nil
            // Tear down the NSHostingController so SwiftUI render graphs & CA backing stores deallocate.
            closing.contentViewController = nil
        }
        store.setDashboardVisible(false)
    }
}
