import AppKit
import SwiftUI

/// AX can replace an unfocused control's value without notifying its field editor.
@MainActor
final class BoundTextField: NSTextField, NSTextFieldDelegate {
    var binding: Binding<String>?
    var composing: Binding<Bool>?
    var invalidatePreview: () -> Void = {}

    override func setAccessibilityValue(_ value: Any?) {
        guard isEnabled, isEditable, let text = value as? String else { return }
        if let editor = currentEditor() as? NSTextView {
            editor.unmarkText()
            editor.string = text
        }
        stringValue = text
        publish()
    }

    func controlTextDidChange(_ notification: Notification) {
        publish()
    }

    func controlTextDidEndEditing(_ notification: Notification) {
        publish()
    }

    private func publish() {
        let editor = currentEditor() as? NSTextView
        let marked = editor?.hasMarkedText() == true
        if composing?.wrappedValue != marked { composing?.wrappedValue = marked }
        if marked {
            invalidatePreview()
            return
        }
        let value = editor?.string ?? stringValue
        guard value != binding?.wrappedValue else { return }
        invalidatePreview()
        binding?.wrappedValue = value
    }
}

struct AccessibleTextField: NSViewRepresentable {
    let title: String
    let placeholder: String
    let identifier: String
    @Binding var text: String
    @Binding var composing: Bool
    var monospaced = true
    let invalidatePreview: () -> Void

    func makeNSView(context: Context) -> BoundTextField {
        let field = BoundTextField()
        field.delegate = field
        field.isBezeled = true
        field.bezelStyle = .roundedBezel
        field.usesSingleLineMode = true
        field.cell?.isScrollable = true
        field.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        field.setContentHuggingPriority(.defaultLow, for: .horizontal)
        field.setAccessibilityIdentifier(identifier)
        field.setAccessibilityLabel(title)
        field.placeholderString = placeholder
        field.font = monospaced ? .monospacedSystemFont(ofSize: 12, weight: .regular) : .systemFont(ofSize: 12)
        return field
    }

    func updateNSView(_ field: BoundTextField, context: Context) {
        field.binding = $text
        field.invalidatePreview = invalidatePreview
        field.composing = $composing
        field.isEnabled = context.environment.isEnabled
        // An unrelated snapshot refresh must not replace the input method's composition.
        guard (field.currentEditor() as? NSTextView)?.hasMarkedText() != true else { return }
        if field.stringValue != text { field.stringValue = text }
    }
}
