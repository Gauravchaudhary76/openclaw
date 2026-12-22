import SwiftUI
import Testing
@testable import OpenClawChatUI

struct ChatViewTypeNestingTests {
    @Test @MainActor func `the chat body does not carry the transcript list type`() {
        let name = String(reflecting: OpenClawChatView.Body.self)
        #expect(name.count < 200_000, "OpenClawChatView.Body has a \(name.count)-character type")
    }
}
