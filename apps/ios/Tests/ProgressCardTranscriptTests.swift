import Foundation
import OpenClawKit
import Testing
@testable import OpenClaw
@testable import OpenClawChatUI

@MainActor
struct ProgressCardTranscriptTests {
    private static let run = LocalFixtureChatStore.toolRunID

    private func transcript(_ rows: String, live: [[String: Any]] = []) async throws
    -> (ChatTranscriptPresentation, OpenClawChatViewModel) {
        let model = OpenClawChatViewModel(
            sessionKey: "main",
            transport: LocalFixtureChatTransport(fixture: .appScreenshots))
        let wire = try JSONDecoder().decode([AnyCodable].self, from: Data(rows.utf8))
        await model.replaceMessages(OpenClawChatViewModel.decodeMessages(wire))
        if !live.isEmpty {
            model.adoptRun(runId: Self.run, bufferedText: "")
            for (seq, data) in live.enumerated() {
                let event: [String: Any] = ["runId": Self.run, "seq": seq + 1, "stream": "tool", "data": data]
                try model.handleTransportEvent(.agent(JSONDecoder().decode(
                    OpenClawAgentEventPayload.self,
                    from: JSONSerialization.data(withJSONObject: event))))
            }
        }
        let presentation = ChatTranscriptPresentation.Inputs(
            model.transcriptMessages,
            model: model,
            displayOptions: .assistantTrace,
            searchActive: false,
            collapsesWork: true,
            streamingTextRunID: nil).project()
        return (presentation, model)
    }

    private static func row(_ id: String, _ blocks: String, role: String = "assistant") -> String {
        #"{"role":"\#(role)","stopReason":"toolUse","timestamp":\#(1_795_640_000_000 + id.count),"#
            + #""__openclaw":{"id":"\#(id)","runId":"\#(self.run)"},"content":[\#(blocks)]}"#
    }

    private static func tool(_ id: String, _ name: String, _ args: String, output: String) -> String {
        self.row(
            id,
            #"{"type":"toolCall","id":"\#(id)","name":"\#(name)","arguments":\#(args)},"#
                + #"{"type":"toolResult","toolCallId":"\#(id)","toolName":"\#(name)","#
                + #""content":[{"type":"text","text":"\#(output)"}]}"#)
    }

    private static func progress(_ id: String, _ args: String, result: String, failed: Bool = false) -> String {
        self.row(
            id,
            #"{"type":"toolCall","id":"\#(id)","name":"progress_card","arguments":\#(args)}"#
                + #",{"type":"toolResult","toolCallId":"\#(id)","toolName":"progress_card","isError":\#(failed),"#
                + #""content":[{"type":"text","text":\#(result)}]}"#)
    }

    private static let user = #"{"role":"user","timestamp":1795639999000,"#
        + #""__openclaw":{"id":"ask","runId":"\#(run)"},"content":[{"type":"text","text":"Update the plan."}]}"#

    private static let answer = #"{"role":"assistant","stopReason":"stop","timestamp":1795640009000,"#
        + #""__openclaw":{"id":"answer","runId":"\#(run)"},"content":[{"type":"text","text":"The plan is saved."}]}"#

    @Test func `standalone progress updates leave no transcript rows`() async throws {
        let plan = #"{"plan":[{"step":"Draft","status":"in_progress"}]}"#
        let rows = [
            Self.user,
            Self.progress("note", #"{"markdown":"Ready"}"#, result: #""{\"revision\":1,\"steps\":null}""#),
            Self.progress("clear", "{}", result: #""Progress card cleared\n{\"revision\":null,\"steps\":null}""#),
            Self.progress("fail", plan, result: #""Could not save the update.""#, failed: true),
            // After a reload the result can arrive as its own row.
            Self.row("split", #"{"type":"toolCall","id":"split","name":"progress_card","arguments":\#(plan)}"#),
            #"{"role":"toolResult","toolCallId":"split","toolName":"progress_card","timestamp":1795640008000,"#
                + #""content":[{"type":"text","text":"Progress card updated (rev 2, 0/1 done)"}]}"#,
            Self.answer,
        ]
        let (transcript, model) = try await self.transcript("[\(rows.joined(separator: ","))]")
        defer { model.detachTransport() }
        #expect(transcript.rows.count == 2)
        #expect(transcript.rows.first?.workMessage?.role == "user")
        #expect(transcript.rows.last?.workMessage?.rawText == "The plan is saved.")
    }

    @Test func `progress updates inside a stretch neither show nor count`() async throws {
        let rows = [
            Self.user,
            Self.tool("read", "read", #"{"path":"plan.md"}"#, output: "Plan"),
            Self.progress(
                "save",
                #"{"plan":[{"step":"Draft","status":"completed"}]}"#,
                result: #""Progress card updated (rev 3, 1/1 done)\n"#
                    + #"{\"revision\":3,\"steps\":{\"completed\":1,\"total\":1}}""#),
            Self.tool("exec", "exec", #"{"command":"ls"}"#, output: "a"),
            Self.answer,
        ]
        let (transcript, model) = try await self.transcript("[\(rows.joined(separator: ","))]")
        defer { model.detachTransport() }
        let groups = transcript.rows.compactMap { row -> ChatTranscriptRow.CompletedWork? in
            if case let .completedWork(work) = row { return work }
            return nil
        }
        let group = try #require(groups.first)
        #expect(groups.count == 1)
        #expect(transcript.rows.count == 3)
        #expect(transcript.toolItems(in: group.messages, live: []).map(\.id) == ["read", "exec"])
        #expect(!ChatCompletedWorkSummary.label(work: group, liveTools: [])
            .localizedCaseInsensitiveContains("progress"))
    }

    @Test func `a running progress update is not the working step`() async throws {
        let rows = [
            Self.user,
            Self.row("live-exec", #"{"type":"toolCall","id":"live-exec","name":"exec","arguments":{"command":"ls"}}"#),
            Self.row(
                "live-progress",
                #"{"type":"toolCall","id":"live-progress","name":"progress_card","arguments":{"markdown":"Now"}}"#),
        ]
        let (transcript, model) = try await self.transcript("[\(rows.joined(separator: ","))]", live: [
            ["phase": "start", "name": "exec", "toolCallId": "live-exec", "args": ["command": "ls"]],
            ["phase": "start", "name": "progress_card", "toolCallId": "live-progress", "args": ["markdown": "Now"]],
        ])
        defer { model.detachTransport() }
        let items = transcript.toolItems(for: Self.run, live: model.toolActivities)
        #expect(items.map(\.id) == ["live-exec"])
        #expect(items.last(where: \.isPending)?.id == "live-exec")
    }
}
