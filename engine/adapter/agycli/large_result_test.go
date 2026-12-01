package agycli

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/engine/command"
)

func TestAgyLargeFinalResultsPreserveBytes(t *testing.T) {
	for _, size := range []int{4097, 65537, 262144, 262145} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			want := strings.Repeat("x", size-5) + " \n雪"
			runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
				peer := newACPPeer(t, proc)
				peer.handshake(acpCaps{load: true, resume: true})
				peer.respond(peer.expectRequest("session/new"), agySessionResult("session-large", "gemini-4-carbon", "low"))
				prompt := peer.expectRequest("session/prompt")
				peer.notify("session/update", map[string]any{
					"sessionId":     "session-large",
					"sessionUpdate": "agent_message_chunk",
					"content":       map[string]any{"type": "text", "text": want},
				})
				peer.respond(prompt, map[string]any{"stopReason": "end_turn"})
			})
			session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
			events, err := turnWithFakeRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
			if err != nil {
				t.Fatal(err)
			}
			assertLargeResultOutput(t, collectEvents(t, events, 10*time.Second), want)
		})
	}
}

func assertLargeResultOutput(t *testing.T, events []engine.Event, want string) {
	t.Helper()
	var result *engine.Event
	for i := range events {
		if events[i].Type == engine.EventResultMessage {
			result = &events[i]
		}
	}
	if result == nil || result.RawText != want || len(result.Text) > engine.DefaultEventTextCap {
		t.Fatalf("result missing or truncated: got=%d want=%d", func() int {
			if result == nil {
				return -1
			}
			return len(result.RawText)
		}(), len(want))
	}
}
