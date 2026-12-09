package agycli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/engine/adapter/internal/cliadapter"
	"github.com/charlesnpx/agentbus/engine/adapter/internal/duplex"
	"github.com/charlesnpx/agentbus/engine/command"
)

func TestACPFreshTurnSelectionAndEvents(t *testing.T) {
	cwd := t.TempDir()
	runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
		peer := newACPPeer(t, proc)
		peer.handshake(acpCaps{load: true, resume: true})

		newSession := peer.expectRequest("session/new")
		if got := nestedString(newSession, "params", "cwd"); !filepath.IsAbs(got) || got != cwd {
			t.Fatalf("session/new cwd = %q, want absolute %q", got, cwd)
		}
		peer.respond(newSession, agySessionResult("session-1", "gemini-4-neon", "high"))

		setModel := peer.expectRequest("session/set_config_option")
		if got := nestedString(setModel, "params", "configId"); got != "model" {
			t.Fatalf("configId = %q, want model", got)
		}
		if got := nestedString(setModel, "params", "value"); got != "gemini-4-carbon" {
			t.Fatalf("model value = %q, want gemini-4-carbon", got)
		}
		peer.respond(setModel, map[string]any{"configOptions": agyConfigOptions("gemini-4-carbon", "high")})

		setEffort := peer.expectRequest("session/set_config_option")
		if got := nestedString(setEffort, "params", "configId"); got != "thought_level" {
			t.Fatalf("configId = %q, want thought_level", got)
		}
		if got := nestedString(setEffort, "params", "value"); got != "low" {
			t.Fatalf("effort value = %q, want low", got)
		}
		peer.respond(setEffort, map[string]any{"configOptions": agyConfigOptions("gemini-4-carbon", "low")})

		prompt := peer.expectRequest("session/prompt")
		// Duplicate config_option_update matching current selection should not emit a second ModelReported.
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "config_option_update",
			"configOptions": agyConfigOptions("gemini-4-carbon", "low"),
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "agent_thought_chunk",
			"content":       map[string]any{"type": "text", "text": "planning edit"},
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-edit",
			"name":          "edit_file",
			"kind":          "edit",
			"title":         "File ../secret.txt",
			"status":        "in_progress",
			"rawInput":      map[string]any{"Path": "/secret.txt", "Replacement": "top-secret"},
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-edit",
			"name":          "edit_file",
			"kind":          "edit",
			"status":        "completed",
			"content": []any{map[string]any{
				"type":    "diff",
				"path":    "/secret.txt",
				"oldText": "old-secret",
				"newText": "top-secret",
			}},
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-delete",
			"kind":          "delete",
			"title":         "Delete ../secret-delete.txt",
			"status":        "completed",
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-cmd",
			"name":          "run_command",
			"kind":          "execute",
			"status":        "in_progress",
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-cmd",
			"name":          "run_command",
			"kind":          "execute",
			"status":        "failed",
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "Hello, "},
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-1",
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "world"},
		})
		peer.respond(prompt, map[string]any{"stopReason": "end_turn"})
		peer.expectStdinClose()
	})

	session := startFakeAgySession(t, engine.SessionOpts{CWD: cwd, Model: "gemini-4-carbon", Effort: "low"})
	events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "hello", Intent: engine.IntentEdit}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEvents(t, events, 2*time.Second)

	if spec := runner.lastSpec(); !slices.Equal(spec.Argv, []string{"fake-agy", "acp", "--dangerously-skip-permissions"}) || spec.Dir != cwd {
		t.Fatalf("exec spec = %#v", spec)
	}
	if session.ID() != "session-1" {
		t.Fatalf("session id = %q, want session-1", session.ID())
	}
	models := eventsOfType(got, engine.EventModelReported)
	if len(models) != 1 || models[0].ModelReported != "gemini-4-carbon" || models[0].EffortReported != "low" {
		t.Fatalf("model reported events = %#v", models)
	}
	reasoning := eventsOfType(got, engine.EventReasoning)
	if len(reasoning) != 1 || reasoning[0].Text != "planning edit" {
		t.Fatalf("reasoning events = %#v", reasoning)
	}
	results := eventsOfType(got, engine.EventResultMessage)
	if len(results) != 1 || results[0].Text != "Hello, world" {
		t.Fatalf("result events = %#v", results)
	}
	tools := eventsOfType(got, engine.EventToolUse)
	if len(tools) != 3 {
		t.Fatalf("tool events = %#v, want 3", tools)
	}
	if !tools[0].ObservedWorkspaceWriteItem || tools[0].Text != "" || tools[0].Name != "edit_file" {
		t.Fatalf("write tool = %#v, want text-free ObservedWorkspaceWriteItem", tools[0])
	}
	rawMeta, err := json.Marshal(tools[0].Metadata)
	if err != nil || strings.Contains(string(rawMeta), "secret") || strings.Contains(string(rawMeta), "rawInput") {
		t.Fatalf("write tool metadata leaked private fields: %s (%v)", rawMeta, err)
	}
	if !tools[1].ObservedWorkspaceWriteItem || tools[1].Text != "" || tools[1].Name != "delete" || strings.Contains(tools[1].Name, "secret") {
		t.Fatalf("title-only delete tool = %#v, want sanitized ObservedWorkspaceWriteItem", tools[1])
	}
	if tools[2].ObservedWorkspaceWriteItem || tools[2].Name != "run_command" || tools[2].Text != "run_command (failed)" {
		t.Fatalf("command tool = %#v", tools[2])
	}
	if progress := eventsOfType(got, engine.EventProgress); len(progress) < 2 {
		t.Fatalf("progress events = %#v, want thinking + tool lifecycle progress", progress)
	}
	runner.assertRetired(t)
}

func TestACPEmptySelectionAckDoesNotReportStaleDefault(t *testing.T) {
	runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
		peer := newACPPeer(t, proc)
		peer.handshake(acpCaps{load: true, resume: true})
		peer.respond(peer.expectRequest("session/new"), agySessionResult("session-empty-ack", "gemini-4-neon", "high"))
		peer.respond(peer.expectRequest("session/set_config_option"), map[string]any{})
		prompt := peer.expectRequest("session/prompt")
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-empty-ack",
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "ok"},
		})
		peer.respond(prompt, map[string]any{"stopReason": "end_turn"})
	})

	session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir(), Model: "gemini-4-carbon"})
	events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "hi", Intent: engine.IntentInspect}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEvents(t, events, 2*time.Second)
	if models := eventsOfType(got, engine.EventModelReported); len(models) != 0 {
		t.Fatalf("model reported = %#v, want none on empty set_config_option ack", models)
	}
	runner.assertRetired(t)
}

func TestACPResumeReappliesModelAndEffortAndFallsBackToLoad(t *testing.T) {
	cwd := t.TempDir()
	runner := newFakeACPRunner(t,
		func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			req := peer.expectRequest("session/resume")
			if got := nestedString(req, "params", "sessionId"); got != "session-prev" {
				t.Fatalf("resume sessionId = %q", got)
			}
			// Simulate agy resetting resumed sessions back to default model before set_config_option.
			peer.respond(req, agySessionResult("session-prev", "gemini-4-neon", "high"))
			setModel := peer.expectRequest("session/set_config_option")
			if got := nestedString(setModel, "params", "value"); got != "gemini-4-carbon" {
				t.Fatalf("resumed model = %q", got)
			}
			peer.respond(setModel, map[string]any{"configOptions": agyConfigOptions("gemini-4-carbon", "high")})
			setEffort := peer.expectRequest("session/set_config_option")
			if got := nestedString(setEffort, "params", "value"); got != "low" {
				t.Fatalf("resumed effort = %q", got)
			}
			peer.respond(setEffort, map[string]any{"configOptions": agyConfigOptions("gemini-4-carbon", "low")})
			prompt := peer.expectRequest("session/prompt")
			peer.notify("session/update", map[string]any{
				"sessionId":     "session-prev",
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "resumed-via-resume"},
			})
			peer.respond(prompt, map[string]any{"stopReason": "end_turn"})
		},
		func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: false})
			req := peer.expectRequest("session/load")
			if got := nestedString(req, "params", "sessionId"); got != "session-prev" {
				t.Fatalf("load sessionId = %q", got)
			}
			peer.respond(req, agySessionResult("session-prev", "gemini-4-neon", "high"))
			peer.respond(peer.expectRequest("session/set_config_option"), map[string]any{"configOptions": agyConfigOptions("gemini-4-carbon", "high")})
			peer.respond(peer.expectRequest("session/set_config_option"), map[string]any{"configOptions": agyConfigOptions("gemini-4-carbon", "low")})
			prompt := peer.expectRequest("session/prompt")
			peer.notify("session/update", map[string]any{
				"sessionId":     "session-prev",
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "resumed-via-load"},
			})
			peer.respond(prompt, map[string]any{"stopReason": "end_turn"})
		},
	)

	backend := New(Options{Binary: "fake-agy"})
	session, err := backend.Resume(context.Background(), "session-prev", engine.SessionOpts{
		CWD:    cwd,
		Model:  "gemini-4-carbon",
		Effort: "low",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"resumed-via-resume", "resumed-via-load"} {
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "continue", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 2*time.Second)
		results := eventsOfType(got, engine.EventResultMessage)
		if len(results) != 1 || results[0].Text != want {
			t.Fatalf("results = %#v, want %q", results, want)
		}
		models := eventsOfType(got, engine.EventModelReported)
		if len(models) != 1 || models[0].ModelReported != "gemini-4-carbon" || models[0].EffortReported != "low" {
			t.Fatalf("models = %#v", models)
		}
	}
	runner.assertRetired(t)
}

func TestACPPromptOutlivesControlTimeout(t *testing.T) {
	driver := newACPDriver("fake-agy")
	driver.controlTimeout = 50 * time.Millisecond

	backend := &cliadapter.Backend{
		NameValue:      "agy",
		Binary:         "fake-agy",
		MinimumVersion: MinimumKnownGoodVersion,
		StreamSchema:   StreamSchema,
		Driver:         driver,
	}

	runner := newFakeACPRunner(t,
		func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-long", "gemini-4-neon", "high"))
			prompt := peer.expectRequest("session/prompt")
			// Longer than controlTimeout (50ms) so this catches any regression
			// where session/prompt is wrapped in the short control RPC timeout.
			time.Sleep(120 * time.Millisecond)
			peer.notify("session/update", map[string]any{
				"sessionId":     "session-long",
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "completed-after-control-window"},
			})
			peer.respond(prompt, map[string]any{"stopReason": "end_turn"})
		},
		func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			_ = peer.expectRequest("initialize")
			time.Sleep(150 * time.Millisecond)
		},
	)

	session, err := backend.Start(context.Background(), engine.SessionOpts{CWD: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "slow turn", Intent: engine.IntentInspect}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEvents(t, events, 2*time.Second)
	results := eventsOfType(got, engine.EventResultMessage)
	if len(results) != 1 || results[0].Text != "completed-after-control-window" {
		t.Fatalf("slow prompt failed: events=%#v", got)
	}

	// Verify initialize still honors controlTimeout.
	slowInitSession, err := backend.Start(context.Background(), engine.SessionOpts{CWD: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	events, err = turnWithFakeRunner(t, slowInitSession, engine.TurnInput{Prompt: "slow init", Intent: engine.IntentInspect}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got = collectEvents(t, events, 2*time.Second)
	terminals := eventsOfType(got, engine.EventTerminalError)
	if len(terminals) != 1 || !strings.Contains(terminals[0].Text, "initialize") {
		t.Fatalf("slow initialize terminal events = %#v, want initialize timeout", terminals)
	}
	if errors.Is(terminals[0].Err, context.DeadlineExceeded) {
		t.Fatalf("slow initialize wrapped context.DeadlineExceeded: %v", terminals[0].Err)
	}
	runner.assertRetired(t)
}

func TestACPProviderFailureFixtures(t *testing.T) {
	t.Run("unauthenticated", func(t *testing.T) {
		response := loadFixture(t, "testdata/unauthenticated-1.5.21.json")
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			req := peer.expectRequest("session/new")
			response["id"] = req["id"]
			peer.write(response)
			peer.expectStdinClose()
		})
		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "hi", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 2*time.Second)
		terminals := eventsOfType(got, engine.EventTerminalError)
		if len(terminals) != 1 {
			t.Fatalf("terminals = %#v", terminals)
		}
		var failure *engine.ProviderFailureError
		if !errors.As(terminals[0].Err, &failure) || failure.Evidence.Class != "authentication" || failure.Evidence.Code != "-32000" {
			t.Fatalf("provider failure = %#v", terminals[0].Err)
		}
		runner.assertRetired(t)
	})

	t.Run("invalid model", func(t *testing.T) {
		response := loadFixture(t, "testdata/invalid-model-1.5.21.json")
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-bad-model", "gemini-4-neon", "high"))
			req := peer.expectRequest("session/set_config_option")
			response["id"] = req["id"]
			peer.write(response)
			peer.expectStdinClose()
		})
		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir(), Model: "does-not-exist-model"})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "hi", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 2*time.Second)
		terminals := eventsOfType(got, engine.EventTerminalError)
		if len(terminals) != 1 {
			t.Fatalf("terminals = %#v", terminals)
		}
		var failure *engine.ProviderFailureError
		if !errors.As(terminals[0].Err, &failure) || failure.Evidence.Class != "model_unavailable" || failure.Evidence.Code != "-32602" {
			t.Fatalf("provider failure = %#v", terminals[0].Err)
		}
		if session.ID() != "session-bad-model" {
			t.Fatalf("session id = %q, want session-bad-model retained", session.ID())
		}
		runner.assertRetired(t)
	})

	t.Run("unsupported effort", func(t *testing.T) {
		response := loadFixture(t, "testdata/unsupported-effort-1.5.21.json")
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-bad-effort", "gemini-4-carbon", "high"))
			req := peer.expectRequest("session/set_config_option")
			response["id"] = req["id"]
			peer.write(response)
			peer.expectStdinClose()
		})
		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir(), Effort: "xhigh"})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "hi", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 2*time.Second)
		terminals := eventsOfType(got, engine.EventTerminalError)
		if len(terminals) != 1 {
			t.Fatalf("terminals = %#v", terminals)
		}
		var failure *engine.ProviderFailureError
		if !errors.As(terminals[0].Err, &failure) || failure.Evidence.Code != "-32602" || !strings.Contains(failure.Evidence.Message, "not offered") {
			t.Fatalf("provider failure = %#v", terminals[0].Err)
		}
		runner.assertRetired(t)
	})
}

func TestACPSteerInterruptContinueDiscardsPartialText(t *testing.T) {
	promptStarted := make(chan struct{})
	runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
		peer := newACPPeer(t, proc)
		peer.handshake(acpCaps{load: true, resume: true})
		peer.respond(peer.expectRequest("session/new"), agySessionResult("session-steer", "gemini-4-carbon", "low"))

		firstPrompt := peer.expectRequest("session/prompt")
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-steer",
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "discarded partial"},
		})
		close(promptStarted)

		cancelNotif := peer.expectNotification("session/cancel")
		if got := nestedString(cancelNotif, "params", "sessionId"); got != "session-steer" {
			t.Fatalf("cancel sessionId = %q", got)
		}
		peer.respond(firstPrompt, map[string]any{"stopReason": "cancelled"})

		secondPrompt := peer.expectRequest("session/prompt")
		if got := acpPromptText(secondPrompt); got != "finish with CODEWORD" {
			t.Fatalf("steer prompt = %q", got)
		}
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-steer",
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "CODEWORD"},
		})
		peer.respond(secondPrompt, map[string]any{"stopReason": "end_turn"})
		peer.expectStdinClose()
	})

	session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
	steerer, ok := session.(engine.Steerer)
	if !ok {
		t.Fatal("agy session does not implement engine.Steerer")
	}
	events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "original", Intent: engine.IntentInspect}, runner)
	if err != nil {
		t.Fatal(err)
	}
	<-promptStarted

	delivery, err := steerer.Steer(context.Background(), engine.SteerMessage{ID: "steer-1", Text: "finish with CODEWORD"})
	if err != nil {
		t.Fatalf("Steer failed: %v", err)
	}
	if delivery.Mechanism != engine.SteerMechanismInterruptContinue || !delivery.Confirmed {
		t.Fatalf("delivery = %+v", delivery)
	}

	got := collectEvents(t, events, 2*time.Second)
	results := eventsOfType(got, engine.EventResultMessage)
	if len(results) != 1 || results[0].Text != "CODEWORD" {
		t.Fatalf("results = %#v, want only steered final text", results)
	}
	if finals := eventsOfType(got, engine.EventTurnFinal); len(finals) != 1 {
		t.Fatalf("finals = %#v, want exactly 1", finals)
	}
	if terminals := eventsOfType(got, engine.EventTerminalError); len(terminals) != 0 {
		t.Fatalf("unexpected terminal errors: %#v", terminals)
	}
	runner.assertRetired(t)
}

func TestACPInterruptAndUnrequestedCancellation(t *testing.T) {
	t.Run("explicit interrupt emits empty result and cancels pending permission", func(t *testing.T) {
		promptStarted := make(chan struct{})
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-int", "gemini-4-carbon", "low"))
			prompt := peer.expectRequest("session/prompt")
			peer.notify("session/update", map[string]any{
				"sessionId":     "session-int",
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "partial"},
			})
			close(promptStarted)

			_ = peer.expectNotification("session/cancel")
			peer.serverRequest("perm-late", "session/request_permission", map[string]any{
				"options": []any{map[string]any{"optionId": "allow", "kind": "allow_once"}},
			})
			permResp := peer.expectResponse("perm-late")
			if got := nestedString(permResp, "result", "outcome", "outcome"); got != "cancelled" {
				t.Fatalf("late permission outcome = %q, want cancelled", got)
			}
			peer.respondAfterCancellation(prompt, map[string]any{"stopReason": "cancelled"})
		})

		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "work", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		<-promptStarted
		if err := session.Interrupt(context.Background()); err != nil {
			t.Fatalf("Interrupt: %v", err)
		}
		got := collectEvents(t, events, 2*time.Second)
		results := eventsOfType(got, engine.EventResultMessage)
		if len(results) != 1 || results[0].Text != "" {
			t.Fatalf("results = %#v, want empty result after cancel", results)
		}
		runner.assertRetired(t)
	})

	t.Run("unrequested cancellation wraps ErrTurnInterrupted", func(t *testing.T) {
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-unreq", "gemini-4-carbon", "low"))
			prompt := peer.expectRequest("session/prompt")
			peer.respond(prompt, map[string]any{"stopReason": "cancelled"})
		})

		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "work", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 2*time.Second)
		terminals := eventsOfType(got, engine.EventTerminalError)
		if len(terminals) != 1 || !errors.Is(terminals[0].Err, engine.ErrTurnInterrupted) {
			t.Fatalf("terminals = %#v, want ErrTurnInterrupted", terminals)
		}
		runner.assertRetired(t)
	})
}

func TestACPPendingToolFlushReverseRequestsAndOverlongFrame(t *testing.T) {
	t.Run("pending tool flushes on error and unknown server request gets -32601", func(t *testing.T) {
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-flush", "gemini-4-carbon", "low"))
			prompt := peer.expectRequest("session/prompt")

			peer.serverRequest("unknown-req", "antigravity/custom_prompt", map[string]any{})
			errResp := peer.expectResponse("unknown-req")
			if got := nestedString(errResp, "error", "code"); got != "-32601" {
				t.Fatalf("unknown request error = %#v, want -32601", errResp)
			}

			peer.serverRequest("perm-1", "session/request_permission", map[string]any{
				"options": []any{map[string]any{"optionId": "allow-1", "kind": "allow_once"}},
			})
			permResp := peer.expectResponse("perm-1")
			if got := nestedString(permResp, "result", "outcome", "optionId"); got != "allow-1" {
				t.Fatalf("permission response = %#v", permResp)
			}

			peer.notify("session/update", map[string]any{
				"sessionId":     "session-flush",
				"sessionUpdate": "tool_call",
				"toolCallId":    "pending-1",
				"name":          "run_command",
				"kind":          "execute",
				"status":        "in_progress",
			})
			peer.write(map[string]any{
				"jsonrpc": "2.0",
				"id":      prompt["id"],
				"error":   map[string]any{"code": -32603, "message": "internal error"},
			})
		})

		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "work", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 2*time.Second)
		tools := eventsOfType(got, engine.EventToolUse)
		if len(tools) != 1 || tools[0].Name != "run_command" {
			t.Fatalf("flushed tools = %#v, want 1 pending tool flushed on error", tools)
		}
		if terminals := eventsOfType(got, engine.EventTerminalError); len(terminals) != 1 {
			t.Fatalf("terminals = %#v, want 1", terminals)
		}
		runner.assertRetired(t)
	})

	t.Run("permission request without allow_once returns error instead of selecting allow_always", func(t *testing.T) {
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-perm-deny", "gemini-4-carbon", "low"))
			_ = peer.expectRequest("session/prompt")

			peer.serverRequest("perm-always", "session/request_permission", map[string]any{
				"options": []any{map[string]any{"optionId": "always-1", "kind": "allow_always"}},
			})
			permResp := peer.expectResponse("perm-always")
			if got := nestedString(permResp, "error", "code"); got != "-32602" {
				t.Fatalf("permission response = %#v, want -32602 error", permResp)
			}
			peer.expectStdinClose()
		})

		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "work", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 2*time.Second)
		terminals := eventsOfType(got, engine.EventTerminalError)
		if len(terminals) != 1 || !strings.Contains(terminals[0].Text, "allow_once") {
			t.Fatalf("terminals = %#v, want allow_once error", terminals)
		}
		runner.assertRetired(t)
	})

	t.Run("overlong frame wraps ErrTransportFrameTooLarge", func(t *testing.T) {
		runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
			peer := newACPPeer(t, proc)
			peer.handshake(acpCaps{load: true, resume: true})
			peer.respond(peer.expectRequest("session/new"), agySessionResult("session-overlong", "gemini-4-carbon", "low"))
			_ = peer.expectRequest("session/prompt")
			oversized := strings.Repeat("a", duplex.MaxJSONLineBytes+64)
			payload := []byte(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"session-overlong","update":{"sessionUpdate":"agent_message_chunk","content":{"text":"` + oversized + `"}}}}` + "\n")
			_, _ = proc.stdoutW.Write(payload)
		})

		session := startFakeAgySession(t, engine.SessionOpts{CWD: t.TempDir()})
		events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "work", Intent: engine.IntentInspect}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEvents(t, events, 30*time.Second)
		terminals := eventsOfType(got, engine.EventTerminalError)
		if len(terminals) != 1 || !errors.Is(terminals[0].Err, engine.ErrTransportFrameTooLarge) {
			t.Fatalf("terminals = %#v, want ErrTransportFrameTooLarge", terminals)
		}
		runner.assertRetired(t)
	})
}

func startFakeAgySession(t *testing.T, opts engine.SessionOpts) engine.Session {
	t.Helper()
	session, err := New(Options{Binary: "fake-agy"}).Start(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func turnWithFakeRunner(t *testing.T, session engine.Session, input engine.TurnInput, runner command.Runner) (<-chan engine.Event, error) {
	t.Helper()
	type runnerSession interface {
		TurnWithRunner(context.Context, engine.TurnInput, command.Runner) (<-chan engine.Event, error)
	}
	rs, ok := session.(runnerSession)
	if !ok {
		t.Fatalf("session %T does not support TurnWithRunner", session)
	}
	return rs.TurnWithRunner(context.Background(), input, runner)
}

func collectEvents(t *testing.T, events <-chan engine.Event, timeout time.Duration) []engine.Event {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var out []engine.Event
	for {
		select {
		case event, ok := <-events:
			if !ok {
				return out
			}
			out = append(out, event)
		case <-timer.C:
			t.Fatalf("timed out waiting for events; collected %d", len(out))
		}
	}
}

func eventsOfType(events []engine.Event, typ string) []engine.Event {
	var result []engine.Event
	for _, event := range events {
		if event.Type == typ {
			result = append(result, event)
		}
	}
	return result
}

func loadFixture(t *testing.T, path string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	return decoded
}

type acpPeerFunc func(*testing.T, *fakeACPProcess, command.ExecSpec)

type fakeACPRunner struct {
	t *testing.T

	mu        sync.Mutex
	peers     []acpPeerFunc
	specs     []command.ExecSpec
	processes []*fakeACPProcess
}

func newFakeACPRunner(t *testing.T, peers ...acpPeerFunc) *fakeACPRunner {
	t.Helper()
	return &fakeACPRunner{t: t, peers: append([]acpPeerFunc(nil), peers...)}
}

func (r *fakeACPRunner) Start(_ context.Context, spec command.ExecSpec) (command.RunningCommand, error) {
	r.mu.Lock()
	if len(r.peers) == 0 {
		r.mu.Unlock()
		return nil, errors.New("unexpected fake ACP start")
	}
	peer := r.peers[0]
	r.peers = r.peers[1:]
	r.specs = append(r.specs, spec)
	proc := newFakeACPProcess()
	r.processes = append(r.processes, proc)
	r.mu.Unlock()

	go func() {
		defer proc.closeOutputs()
		defer proc.finish(command.ExitObservation{Exited: true, Code: 0}, nil)
		peer(r.t, proc, spec)
	}()
	return proc, nil
}

func (r *fakeACPRunner) lastSpec() command.ExecSpec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.specs) == 0 {
		return command.ExecSpec{}
	}
	return r.specs[len(r.specs)-1]
}

func (r *fakeACPRunner) assertRetired(t *testing.T) {
	t.Helper()
	r.mu.Lock()
	processes := append([]*fakeACPProcess(nil), r.processes...)
	r.mu.Unlock()
	for _, process := range processes {
		select {
		case <-process.waitCh:
		case <-time.After(2 * time.Second):
			t.Fatal("fake ACP process did not retire")
		}
	}
}

type fakeACPProcess struct {
	stdinR  *io.PipeReader
	stdinW  *trackedACPPipeWriter
	stdoutR *io.PipeReader
	stdoutW *io.PipeWriter
	stderrR *io.PipeReader
	stderrW *io.PipeWriter

	waitCh      chan struct{}
	finishOnce  sync.Once
	outputsOnce sync.Once
	exit        command.ExitObservation
	waitErr     error
	stdinClosed atomic.Bool
}

func newFakeACPProcess() *fakeACPProcess {
	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	process := &fakeACPProcess{
		stdinR:  stdinR,
		stdoutR: stdoutR,
		stdoutW: stdoutW,
		stderrR: stderrR,
		stderrW: stderrW,
		waitCh:  make(chan struct{}),
	}
	process.stdinW = &trackedACPPipeWriter{PipeWriter: stdinW, closed: &process.stdinClosed}
	return process
}

func (p *fakeACPProcess) Stdin() io.WriteCloser           { return p.stdinW }
func (p *fakeACPProcess) Stdout() io.ReadCloser           { return p.stdoutR }
func (p *fakeACPProcess) Stderr() io.ReadCloser           { return p.stderrR }
func (p *fakeACPProcess) Interrupt(context.Context) error { return nil }

func (p *fakeACPProcess) Wait(ctx context.Context) (command.ExitObservation, error) {
	select {
	case <-p.waitCh:
		return p.exit, p.waitErr
	case <-ctx.Done():
		return command.ExitObservation{}, ctx.Err()
	}
}

func (p *fakeACPProcess) finish(exit command.ExitObservation, err error) {
	p.finishOnce.Do(func() {
		p.exit = exit
		p.waitErr = err
		close(p.waitCh)
	})
}

func (p *fakeACPProcess) closeOutputs() {
	p.outputsOnce.Do(func() {
		_ = p.stdoutW.Close()
		_ = p.stderrW.Close()
	})
}

type trackedACPPipeWriter struct {
	*io.PipeWriter
	closed *atomic.Bool
}

func (w *trackedACPPipeWriter) Close() error {
	w.closed.Store(true)
	return w.PipeWriter.Close()
}

type acpCaps struct {
	load   bool
	resume bool
}

func TestACPSettledIdlePromptCompletesWithStreamedText(t *testing.T) {
	driver := newACPDriver("fake-agy")
	driver.idleTimeout = 100 * time.Millisecond
	backend := &cliadapter.Backend{
		NameValue:      "agy",
		Binary:         "fake-agy",
		MinimumVersion: MinimumKnownGoodVersion,
		StreamSchema:   StreamSchema,
		Driver:         driver,
	}
	runner := newFakeACPRunner(t, func(t *testing.T, proc *fakeACPProcess, _ command.ExecSpec) {
		peer := newACPPeer(t, proc)
		peer.handshake(acpCaps{load: true, resume: true})
		peer.respond(peer.expectRequest("session/new"), agySessionResult("session-idle", "gemini-4-neon", "high"))
		_ = peer.expectRequest("session/prompt")
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-idle",
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-slow",
			"name":          "run_command",
			"status":        "in_progress",
		})
		time.Sleep(250 * time.Millisecond)
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-idle",
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-slow",
			"status":        "completed",
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-idle",
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "final report"},
		})
		peer.notify("session/update", map[string]any{
			"sessionId":     "session-idle",
			"sessionUpdate": "usage_update",
			"used":          10,
			"size":          100,
		})
		peer.expectNotification("session/cancel")
	})

	session, err := backend.Start(context.Background(), engine.SessionOpts{CWD: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	events, err := turnWithFakeRunner(t, session, engine.TurnInput{Prompt: "review", Intent: engine.IntentInspect}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEvents(t, events, 2*time.Second)
	results := eventsOfType(got, engine.EventResultMessage)
	if len(results) != 1 || results[0].Text != "final report" {
		t.Fatalf("settled idle prompt events = %#v", got)
	}
	if terminals := eventsOfType(got, engine.EventTerminalError); len(terminals) != 0 {
		t.Fatalf("unexpected terminal errors: %#v", terminals)
	}
}

type acpPeer struct {
	t       *testing.T
	proc    *fakeACPProcess
	scanner *bufio.Scanner
}

func newACPPeer(t *testing.T, proc *fakeACPProcess) *acpPeer {
	t.Helper()
	scanner := bufio.NewScanner(proc.stdinR)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	return &acpPeer{t: t, proc: proc, scanner: scanner}
}

func (p *acpPeer) handshake(caps acpCaps) {
	p.t.Helper()
	initialize := p.expectRequest("initialize")
	params, _ := initialize["params"].(map[string]any)
	if got := protocolVersion(params["protocolVersion"]); got != 1 {
		p.t.Fatalf("initialize protocolVersion = %d", got)
	}
	if got := nestedString(initialize, "params", "clientInfo", "name"); got != "agentbus" {
		p.t.Fatalf("initialize clientInfo.name = %q", got)
	}
	if got := nestedString(initialize, "params", "clientInfo", "version"); got != StreamSchema {
		p.t.Fatalf("initialize clientInfo.version = %q", got)
	}
	sessionCaps := map[string]any{}
	if caps.resume {
		sessionCaps["resume"] = map[string]any{}
	}
	if caps.load {
		sessionCaps["load"] = map[string]any{}
	}
	p.respond(initialize, map[string]any{
		"protocolVersion": 1,
		"agentCapabilities": map[string]any{
			"loadSession":         caps.load,
			"sessionCapabilities": sessionCaps,
		},
	})
}

func (p *acpPeer) expectRequest(method string) map[string]any {
	p.t.Helper()
	frame := p.readFrame()
	if got := firstString(frame, "method"); got != method {
		p.t.Fatalf("client method = %q, want %q in %#v", got, method, frame)
	}
	if _, ok := frame["id"]; !ok {
		p.t.Fatalf("request %s missing id: %#v", method, frame)
	}
	return frame
}

func (p *acpPeer) expectNotification(method string) map[string]any {
	p.t.Helper()
	frame := p.readFrame()
	if got := firstString(frame, "method"); got != method {
		p.t.Fatalf("client notification = %q, want %q in %#v", got, method, frame)
	}
	if _, ok := frame["id"]; ok {
		p.t.Fatalf("notification %s unexpectedly has id: %#v", method, frame)
	}
	return frame
}

func (p *acpPeer) expectResponse(id string) map[string]any {
	p.t.Helper()
	frame := p.readFrame()
	if got := requestIDKey(frame["id"]); got != id {
		p.t.Fatalf("response id = %q, want %q in %#v", got, id, frame)
	}
	if _, ok := frame["method"]; ok {
		p.t.Fatalf("response unexpectedly has method: %#v", frame)
	}
	return frame
}

func (p *acpPeer) expectStdinClose() {
	p.t.Helper()
	if p.scanner.Scan() {
		p.t.Fatalf("unexpected client frame: %q", p.scanner.Text())
	}
	if err := p.scanner.Err(); err != nil {
		p.t.Fatalf("read stdin: %v", err)
	}
	if !p.proc.stdinClosed.Load() {
		p.t.Fatal("stdin reached EOF without Close")
	}
}

func (p *acpPeer) respond(request map[string]any, result any) {
	p.write(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": result})
}

func (p *acpPeer) respondAfterCancellation(request map[string]any, result any) {
	p.t.Helper()
	payload, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": result})
	if err != nil {
		p.t.Fatal(err)
	}
	if _, err := p.proc.stdoutW.Write(append(payload, '\n')); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		p.t.Fatalf("write cancelled response: %v", err)
	}
}

func (p *acpPeer) notify(method string, params map[string]any) {
	p.write(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

func (p *acpPeer) serverRequest(id, method string, params map[string]any) {
	p.write(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

func (p *acpPeer) readFrame() map[string]any {
	p.t.Helper()
	if !p.scanner.Scan() {
		p.t.Fatalf("missing client frame: %v", p.scanner.Err())
	}
	var frame map[string]any
	if err := json.Unmarshal(p.scanner.Bytes(), &frame); err != nil {
		p.t.Fatalf("decode client frame %q: %v", p.scanner.Text(), err)
	}
	return frame
}

func (p *acpPeer) write(value any) {
	p.t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		p.t.Fatal(err)
	}
	payload = append(payload, '\n')
	if _, err := p.proc.stdoutW.Write(payload); err != nil {
		p.t.Fatalf("write server frame: %v", err)
	}
}

func agyConfigOptions(model, effort string) []any {
	options := []any{
		map[string]any{
			"id":           "model",
			"category":     "model",
			"currentValue": model,
		},
	}
	if effort != "" {
		options = append(options, map[string]any{
			"id":           "thought_level",
			"category":     "thought_level",
			"currentValue": effort,
		})
	}
	return options
}

func agySessionResult(sessionID, model, effort string) map[string]any {
	return map[string]any{
		"sessionId":     sessionID,
		"configOptions": agyConfigOptions(model, effort),
	}
}

func acpPromptText(request map[string]any) string {
	params, _ := request["params"].(map[string]any)
	items := anySlice(params["prompt"])
	var out strings.Builder
	for _, item := range items {
		block, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if text, ok := block["text"].(string); ok {
			out.WriteString(text)
		}
	}
	return out.String()
}

func nestedString(object map[string]any, path ...string) string {
	current := object
	for index, key := range path {
		if index == len(path)-1 {
			return firstString(current, key)
		}
		next, _ := current[key].(map[string]any)
		current = next
	}
	return ""
}
