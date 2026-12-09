package claudecli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/engine/adapter/internal/cliadapter"
	"github.com/charlesnpx/agentbus/engine/command"
)

func TestClaudeStreamJSONArgvForBothIntents(t *testing.T) {
	cwd := t.TempDir()
	runner := newFakeClaudeRunner(t,
		func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("inspect")
			peer.emitSystem("session-inspect", "claude-sonnet")
			peer.emitResult("success", false, "inspect done")
		},
		func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("repair")
			peer.emitSystem("session-edit", "claude-sonnet")
			peer.emitResult("success", false, "edit done")
		},
	)

	session := startFakeClaudeSession(t, engine.SessionOpts{CWD: cwd, Model: "sonnet", Effort: "max"})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "inspect"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	_ = collectEventsWithTimeout(t, events, 2*time.Second)
	inspectSpec := runner.specAt(0)
	if inspectSpec.Dir != cwd {
		t.Fatalf("dir = %q, want %q", inspectSpec.Dir, cwd)
	}
	assertContainsArg(t, inspectSpec.Argv, "-p")
	assertArgValue(t, inspectSpec.Argv, "--input-format", "stream-json")
	assertArgValue(t, inspectSpec.Argv, "--output-format", "stream-json")
	assertContainsArg(t, inspectSpec.Argv, "--verbose")
	assertArgValue(t, inspectSpec.Argv, "--model", "sonnet")
	assertArgValue(t, inspectSpec.Argv, "--effort", "max")
	assertNotContainsArg(t, inspectSpec.Argv, "--allowedTools")
	assertNotContainsArg(t, inspectSpec.Argv, "--disallowedTools")
	assertNotContainsArg(t, inspectSpec.Argv, "--strict-mcp-config")
	assertNotContainsArg(t, inspectSpec.Argv, "--permission-mode")
	assertNotContainsArg(t, inspectSpec.Argv, "--cwd")
	assertNotContainsArg(t, inspectSpec.Argv, "--replay-user-messages")
	assertContainsArg(t, inspectSpec.Argv, "--include-partial-messages")
	assertContainsArg(t, inspectSpec.Argv, "--dangerously-skip-permissions")

	session = startFakeClaudeSession(t, engine.SessionOpts{CWD: cwd})
	events, err = turnWithRunner(t, session, engine.TurnInput{Prompt: "repair", Intent: engine.IntentEdit}, runner)
	if err != nil {
		t.Fatal(err)
	}
	_ = collectEventsWithTimeout(t, events, 2*time.Second)
	editSpec := runner.specAt(1)
	assertContainsArg(t, editSpec.Argv, "--dangerously-skip-permissions")
	assertNotContainsArg(t, editSpec.Argv, "--allowedTools")
	assertNotContainsArg(t, editSpec.Argv, "--disallowedTools")
	assertNotContainsArg(t, editSpec.Argv, "--permission-mode")
}

func TestClaudeInitializeOrderingAndTimeoutFailure(t *testing.T) {
	t.Run("awaits initialize response before user message", func(t *testing.T) {
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			init := peer.expectControlRequest("initialize")
			assertRequestFieldNull(t, init, "hooks")
			next := peer.startReadFrame()
			select {
			case frame := <-next:
				t.Fatalf("client sent frame before initialize response: %#v", frame.obj)
			case <-time.After(25 * time.Millisecond):
			}
			peer.respondControlSuccess(init, map[string]any{"ok": true})
			user := peer.receiveFrame(next, 2*time.Second)
			peer.assertUser(user, "hello")
			peer.emitSystem("session-init", "claude-sonnet")
			peer.emitResult("success", false, "done")
		})

		session := startFakeClaudeSession(t, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		_ = collectEventsWithTimeout(t, events, 2*time.Second)
	})

	t.Run("initialize includes hooks null and interrupt omits hooks", func(t *testing.T) {
		ready := make(chan struct{})
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			init := peer.expectControlRequest("initialize")
			assertRequestFieldNull(t, init, "hooks")
			peer.respondControlSuccess(init, map[string]any{"ok": true})
			peer.expectUser("hello")
			close(ready)
			interrupt := peer.expectControlRequest("interrupt")
			assertRequestOmitsField(t, interrupt, "hooks")
			peer.emitResult("success", false, "done")
		})

		session := startFakeClaudeSession(t, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ready:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for fake claude to receive user message")
		}
		native, ok := session.(interface {
			NativeInterrupt(context.Context) (bool, error)
		})
		if !ok {
			t.Fatal("session does not support NativeInterrupt")
		}
		if _, err := native.NativeInterrupt(context.Background()); err != nil {
			t.Fatal(err)
		}
		got := collectEventsWithTimeout(t, events, 2*time.Second)
		if containsEventType(got, engine.EventResultMessage) {
			t.Fatalf("events = %#v, explicit interrupt must not emit a result", got)
		}
	})

	t.Run("answers control request before initialize response and keeps waiting", func(t *testing.T) {
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			init := peer.expectControlRequest("initialize")
			peer.emitControlRequest("tool-before-init", "can_use_tool")
			toolResponse := peer.expectControlResponse("tool-before-init")
			if got := nestedString(toolResponse, "response", "response", "behavior"); got != "allow" {
				t.Fatalf("can_use_tool response = %#v, want behavior allow", toolResponse)
			}

			next := peer.startReadFrame()
			select {
			case frame := <-next:
				t.Fatalf("client sent frame before initialize response: %#v", frame.obj)
			case <-time.After(25 * time.Millisecond):
			}
			peer.respondControlSuccess(init, map[string]any{"ok": true})
			user := peer.receiveFrame(next, 2*time.Second)
			peer.assertUser(user, "hello")
			peer.emitSystem("session-init-control", "claude-sonnet")
			peer.emitResult("success", false, "done")
		})

		session := startFakeClaudeSession(t, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEventsWithTimeout(t, events, 2*time.Second)
		if !containsEvent(got, engine.EventResultMessage, "done") {
			t.Fatalf("events = %#v, want successful result after initialize control request", got)
		}
	})

	t.Run("defers unmatched control response before initialize response", func(t *testing.T) {
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			init := peer.expectControlRequest("initialize")
			peer.write(map[string]any{
				"type": "control_response",
				"response": map[string]any{
					"subtype":    "success",
					"request_id": "interrupt-before-init",
					"response":   map[string]any{"ok": true},
				},
			})
			peer.respondControlSuccess(init, map[string]any{"ok": true})
			peer.expectUser("hello")
			peer.emitResult("success", false, "done")
		})

		session := startFakeClaudeSession(t, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEventsWithTimeout(t, events, 2*time.Second)
		if !containsEvent(got, engine.EventResultMessage, "done") {
			t.Fatalf("events = %#v, want successful result after unmatched pre-init control response", got)
		}
	})

	t.Run("terminates when unmatched pre-init control response is followed by close", func(t *testing.T) {
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.expectControlRequest("initialize")
			peer.write(map[string]any{
				"type": "control_response",
				"response": map[string]any{
					"subtype":    "success",
					"request_id": "interrupt-before-init",
					"response":   map[string]any{"ok": true},
				},
			})
		})

		session := startFakeClaudeSession(t, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEventsWithTimeout(t, events, 2*time.Second)
		if !containsEvent(got, engine.EventTerminalError, "backend exited before turn completed") {
			t.Fatalf("events = %#v, want terminal backend-exited error after unmatched pre-init control response", got)
		}
	})

	t.Run("fails when initialize response is absent", func(t *testing.T) {
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.expectControlRequest("initialize")
			next := peer.startReadFrame()
			select {
			case frame := <-next:
				if frame.err != nil {
					t.Fatalf("read client frame: %v", frame.err)
				}
				if frame.obj != nil {
					t.Fatalf("client sent frame without initialize response: %#v", frame.obj)
				}
			case <-time.After(250 * time.Millisecond):
				t.Fatal("client stdin stayed open after initialize timeout")
			}
		})

		session := startFakeClaudeSessionWithInitializeTimeout(t, 15*time.Millisecond, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		got := collectEventsWithTimeout(t, events, 2*time.Second)
		if !containsEvent(got, engine.EventTerminalError, "claude initialize was not acknowledged within 15ms") {
			t.Fatalf("events = %#v, want terminal initialize timeout error", got)
		}
		if containsEventType(got, engine.EventResultMessage) {
			t.Fatalf("events = %#v, did not want result after initialize timeout", got)
		}
	})
}

func TestClaudeSteerInterruptContinueKeepsOneLogicalTurn(t *testing.T) {
	ready := make(chan struct{})
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("initial prompt")
		close(ready)
		for _, followup := range []string{"first direction", "second direction"} {
			interrupt := peer.expectControlRequest("interrupt")
			request, ok := firstMap(interrupt, "request")
			if !ok || len(request) != 1 {
				t.Fatalf("interrupt request = %#v, want only subtype", interrupt["request"])
			}
			peer.emitResult("interrupted", true, "discarded interrupted result")
			peer.respondControlSuccess(interrupt, map[string]any{})
			peer.expectUser(followup)
		}
		peer.emitResult("success", false, "resumed final")
	})
	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "initial prompt"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial Claude user message")
	}
	steerer := requireClaudeSteerer(t, session)
	for _, msg := range []engine.SteerMessage{
		{ID: "first", Text: "first direction"},
		{ID: "second", Text: "second direction"},
	} {
		delivery, err := steerer.Steer(context.Background(), msg)
		if err != nil {
			t.Fatalf("Steer(%q): %v", msg.ID, err)
		}
		if delivery.Mechanism != engine.SteerMechanismInterruptContinue || !delivery.Confirmed {
			t.Fatalf("Steer(%q) delivery = %#v, want confirmed interrupt_continue", msg.ID, delivery)
		}
	}

	got := collectEventsWithTimeout(t, events, 2*time.Second)
	results := eventsOfType(got, engine.EventResultMessage)
	if len(results) != 1 || results[0].Text != "resumed final" {
		t.Fatalf("result events = %#v, want only the resumed result", results)
	}
	if containsEventType(got, engine.EventTerminalError) {
		t.Fatalf("events = %#v, interrupted segment leaked a terminal error", got)
	}
	finals := eventsOfType(got, engine.EventTurnFinal)
	if len(finals) != 1 || got[len(got)-1].Type != engine.EventTurnFinal {
		t.Fatalf("TurnFinal events = %#v, want exactly one final event", finals)
	}
	if _, err := steerer.Steer(context.Background(), engine.SteerMessage{ID: "late", Text: "too late"}); !errors.Is(err, engine.ErrSteerNotActive) {
		t.Fatalf("post-turn Steer error = %v, want ErrSteerNotActive", err)
	}
}

func TestClaudeSteerSettledOutcomeWinsAfterStreamDone(t *testing.T) {
	stream := &claudeStream{done: make(chan struct{})}
	close(stream.done)
	for _, name := range []string{"acknowledgement", "delivery"} {
		t.Run(name, func(t *testing.T) {
			outcome := make(chan error, 1)
			outcome <- nil
			err, settled := stream.outcomeAfterDone(outcome)
			if !settled || err != nil {
				t.Fatalf("outcomeAfterDone = (%v, %t), want recorded success", err, settled)
			}
		})
	}
	if err, settled := stream.outcomeAfterDone(make(chan error, 1)); settled || !errors.Is(err, engine.ErrSteerNotActive) {
		t.Fatalf("unsettled outcomeAfterDone = (%v, %t), want ErrSteerNotActive", err, settled)
	}
}

func TestClaudeSteerHandlesResultBeforeInterruptAcknowledgement(t *testing.T) {
	t.Run("interrupted result is withheld when acknowledgement fails", func(t *testing.T) {
		ready := make(chan struct{})
		interruptSeen := make(chan struct{})
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("initial prompt")
			close(ready)
			interrupt := peer.expectControlRequest("interrupt")
			close(interruptSeen)
			peer.emitResult("interrupted", true, "internal interruption")
			peer.write(map[string]any{
				"type": "control_response",
				"response": map[string]any{
					"subtype":    "error",
					"request_id": firstString(interrupt, "request_id"),
					"error":      map[string]any{"message": "interrupt rejected"},
				},
			})
			peer.expectNoClientFrame(2 * time.Second)
		})
		session := startFakeClaudeSession(t, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "initial prompt"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ready:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial Claude user message")
		}
		steerer := requireClaudeSteerer(t, session)
		steerDone := make(chan error, 1)
		go func() {
			_, err := steerer.Steer(context.Background(), engine.SteerMessage{ID: "held-error", Text: "follow up"})
			steerDone <- err
		}()
		select {
		case <-interruptSeen:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for interrupt request")
		}
		select {
		case err := <-steerDone:
			if err == nil || !strings.Contains(err.Error(), "interrupt rejected") {
				t.Fatalf("Steer error = %v, want the interrupt acknowledgement failure", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Steer did not finish after rejected interrupt acknowledgement")
		}
		got := collectEventsWithTimeout(t, events, 2*time.Second)
		if containsEvent(got, engine.EventTerminalError, "internal interruption") || containsEventType(got, engine.EventResultMessage) {
			t.Fatalf("events = %#v, internal interruption must not be exposed", got)
		}
		if !containsEvent(got, engine.EventTerminalError, "interrupt rejected") {
			t.Fatalf("events = %#v, want the interrupt acknowledgement failure", got)
		}
	})

	t.Run("normal success remains the logical result", func(t *testing.T) {
		ready := make(chan struct{})
		interruptSeen := make(chan struct{})
		runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("initial prompt")
			close(ready)
			peer.expectControlRequest("interrupt")
			close(interruptSeen)
			peer.emitResult("success", false, "original completion")
			peer.expectNoClientFrame(2 * time.Second)
		})
		session := startFakeClaudeSession(t, engine.SessionOpts{})
		events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "initial prompt"}, runner)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ready:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial Claude user message")
		}
		steerer := requireClaudeSteerer(t, session)
		steerDone := make(chan error, 1)
		go func() {
			_, err := steerer.Steer(context.Background(), engine.SteerMessage{ID: "normal-result", Text: "must not be sent"})
			steerDone <- err
		}()
		select {
		case <-interruptSeen:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for interrupt request")
		}
		select {
		case err := <-steerDone:
			if err == nil || !strings.Contains(err.Error(), "not acknowledged") {
				t.Fatalf("Steer error = %v, want not-delivered outcome", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Steer did not settle after the original result")
		}
		got := collectEventsWithTimeout(t, events, 2*time.Second)
		if resultText(got) != "original completion" || len(eventsOfType(got, engine.EventResultMessage)) != 1 {
			t.Fatalf("events = %#v, want the original result only", got)
		}
		if containsEventType(got, engine.EventTerminalError) {
			t.Fatalf("events = %#v, original success must not become a terminal error", got)
		}
	})
}

func TestClaudeExplicitInterruptAbandonsPendingSteer(t *testing.T) {
	ready := make(chan struct{})
	steerInterruptSeen := make(chan struct{})
	nativeInterruptSeen := make(chan struct{})
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("initial prompt")
		close(ready)
		steerInterrupt := peer.expectControlRequest("interrupt")
		close(steerInterruptSeen)
		peer.expectControlRequest("interrupt")
		close(nativeInterruptSeen)
		peer.respondControlSuccess(steerInterrupt, map[string]any{})
		peer.emitResult("interrupted", true, "interrupted segment")
		peer.expectNoClientFrame(2 * time.Second)
	})
	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "initial prompt"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial Claude user message")
	}
	steerDone := make(chan error, 1)
	steerer := requireClaudeSteerer(t, session)
	go func() {
		_, err := steerer.Steer(context.Background(), engine.SteerMessage{ID: "pending", Text: "must be dropped"})
		steerDone <- err
	}()
	select {
	case <-steerInterruptSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for steer interrupt request")
	}
	native, ok := session.(interface {
		NativeInterrupt(context.Context) (bool, error)
	})
	if !ok {
		t.Fatal("session does not support NativeInterrupt")
	}
	nativeDone := make(chan error, 1)
	go func() {
		settled, err := native.NativeInterrupt(context.Background())
		if err == nil && !settled {
			err = errors.New("native interrupt returned unsettled")
		}
		nativeDone <- err
	}()
	select {
	case <-nativeInterruptSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for explicit interrupt request")
	}
	select {
	case err := <-steerDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Steer error = %v, want cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending Steer did not settle after explicit interrupt")
	}
	select {
	case err := <-nativeDone:
		if err != nil {
			t.Fatalf("NativeInterrupt: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NativeInterrupt did not settle after turn retirement")
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if containsEventType(got, engine.EventResultMessage) {
		t.Fatalf("events = %#v, explicit cancellation must not emit a result", got)
	}
}

func TestClaudeSteerRejectedInterruptDoesNotSendFollowup(t *testing.T) {
	ready := make(chan struct{})
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("initial prompt")
		close(ready)
		interrupt := peer.expectControlRequest("interrupt")
		peer.write(map[string]any{
			"type": "control_response",
			"response": map[string]any{
				"subtype":    "error",
				"request_id": firstString(interrupt, "request_id"),
				"error":      map[string]any{"message": "interrupt rejected"},
			},
		})
		peer.emitResult("success", false, "original completed result")
	})
	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "initial prompt"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial Claude user message")
	}
	steerer := requireClaudeSteerer(t, session)
	if delivery, err := steerer.Steer(context.Background(), engine.SteerMessage{ID: "rejected", Text: "do not send"}); err == nil || strings.Contains(delivery.Mechanism, engine.SteerMechanismInterruptContinue) {
		t.Fatalf("Steer = (%#v, %v), want an error and no confirmed delivery", delivery, err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if len(eventsOfType(got, engine.EventResultMessage)) != 1 || resultText(got) != "original completed result" {
		t.Fatalf("events = %#v, want the original completed result after rejected interrupt", got)
	}
	if len(eventsOfType(got, engine.EventTurnFinal)) != 1 {
		t.Fatalf("TurnFinal events = %#v, want exactly one", eventsOfType(got, engine.EventTurnFinal))
	}
}

func TestClaudeSteerMissingAcknowledgementDoesNotSendFollowup(t *testing.T) {
	ready := make(chan struct{})
	interruptSeen := make(chan struct{})
	sendResult := make(chan struct{})
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("initial prompt")
		close(ready)
		peer.expectControlRequest("interrupt")
		close(interruptSeen)
		<-sendResult
		peer.emitResult("interrupted", true, "must not become final")
		peer.expectNoClientFrame(2 * time.Second)
	})
	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "initial prompt"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial Claude user message")
	}
	steerer := requireClaudeSteerer(t, session)
	steerCtx, cancelSteer := context.WithCancel(context.Background())
	steerDone := make(chan error, 1)
	go func() {
		_, err := steerer.Steer(steerCtx, engine.SteerMessage{ID: "unacked", Text: "must not send"})
		steerDone <- err
	}()
	select {
	case <-interruptSeen:
	case <-time.After(2 * time.Second):
		cancelSteer()
		t.Fatal("timed out waiting for interrupt request")
	}
	cancelSteer()
	select {
	case err := <-steerDone:
		if err == nil || !strings.Contains(err.Error(), "interrupt was not acknowledged") {
			t.Fatalf("Steer error = %v, want missing acknowledgement error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Steer did not return after its context was canceled")
	}
	close(sendResult)
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if len(eventsOfType(got, engine.EventResultMessage)) != 0 {
		t.Fatalf("events = %#v, want no interrupted result", got)
	}
	if len(eventsOfType(got, engine.EventTurnFinal)) != 1 {
		t.Fatalf("TurnFinal events = %#v, want exactly one", eventsOfType(got, engine.EventTurnFinal))
	}
}

func TestClaudeCancelWhileSteerPendingDropsContinuation(t *testing.T) {
	ready := make(chan struct{})
	interruptSeen := make(chan struct{})
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("initial prompt")
		close(ready)
		peer.expectControlRequest("interrupt")
		close(interruptSeen)
		peer.expectNoClientFrame(2 * time.Second)
	})
	session := startFakeClaudeSession(t, engine.SessionOpts{})
	turnCtx, cancelTurn := context.WithCancel(context.Background())
	turner, ok := session.(interface {
		TurnWithRunner(context.Context, engine.TurnInput, command.Runner) (<-chan engine.Event, error)
	})
	if !ok {
		t.Fatal("Claude session does not support TurnWithRunner")
	}
	events, err := turner.TurnWithRunner(turnCtx, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "initial prompt"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		cancelTurn()
		t.Fatal("timed out waiting for initial Claude user message")
	}
	steerer := requireClaudeSteerer(t, session)
	steerDone := make(chan error, 1)
	go func() {
		_, err := steerer.Steer(context.Background(), engine.SteerMessage{ID: "pending", Text: "must be dropped"})
		steerDone <- err
	}()
	select {
	case <-interruptSeen:
	case <-time.After(2 * time.Second):
		cancelTurn()
		t.Fatal("timed out waiting for interrupt request")
	}
	cancelTurn()
	select {
	case err := <-steerDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Steer error = %v, want context cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending Steer did not finish after turn cancellation")
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if len(eventsOfType(got, engine.EventResultMessage)) != 0 {
		t.Fatalf("events = %#v, want no result after cancellation", got)
	}
	finals := eventsOfType(got, engine.EventTurnFinal)
	if len(finals) != 1 || finals[0].TurnFinal == nil || !finals[0].TurnFinal.Canceled {
		t.Fatalf("TurnFinal events = %#v, want one canceled TurnFinal", finals)
	}
}

func TestClaudeResultStatusMapping(t *testing.T) {
	tests := []struct {
		name       string
		emitResult func(*claudePeer)
		wantType   string
		wantText   string
		wantResult string
	}{
		{
			name: "success uses explicit result text",
			emitResult: func(peer *claudePeer) {
				peer.emitAssistant("partial", "Bash", map[string]any{"command": "echo partial"})
				peer.emitResult("success", false, "answer")
			},
			wantType: engine.EventResultMessage, wantText: "answer", wantResult: "answer",
		},
		{
			name: "is_error errors array",
			emitResult: func(peer *claudePeer) {
				peer.write(map[string]any{
					"type":     "result",
					"subtype":  "success",
					"is_error": true,
					"errors":   []any{"rate limited", "retry later"},
				})
			},
			wantType: engine.EventTerminalError, wantText: "rate limited; retry later",
		},
		{
			name: "error subtype",
			emitResult: func(peer *claudePeer) {
				peer.emitResult("error_during_execution", false, "execution failed")
			},
			wantType: engine.EventTerminalError, wantText: "execution failed",
		},
		{
			name: "missing subtype fails closed",
			emitResult: func(peer *claudePeer) {
				peer.write(map[string]any{
					"type":     "result",
					"is_error": false,
					"result":   "answer",
				})
			},
			wantType: engine.EventTerminalError, wantText: "answer",
		},
		{
			name: "success without result text fails closed",
			emitResult: func(peer *claudePeer) {
				peer.emitAssistant("partial", "Bash", map[string]any{"command": "echo partial"})
				peer.write(map[string]any{
					"type":     "result",
					"subtype":  "success",
					"is_error": false,
					"errors":   []any{"missing result"},
				})
			},
			wantType: engine.EventTerminalError, wantText: "missing result",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
				peer := newClaudePeer(t, proc)
				peer.handshake()
				peer.expectUser("hello")
				peer.emitSystem("session-result", "claude-sonnet")
				test.emitResult(peer)
			})

			session := startFakeClaudeSession(t, engine.SessionOpts{})
			events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "hello"}, runner)
			if err != nil {
				t.Fatal(err)
			}
			got := collectEventsWithTimeout(t, events, 2*time.Second)
			if !containsEvent(got, test.wantType, test.wantText) {
				t.Fatalf("events = %#v, want %s containing %q", got, test.wantType, test.wantText)
			}
			if test.wantResult != "" {
				if resultText(got) != test.wantResult {
					t.Fatalf("events = %#v, want result %q", got, test.wantResult)
				}
			} else if containsEventType(got, engine.EventResultMessage) {
				t.Fatalf("events = %#v, did not want fabricated success result", got)
			}
		})
	}
}

func TestClaudeStructuredRateLimitCarriesProviderEvidence(t *testing.T) {
	resetAt := "2026-10-28T23:15:00Z"
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("quota")
		peer.write(map[string]any{
			"type": "result", "subtype": "error_during_execution", "is_error": true,
			"error": map[string]any{
				"type": "rate_limit_error", "message": "weekly usage limit reached", "reset_at": resetAt,
			},
		})
	})
	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "quota"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	var failure *engine.ProviderFailureError
	for _, event := range got {
		if event.Type == engine.EventTerminalError && errors.As(event.Err, &failure) {
			break
		}
	}
	if failure == nil {
		t.Fatalf("events = %#v, want structured provider failure", got)
	}
	if failure.Evidence.Class != "usage_limit" || failure.Evidence.Code != "rate_limit_error" || failure.Evidence.Message != "weekly usage limit reached" || failure.Evidence.RetryAfter == nil || failure.Evidence.RetryAfter.Format(time.RFC3339) != resetAt {
		t.Fatalf("provider evidence = %+v, want usage limit code/message/reset", failure.Evidence)
	}
}

func TestClaudeAuthenticationFailureSurvivesResultAndProcessExit(t *testing.T) {
	const authMessage = "Failed to authenticate: OAuth session expired and could not be refreshed"
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("authenticate")
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"model": "<synthetic>", "role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": authMessage}},
			},
			"error": "authentication_failed", "is_api_error_message": true,
		})
		peer.write(map[string]any{
			"type": "result", "subtype": "success", "is_error": true,
			"terminal_reason": "api_error", "result": authMessage,
			"permission_denials": []any{}, "num_turns": 1,
		})
		proc.finish(command.ExitObservation{Exited: true, Code: 1}, errors.New("exit status 1"))
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "authenticate"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	terminals := eventsOfType(got, engine.EventTerminalError)
	if len(terminals) != 1 {
		t.Fatalf("terminal events = %#v, want one typed authentication failure", terminals)
	}
	var failure *engine.ProviderFailureError
	if !errors.As(terminals[0].Err, &failure) || failure == nil {
		t.Fatalf("terminal error = %#v, want ProviderFailureError", terminals[0].Err)
	}
	if failure.Evidence.Class != "authentication" || failure.Evidence.Code != "authentication_failed" || failure.Evidence.Message != authMessage {
		t.Fatalf("provider evidence = %+v, want authentication_failed and the OAuth message", failure.Evidence)
	}
	if terminals[0].Text != authMessage || strings.Contains(terminals[0].Text, "exit status 1") {
		t.Fatalf("terminal text = %q, want the OAuth message preserved through exit", terminals[0].Text)
	}
	if containsEventType(got, engine.EventResultMessage) || containsModel(got, "<synthetic>") || containsEvent(got, engine.EventAgentText, authMessage) {
		t.Fatalf("events = %#v, must not fabricate success, emit the auth error as assistant text, or report the synthetic model", got)
	}
	finals := eventsOfType(got, engine.EventTurnFinal)
	if len(finals) != 1 || finals[0].TurnFinal == nil || !finals[0].TurnFinal.ReturnCodeKnown || finals[0].TurnFinal.ReturnCode != 1 || !finals[0].TurnFinal.ExecutionFailed {
		t.Fatalf("TurnFinal events = %#v, want the observed failed exit code 1", finals)
	}
}

func TestClaudeAuthenticationAssistantFrameWaitsForErrorResult(t *testing.T) {
	const authMessage = "Failed to authenticate: OAuth session expired and could not be refreshed"
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("authenticate")
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"model": "<synthetic>", "role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": authMessage}},
			},
			"error": "authentication_failed", "is_api_error_message": true,
		})
		peer.emitResult("success", false, "ordinary answer")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "authenticate"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if containsEventType(got, engine.EventTerminalError) || !containsEvent(got, engine.EventAgentText, authMessage) || resultText(got) != "ordinary answer" {
		t.Fatalf("events = %#v, want ordinary assistant and result events after a successful result", got)
	}
}

func TestClaudeUsageLimitAndStatusClassification(t *testing.T) {
	tests := []struct {
		name      string
		metadata  map[string]any
		fallback  string
		wantClass string
	}{
		{
			name:      "usage_limit_reached code",
			metadata:  map[string]any{"type": "assistant", "is_api_error_message": true, "error": "usage_limit_reached"},
			fallback:  "limit reached",
			wantClass: "usage_limit",
		},
		{
			name:      "http 429 status",
			metadata:  map[string]any{"type": "error", "error": map[string]any{"status": 429, "message": "too many requests"}},
			fallback:  "too many requests",
			wantClass: "usage_limit",
		},
		{
			name:      "http 529 status",
			metadata:  map[string]any{"type": "error", "error": map[string]any{"status_code": 529, "message": "upstream busy"}},
			fallback:  "upstream busy",
			wantClass: "provider_overloaded",
		},
		{
			name:      "hit your limit text",
			metadata:  map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true},
			fallback:  "You've hit your limit · resets 5pm (UTC)",
			wantClass: "usage_limit",
		},
		{
			name:      "5-hour limit text",
			metadata:  map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true},
			fallback:  "You have reached your 5-hour limit",
			wantClass: "usage_limit",
		},
		{
			name:      "five-hour limit text",
			metadata:  map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true},
			fallback:  "You reached the five-hour limit for this plan",
			wantClass: "usage_limit",
		},
		{
			name:      "weekly limit text",
			metadata:  map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true},
			fallback:  "You have reached your weekly limit",
			wantClass: "usage_limit",
		},
		{
			name:      "session limit text",
			metadata:  map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true},
			fallback:  "You have reached your session limit",
			wantClass: "usage_limit",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evidence, ok := claudeProviderFailure(tt.metadata, tt.fallback)
			if !ok {
				t.Fatalf("claudeProviderFailure(%#v, %q) = false, want provider evidence", tt.metadata, tt.fallback)
			}
			if evidence.Class != tt.wantClass {
				t.Fatalf("provider evidence = %+v, want class %q", evidence, tt.wantClass)
			}
		})
	}
}

func TestClaudeUsageLimitAssistantFrameSurvivesUnexpectedProcessExit(t *testing.T) {
	const limitMessage = "You've hit your limit · resets 5pm (UTC)"
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("quota")
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"model": "<synthetic>", "role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": limitMessage}},
			},
			"error": "usage_limit_reached", "is_api_error_message": true,
		})
		proc.finish(command.ExitObservation{Exited: true, Code: 1}, errors.New("exit status 1"))
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "quota"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	terminals := eventsOfType(got, engine.EventTerminalError)
	if len(terminals) != 1 {
		t.Fatalf("terminal events = %#v, want one typed usage_limit failure", terminals)
	}
	var failure *engine.ProviderFailureError
	if !errors.As(terminals[0].Err, &failure) || failure == nil {
		t.Fatalf("terminal error = %#v, want ProviderFailureError", terminals[0].Err)
	}
	if failure.Evidence.Class != "usage_limit" || failure.Evidence.Code != "usage_limit_reached" || failure.Evidence.Message != limitMessage {
		t.Fatalf("provider evidence = %+v, want usage_limit_reached and the quota message", failure.Evidence)
	}
	if terminals[0].Text != limitMessage || strings.Contains(terminals[0].Text, "exit status 1") {
		t.Fatalf("terminal text = %q, want quota message preserved through unexpected exit", terminals[0].Text)
	}
	if containsEventType(got, engine.EventResultMessage) || containsModel(got, "<synthetic>") || containsEvent(got, engine.EventAgentText, limitMessage) {
		t.Fatalf("events = %#v, must not emit synthetic model or buffered api error as assistant text", got)
	}
	finals := eventsOfType(got, engine.EventTurnFinal)
	if len(finals) != 1 || finals[0].TurnFinal == nil || !finals[0].TurnFinal.ReturnCodeKnown || finals[0].TurnFinal.ReturnCode != 1 || !finals[0].TurnFinal.ExecutionFailed {
		t.Fatalf("TurnFinal events = %#v, want observed failed exit code 1", finals)
	}
}

func TestClaudeUsageLimitAssistantFrameRecoversOnSuccessResult(t *testing.T) {
	const limitMessage = "You've hit your limit · resets 5pm (UTC)"
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("quota")
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"model": "<synthetic>", "role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": limitMessage}},
			},
			"error": "usage_limit_reached", "is_api_error_message": true,
		})
		peer.emitResult("success", false, "recovered answer")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "quota"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if containsEventType(got, engine.EventTerminalError) || !containsEvent(got, engine.EventAgentText, limitMessage) || resultText(got) != "recovered answer" {
		t.Fatalf("events = %#v, want ordinary assistant and result events after successful result", got)
	}
}

func TestClaudeAssistantModelObservationReplacesSystemModel(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("observe model")
		peer.emitSystem("session-model", "model-a")
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"role":    "assistant",
				"model":   "model-b",
				"content": []any{},
			},
		})
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "observe model"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	observations := eventsOfType(collectEventsWithTimeout(t, events, 2*time.Second), engine.EventModelReported)
	if len(observations) != 2 || observations[0].ModelReported != "model-a" || observations[len(observations)-1].ModelReported != "model-b" {
		t.Fatalf("model observations = %#v, want model-a followed by latest model-b", observations)
	}
}

func TestClaudePermissionErrorWith403IsNotAuthentication(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("permission denied")
		peer.write(map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    "permission_error",
				"status":  403,
				"message": "permission denied",
			},
		})
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "permission denied"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	for _, event := range got {
		var failure *engine.ProviderFailureError
		if event.Type == engine.EventTerminalError && errors.As(event.Err, &failure) {
			if failure.Evidence.Class == "authentication" {
				t.Fatalf("provider failure = %+v, want permission_error status 403 not classified as authentication", failure.Evidence)
			}
			return
		}
	}
	t.Fatalf("events = %#v, want structured permission failure", got)
}

func TestClaudeSessionIDCapturedAndResumed(t *testing.T) {
	runner := newFakeClaudeRunner(t,
		func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("first")
			peer.emitSystem("claude-session-1", "claude-sonnet")
			peer.emitResult("success", false, "first done")
		},
		func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("second")
			peer.emitSystem("claude-session-1", "claude-sonnet")
			peer.emitResult("success", false, "second done")
		},
	)

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "first"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	_ = collectEventsWithTimeout(t, events, 2*time.Second)
	if session.ID() != "claude-session-1" {
		t.Fatalf("session id = %q, want claude-session-1", session.ID())
	}

	events, err = turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "second"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	_ = collectEventsWithTimeout(t, events, 2*time.Second)
	assertArgValue(t, runner.specAt(1).Argv, "--resume", "claude-session-1")
}

func TestClaudeResumeIgnoresOriginResultUntilTurnResult(t *testing.T) {
	runner := newFakeClaudeRunner(t,
		func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("first turn")
			peer.emitSystem("claude-session-resume", "claude-sonnet")
			peer.emitResult("success", false, "first turn result")
		},
		func(t *testing.T, proc *fakeClaudeProcess, _ command.ExecSpec) {
			peer := newClaudePeer(t, proc)
			peer.handshake()
			peer.expectUser("resumed turn")
			for range 2 {
				peer.write(map[string]any{
					"type":    "system",
					"subtype": "task_notification",
					"status":  "stopped",
				})
			}
			peer.write(map[string]any{
				"type":      "result",
				"subtype":   "success",
				"result":    "",
				"num_turns": 0,
				"origin":    map[string]any{"kind": "task-notification"},
			})
			peer.write(map[string]any{
				"type":       "system",
				"subtype":    "init",
				"session_id": "claude-session-resume",
				"model":      "claude-sonnet",
			})
			peer.write(map[string]any{
				"type": "assistant",
				"message": map[string]any{
					"role": "assistant",
					"content": []any{
						map[string]any{"type": "text", "text": "resumed assistant output"},
					},
				},
			})
			peer.emitResult("success", false, "resumed turn result")
		},
	)

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "first turn"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	_ = collectEventsWithTimeout(t, events, 2*time.Second)

	events, err = turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "resumed turn"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if resultText(got) != "resumed turn result" {
		t.Fatalf("result text = %q, want resumed turn result; events = %#v", resultText(got), got)
	}
	if containsEventType(got, engine.EventTerminalError) {
		t.Fatalf("events = %#v, origin result must not end the resumed turn", got)
	}
	assertArgValue(t, runner.specAt(1).Argv, "--resume", "claude-session-resume")
}

func TestClaudeAnswersControlRequestsAndMapsAssistantEvents(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("use tool")
		peer.emitSystem("session-control", "claude-sonnet")

		peer.emitControlRequest("tool-req", "can_use_tool")
		toolResponse := peer.expectControlResponse("tool-req")
		if got := nestedString(toolResponse, "response", "response", "behavior"); got != "allow" {
			t.Fatalf("can_use_tool response = %#v, want behavior allow", toolResponse)
		}

		peer.emitControlRequest("unknown-req", "future_subtype")
		unknownResponse := peer.expectControlResponse("unknown-req")
		if got := nestedString(unknownResponse, "response", "subtype"); got != "success" {
			t.Fatalf("unknown control response = %#v, want success", unknownResponse)
		}

		peer.emitAssistant("assistant text", "Bash", map[string]any{"command": "git status"})
		peer.write(map[string]any{
			"type": "user",
			"message": map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{
						"type":        "tool_result",
						"tool_use_id": "toolu-status",
						"content": []any{
							map[string]any{"type": "text", "text": "working tree clean"},
						},
					},
				},
			},
		})
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "use tool"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if !containsModel(got, "claude-sonnet") || !containsEvent(got, engine.EventAgentText, "assistant text") || !containsToolUse(got, "Bash", "git status") || !containsToolResult(got, "working tree clean") {
		t.Fatalf("events = %#v, want model, assistant text, tool use, and tool result", got)
	}
	tools := eventsOfType(got, engine.EventToolUse)
	if len(tools) != 1 || tools[0].Name != "Bash" || !strings.Contains(tools[0].Text, "git status") || tools[0].ObservedWorkspaceWriteItem {
		t.Fatalf("tool events = %#v, want one ordinary Bash observation with command text", tools)
	}
	if resultText(got) != "done" {
		t.Fatalf("events = %#v, want result done", got)
	}
}

func TestClaudeFileWritingToolUsesAreTextFreeWorkspaceWrites(t *testing.T) {
	tests := []struct {
		name  string
		input map[string]any
	}{
		{
			name:  "Write",
			input: map[string]any{"file_path": "/workspace/customer-a/secret.env", "content": "must-not-persist"},
		},
		{
			name:  "Edit",
			input: map[string]any{"file_path": "/workspace/customer-a/secret.env", "old_string": "old", "new_string": "must-not-persist"},
		},
		{
			name:  "NotebookEdit",
			input: map[string]any{"notebook_path": "/workspace/customer-a/secret.ipynb", "new_source": "must-not-persist"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
				peer := newClaudePeer(t, proc)
				peer.handshake()
				peer.expectUser("write a file")
				peer.emitAssistant("", tt.name, tt.input)
				peer.emitResult("success", false, "done")
			})

			session := startFakeClaudeSession(t, engine.SessionOpts{})
			events, err := turnWithRunner(t, session, engine.TurnInput{Prompt: "write a file", Intent: engine.IntentEdit}, runner)
			if err != nil {
				t.Fatal(err)
			}
			tools := eventsOfType(collectEventsWithTimeout(t, events, 2*time.Second), engine.EventToolUse)
			if len(tools) != 1 || tools[0].Name != tt.name || !tools[0].ObservedWorkspaceWriteItem || tools[0].Text != "" {
				t.Fatalf("tool events = %#v, want one text-free workspace-write observation", tools)
			}
		})
	}
}

func TestClaudePartialAssistantTextEmitsExactlyOnce(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("stream")
		emitMessage := func(chunks ...string) {
			peer.write(map[string]any{
				"type": "stream_event",
				"event": map[string]any{
					"type":    "message_start",
					"message": map[string]any{"role": "assistant"},
				},
			})
			for _, chunk := range chunks {
				peer.write(map[string]any{
					"type": "stream_event",
					"event": map[string]any{
						"type":  "content_block_delta",
						"delta": map[string]any{"type": "text_delta", "text": chunk},
					},
				})
			}
			peer.write(map[string]any{
				"type":  "stream_event",
				"event": map[string]any{"type": "message_stop"},
			})
			peer.write(map[string]any{
				"type": "assistant",
				"message": map[string]any{
					"role":    "assistant",
					"content": []any{map[string]any{"type": "text", "text": strings.Join(chunks, "")}},
				},
			})
		}
		emitMessage("first ", "message")
		emitMessage("second ", "message")
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "stream"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	var agentText []string
	for _, event := range got {
		if event.Type == engine.EventAgentText {
			agentText = append(agentText, event.Text)
		}
	}
	if text := strings.Join(agentText, "|"); text != "first |message|second |message" {
		t.Fatalf("agent text = %#v, want each partial chunk exactly once", agentText)
	}
	if resultText(got) != "done" {
		t.Fatalf("events = %#v, want result done", got)
	}
}

func TestClaudeIdentifiedPartialsWithIDlessCompletedAssistantEmitExactlyOnce(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("identified partials")
		peer.write(map[string]any{
			"type": "stream_event",
			"event": map[string]any{
				"type":    "message_start",
				"message": map[string]any{"id": "msg-identified", "role": "assistant"},
			},
		})
		for _, chunk := range []string{"identified ", "partials"} {
			peer.write(map[string]any{
				"type": "stream_event",
				"event": map[string]any{
					"type":  "content_block_delta",
					"delta": map[string]any{"type": "text_delta", "text": chunk},
				},
			})
		}
		peer.write(map[string]any{
			"type":  "stream_event",
			"event": map[string]any{"type": "message_stop"},
		})
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"role": "assistant",
				"content": []any{
					map[string]any{"type": "text", "text": "identified partials"},
					map[string]any{"type": "tool_use", "name": "Bash", "input": map[string]any{"command": "git status"}},
				},
			},
		})
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "identified partials"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	var agentText []string
	for _, event := range got {
		if event.Type == engine.EventAgentText {
			agentText = append(agentText, event.Text)
		}
	}
	if text := strings.Join(agentText, "|"); text != "identified |partials" {
		t.Fatalf("agent text = %#v, want identified partial chunks exactly once", agentText)
	}
	if !containsToolUse(got, "Bash", "git status") {
		t.Fatalf("events = %#v, want tool use from completed assistant frame", got)
	}
	if resultText(got) != "done" {
		t.Fatalf("events = %#v, want result done", got)
	}
}

func TestClaudeUnidentifiedPartialsEmitExactlyOnce(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("unidentified partials")
		peer.write(map[string]any{
			"type": "stream_event",
			"event": map[string]any{
				"type":    "message_start",
				"message": map[string]any{"role": "assistant"},
			},
		})
		for _, chunk := range []string{"without ", "ids"} {
			peer.write(map[string]any{
				"type": "stream_event",
				"event": map[string]any{
					"type":  "content_block_delta",
					"delta": map[string]any{"type": "text_delta", "text": chunk},
				},
			})
		}
		peer.write(map[string]any{
			"type":  "stream_event",
			"event": map[string]any{"type": "message_stop"},
		})
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"role":    "assistant",
				"content": []any{map[string]any{"type": "text", "text": "without ids"}},
			},
		})
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "unidentified partials"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	var agentText []string
	for _, event := range got {
		if event.Type == engine.EventAgentText {
			agentText = append(agentText, event.Text)
		}
	}
	if text := strings.Join(agentText, "|"); text != "without |ids" {
		t.Fatalf("agent text = %#v, want unidentified partial chunks exactly once", agentText)
	}
	if resultText(got) != "done" {
		t.Fatalf("events = %#v, want result done", got)
	}
}

func TestClaudeThinkingFramesEmitRateLimitedProgress(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("think")
		peer.write(map[string]any{"type": "thinking", "thinking": "first private thought"})
		peer.write(map[string]any{"type": "thinking", "thinking": "second private thought"})
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "think"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	progress := eventsOfType(got, engine.EventProgress)
	if len(progress) != 1 {
		t.Fatalf("progress events = %#v, want one rate-limited event; all events = %#v", progress, got)
	}
	if progress[0].Text != "" || progress[0].Metadata != nil {
		t.Fatalf("progress event = %#v, want no text or metadata", progress[0])
	}
	reasoning := eventsOfType(got, engine.EventReasoning)
	if len(reasoning) != 2 || reasoning[0].Text != "first private thought" || reasoning[1].Text != "second private thought" {
		t.Fatalf("reasoning events = %#v, want both thinking texts", reasoning)
	}
	if resultText(got) != "done" {
		t.Fatalf("events = %#v, want result done", got)
	}
}

func TestClaudeAssistantThinkingBlockEmitsProgress(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("think")
		peer.write(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"role": "assistant",
				"content": []any{
					map[string]any{"type": "thinking", "thinking": "private thought"},
				},
			},
		})
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "think"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	progress := eventsOfType(got, engine.EventProgress)
	if len(progress) != 1 || progress[0].Text != "" || progress[0].Metadata != nil {
		t.Fatalf("progress events = %#v, want one empty progress event; all events = %#v", progress, got)
	}
}

func TestClaudeUnknownFramesRetainAgentTextHandling(t *testing.T) {
	runner := newFakeClaudeRunner(t, func(t *testing.T, proc *fakeClaudeProcess, spec command.ExecSpec) {
		peer := newClaudePeer(t, proc)
		peer.handshake()
		peer.expectUser("unknown")
		peer.write(map[string]any{"type": "future_event", "text": "future payload"})
		peer.emitResult("success", false, "done")
	})

	session := startFakeClaudeSession(t, engine.SessionOpts{})
	events, err := turnWithRunner(t, session, engine.TurnInput{Intent: engine.IntentInspect, Prompt: "unknown"}, runner)
	if err != nil {
		t.Fatal(err)
	}
	got := collectEventsWithTimeout(t, events, 2*time.Second)
	if !containsEvent(got, engine.EventAgentText, "future payload") {
		t.Fatalf("events = %#v, want unknown frame text as agent text", got)
	}
	if containsEventType(got, engine.EventProgress) {
		t.Fatalf("events = %#v, did not want progress for unknown frame", got)
	}
}

func TestClaudeDiscoveryParsesFakeHelp(t *testing.T) {
	discovery, err := New(Options{Binary: "fake-claude"}).(interface {
		DiscoverModels(context.Context, command.ProbeRunner) (*engine.ModelDiscovery, error)
	}).DiscoverModels(context.Background(), fakeProbeRunner{
		help: strings.Join([]string{
			"  --effort <level> Effort level",
			"    (low, medium, high, xhigh, max)",
			"  --model <model> Model",
			"    (e.g. 'fable', 'opus', or 'sonnet')",
		}, "\n"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(discovery.Models, ",") != "fable,opus,sonnet" || strings.Join(discovery.Efforts, ",") != "high,low,max,medium,xhigh" {
		t.Fatalf("discovery = %#v", discovery)
	}
}

func TestClaudeDiscoveryReportsHelpFailures(t *testing.T) {
	_, err := discoverModels(context.Background(), fakeProbeRunner{err: errors.New("help exploded")}, "fake-claude")
	if err == nil || !strings.Contains(err.Error(), "help exploded") {
		t.Fatalf("err = %v", err)
	}
	_, err = discoverModels(context.Background(), fakeProbeRunner{help: "generic help"}, "fake-claude")
	if err == nil || !strings.Contains(err.Error(), "parser found no model or effort") {
		t.Fatalf("err = %v", err)
	}
}

func startFakeClaudeSession(t *testing.T, opts engine.SessionOpts) engine.Session {
	t.Helper()
	backend := New(Options{Binary: "fake-claude"})
	session, err := backend.Start(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func requireClaudeSteerer(t *testing.T, session engine.Session) engine.Steerer {
	t.Helper()
	steerer, ok := session.(engine.Steerer)
	if !ok {
		t.Fatal("Claude session does not implement engine.Steerer")
	}
	return steerer
}

func startFakeClaudeSessionWithInitializeTimeout(t *testing.T, timeout time.Duration, opts engine.SessionOpts) engine.Session {
	t.Helper()
	backend := New(Options{Binary: "fake-claude"})
	cliBackend, ok := backend.(*cliadapter.Backend)
	if !ok {
		t.Fatal("backend is not cliadapter.Backend")
	}
	driver, ok := cliBackend.Driver.(*streamJSONDriver)
	if !ok {
		t.Fatal("backend driver is not streamJSONDriver")
	}
	driver.initializeTimeout = timeout
	session, err := backend.Start(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func turnWithRunner(t *testing.T, session engine.Session, input engine.TurnInput, runner command.Runner) (<-chan engine.Event, error) {
	t.Helper()
	turner, ok := session.(interface {
		TurnWithRunner(context.Context, engine.TurnInput, command.Runner) (<-chan engine.Event, error)
	})
	if !ok {
		t.Fatal("session does not support TurnWithRunner")
	}
	return turner.TurnWithRunner(context.Background(), input, runner)
}

type fakeProbeRunner struct {
	help string
	err  error
}

func (r fakeProbeRunner) LookPath(file string) (string, error) {
	return file, nil
}

func (r fakeProbeRunner) Run(context.Context, command.ProbeSpec) (command.ProbeResult, error) {
	if r.err != nil {
		return command.ProbeResult{}, r.err
	}
	return command.ProbeResult{Stdout: []byte(r.help)}, nil
}

type claudePeerFunc func(*testing.T, *fakeClaudeProcess, command.ExecSpec)

type fakeClaudeRunner struct {
	t *testing.T

	mu    sync.Mutex
	peers []claudePeerFunc
	specs []command.ExecSpec
}

func newFakeClaudeRunner(t *testing.T, peers ...claudePeerFunc) *fakeClaudeRunner {
	t.Helper()
	return &fakeClaudeRunner{t: t, peers: append([]claudePeerFunc(nil), peers...)}
}

func (r *fakeClaudeRunner) Start(_ context.Context, spec command.ExecSpec) (command.RunningCommand, error) {
	r.mu.Lock()
	if len(r.peers) == 0 {
		r.mu.Unlock()
		return nil, errors.New("unexpected fake claude start")
	}
	peer := r.peers[0]
	r.peers = r.peers[1:]
	r.specs = append(r.specs, spec)
	r.mu.Unlock()

	proc := newFakeClaudeProcess()
	go func() {
		defer proc.closeOutputs()
		defer proc.finish(command.ExitObservation{Exited: true, Code: 0}, nil)
		peer(r.t, proc, spec)
	}()
	return proc, nil
}

func (r *fakeClaudeRunner) specAt(i int) command.ExecSpec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if i < 0 || i >= len(r.specs) {
		r.t.Fatalf("missing exec spec %d; have %d", i, len(r.specs))
	}
	return r.specs[i]
}

type fakeClaudeProcess struct {
	stdinR  *io.PipeReader
	stdinW  *io.PipeWriter
	stdoutR *io.PipeReader
	stdoutW *io.PipeWriter
	stderrR *io.PipeReader
	stderrW *io.PipeWriter

	waitCh      chan struct{}
	finishOnce  sync.Once
	outputsOnce sync.Once
	exit        command.ExitObservation
	waitErr     error
}

func newFakeClaudeProcess() *fakeClaudeProcess {
	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	return &fakeClaudeProcess{
		stdinR:  stdinR,
		stdinW:  stdinW,
		stdoutR: stdoutR,
		stdoutW: stdoutW,
		stderrR: stderrR,
		stderrW: stderrW,
		waitCh:  make(chan struct{}),
	}
}

func (p *fakeClaudeProcess) Stdin() io.WriteCloser {
	return p.stdinW
}

func (p *fakeClaudeProcess) Stdout() io.ReadCloser {
	return p.stdoutR
}

func (p *fakeClaudeProcess) Stderr() io.ReadCloser {
	return p.stderrR
}

func (p *fakeClaudeProcess) Wait(ctx context.Context) (command.ExitObservation, error) {
	select {
	case <-p.waitCh:
		return p.exit, p.waitErr
	case <-ctx.Done():
		return command.ExitObservation{}, ctx.Err()
	}
}

func (p *fakeClaudeProcess) Interrupt(context.Context) error {
	p.finish(command.ExitObservation{Exited: true, Code: 0}, nil)
	return nil
}

func (p *fakeClaudeProcess) finish(exit command.ExitObservation, err error) {
	p.finishOnce.Do(func() {
		p.exit = exit
		p.waitErr = err
		close(p.waitCh)
	})
}

func (p *fakeClaudeProcess) closeOutputs() {
	p.outputsOnce.Do(func() {
		_ = p.stdoutW.Close()
		_ = p.stderrW.Close()
	})
}

type claudePeer struct {
	t       *testing.T
	proc    *fakeClaudeProcess
	scanner *bufio.Scanner
}

type frameResult struct {
	obj map[string]any
	err error
}

func newClaudePeer(t *testing.T, proc *fakeClaudeProcess) *claudePeer {
	t.Helper()
	return &claudePeer{t: t, proc: proc, scanner: bufio.NewScanner(proc.stdinR)}
}

func (p *claudePeer) handshake() {
	p.t.Helper()
	init := p.expectControlRequest("initialize")
	p.respondControlSuccess(init, map[string]any{"ok": true})
}

func (p *claudePeer) expectControlRequest(subtype string) map[string]any {
	p.t.Helper()
	frame := p.readFrame()
	if got := firstString(frame, "type"); got != "control_request" {
		p.t.Fatalf("client frame type = %q, want control_request in %#v", got, frame)
	}
	request, ok := firstMap(frame, "request")
	if !ok {
		p.t.Fatalf("control_request missing request: %#v", frame)
	}
	if got := firstString(request, "subtype"); got != subtype {
		p.t.Fatalf("control_request subtype = %q, want %q in %#v", got, subtype, frame)
	}
	if firstString(frame, "request_id") == "" {
		p.t.Fatalf("control_request missing request_id: %#v", frame)
	}
	return frame
}

func (p *claudePeer) expectUser(prompt string) map[string]any {
	p.t.Helper()
	frame := p.readFrame()
	p.assertUser(frame, prompt)
	return frame
}

func (p *claudePeer) assertUser(frame map[string]any, prompt string) {
	p.t.Helper()
	if got := firstString(frame, "type"); got != "user" {
		p.t.Fatalf("client frame type = %q, want user in %#v", got, frame)
	}
	message, ok := firstMap(frame, "message")
	if !ok {
		p.t.Fatalf("user frame missing message: %#v", frame)
	}
	if got := firstString(message, "role"); got != "user" {
		p.t.Fatalf("message role = %q, want user in %#v", got, frame)
	}
	if got := firstString(message, "content"); got != prompt && !strings.HasSuffix(got, "\n\n"+prompt) {
		p.t.Fatalf("message content = %q, want %q in %#v", got, prompt, frame)
	}
}

func (p *claudePeer) expectControlResponse(requestID string) map[string]any {
	p.t.Helper()
	frame := p.readFrame()
	if got := firstString(frame, "type"); got != "control_response" {
		p.t.Fatalf("client frame type = %q, want control_response in %#v", got, frame)
	}
	if got := nestedString(frame, "response", "request_id"); got != requestID {
		p.t.Fatalf("control response request_id = %q, want %q in %#v", got, requestID, frame)
	}
	return frame
}

func (p *claudePeer) respondControlSuccess(request map[string]any, response any) {
	p.write(map[string]any{
		"type": "control_response",
		"response": map[string]any{
			"subtype":    "success",
			"request_id": firstString(request, "request_id"),
			"response":   response,
		},
	})
}

func (p *claudePeer) emitControlRequest(id, subtype string) {
	p.write(map[string]any{
		"type":       "control_request",
		"request_id": id,
		"request": map[string]any{
			"subtype": subtype,
		},
	})
}

func (p *claudePeer) emitSystem(sessionID, model string) {
	p.write(map[string]any{
		"type":       "system",
		"session_id": sessionID,
		"model":      model,
	})
}

func (p *claudePeer) emitAssistant(text, toolName string, input map[string]any) {
	p.write(map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"role": "assistant",
			"content": []any{
				map[string]any{"type": "text", "text": text},
				map[string]any{"type": "tool_use", "name": toolName, "input": input},
			},
		},
	})
}

func (p *claudePeer) emitResult(subtype string, isError bool, result any) {
	p.write(map[string]any{
		"type":     "result",
		"subtype":  subtype,
		"is_error": isError,
		"result":   result,
	})
}

func (p *claudePeer) readFrame() map[string]any {
	p.t.Helper()
	return p.receiveFrame(p.startReadFrame(), 2*time.Second)
}

func (p *claudePeer) startReadFrame() <-chan frameResult {
	p.t.Helper()
	ch := make(chan frameResult, 1)
	go func() {
		if !p.scanner.Scan() {
			ch <- frameResult{err: p.scanner.Err()}
			return
		}
		var frame map[string]any
		if err := json.Unmarshal(p.scanner.Bytes(), &frame); err != nil {
			ch <- frameResult{err: err}
			return
		}
		ch <- frameResult{obj: frame}
	}()
	return ch
}

func (p *claudePeer) receiveFrame(ch <-chan frameResult, timeout time.Duration) map[string]any {
	p.t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-ch:
		if result.err != nil {
			p.t.Fatalf("read client frame: %v", result.err)
		}
		if result.obj == nil {
			p.t.Fatal("client stdin closed before expected frame")
		}
		return result.obj
	case <-timer.C:
		p.t.Fatalf("timed out waiting for client frame after %s", timeout)
		return nil
	}
}

func (p *claudePeer) expectNoClientFrame(timeout time.Duration) {
	p.t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-p.startReadFrame():
		if result.err != nil || result.obj != nil {
			p.t.Errorf("unexpected client frame after turn ended = %#v", result)
		}
	case <-timer.C:
		p.t.Fatal("timed out waiting for client stdin to close")
	}
}

func (p *claudePeer) write(v any) {
	p.t.Helper()
	payload, err := json.Marshal(v)
	if err != nil {
		p.t.Fatal(err)
	}
	payload = append(payload, '\n')
	if _, err := p.proc.stdoutW.Write(payload); err != nil {
		p.t.Fatalf("write server frame: %v", err)
	}
}

func collectEventsWithTimeout(t *testing.T, ch <-chan engine.Event, timeout time.Duration) []engine.Event {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var out []engine.Event
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-timer.C:
			t.Fatalf("timed out collecting events after %s; collected %#v", timeout, out)
		}
	}
}

func containsEvent(events []engine.Event, typ, sub string) bool {
	for _, ev := range events {
		if ev.Type == typ && strings.Contains(ev.Text, sub) {
			return true
		}
	}
	return false
}

func containsEventType(events []engine.Event, typ string) bool {
	for _, ev := range events {
		if ev.Type == typ {
			return true
		}
	}
	return false
}

func eventsOfType(events []engine.Event, typ string) []engine.Event {
	var out []engine.Event
	for _, ev := range events {
		if ev.Type == typ {
			out = append(out, ev)
		}
	}
	return out
}

func containsModel(events []engine.Event, model string) bool {
	for _, ev := range events {
		if ev.Type == engine.EventModelReported && ev.ModelReported == model {
			return true
		}
	}
	return false
}

func containsToolUse(events []engine.Event, name, textSub string) bool {
	for _, ev := range events {
		if ev.Type == engine.EventToolUse && ev.Name == name && strings.Contains(ev.Text, textSub) {
			return true
		}
	}
	return false
}

func containsToolResult(events []engine.Event, textSub string) bool {
	for _, ev := range events {
		if ev.Type == engine.EventToolResult && ev.Name == "" && strings.Contains(ev.Text, textSub) {
			return true
		}
	}
	return false
}

func resultText(events []engine.Event) string {
	var out string
	for _, ev := range events {
		if ev.Type == engine.EventResultMessage {
			out = ev.Text
		}
	}
	return out
}

func assertContainsArg(t *testing.T, argv []string, arg string) {
	t.Helper()
	if !hasArg(argv, arg) {
		t.Fatalf("argv = %#v, want %q", argv, arg)
	}
}

func assertNotContainsArg(t *testing.T, argv []string, arg string) {
	t.Helper()
	if hasArg(argv, arg) {
		t.Fatalf("argv = %#v, did not want %q", argv, arg)
	}
}

func assertArgValue(t *testing.T, argv []string, arg, want string) {
	t.Helper()
	i := argIndex(argv, arg)
	if i < 0 || i+1 >= len(argv) {
		t.Fatalf("argv = %#v, missing value for %q", argv, arg)
	}
	if got := argv[i+1]; got != want {
		t.Fatalf("argv value after %q = %q, want %q in %#v", arg, got, want, argv)
	}
}

func assertRequestFieldNull(t *testing.T, frame map[string]any, key string) {
	t.Helper()
	request, ok := firstMap(frame, "request")
	if !ok {
		t.Fatalf("control_request missing request: %#v", frame)
	}
	value, ok := request[key]
	if !ok {
		t.Fatalf("control_request request missing %q: %#v", key, frame)
	}
	if value != nil {
		t.Fatalf("control_request request %q = %#v, want JSON null in %#v", key, value, frame)
	}
}

func assertRequestOmitsField(t *testing.T, frame map[string]any, key string) {
	t.Helper()
	request, ok := firstMap(frame, "request")
	if !ok {
		t.Fatalf("control_request missing request: %#v", frame)
	}
	if _, ok := request[key]; ok {
		t.Fatalf("control_request request included %q: %#v", key, frame)
	}
}

func hasArg(argv []string, arg string) bool {
	return argIndex(argv, arg) >= 0
}

func argIndex(argv []string, arg string) int {
	for i, got := range argv {
		if got == arg {
			return i
		}
	}
	return -1
}

func nestedString(obj map[string]any, path ...string) string {
	current := obj
	for i, key := range path {
		if i == len(path)-1 {
			return firstString(current, key)
		}
		next, _ := current[key].(map[string]any)
		current = next
	}
	return ""
}
