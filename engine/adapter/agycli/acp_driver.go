package agycli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/engine/adapter/internal/duplex"
	"github.com/charlesnpx/agentbus/engine/command"
)

const (
	acpControlTimeout        = 30 * time.Second
	acpSettledIdleTimeout    = 3 * time.Minute
	progressEmissionInterval = time.Second
)

type acpDriver struct {
	binary         string
	controlTimeout time.Duration
	idleTimeout    time.Duration
	nextID         atomic.Uint64

	mu     sync.Mutex
	active map[*duplex.Conn]*activeACPTurn
}

type activeACPTurn struct {
	mu                 sync.Mutex
	sessionID          string
	promptActive       bool
	interruptRequested bool
	jobCancelled       bool
	finished           bool
	pendingSteer       *acpSteerRequest
}

type acpSteerRequest struct {
	text      string
	ctx       context.Context
	done      chan struct{}
	delivery  engine.SteerDelivery
	err       error
	completed bool
}

func (t *activeACPTurn) completeSteerLocked(request *acpSteerRequest, delivery engine.SteerDelivery, err error) {
	if request == nil || request.completed {
		return
	}
	request.delivery = delivery
	request.err = err
	request.completed = true
	close(request.done)
}

func (t *activeACPTurn) cancel(conn *duplex.Conn) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished || t.jobCancelled {
		return nil
	}
	t.jobCancelled = true
	if t.pendingSteer != nil {
		t.completeSteerLocked(t.pendingSteer, engine.SteerDelivery{}, context.Canceled)
		t.pendingSteer = nil
	}
	if !t.promptActive || t.interruptRequested {
		return nil
	}
	if err := writeACPCancel(conn, t.sessionID); err != nil {
		return err
	}
	t.interruptRequested = true
	return nil
}

func writeACPCancel(conn *duplex.Conn, sessionID string) error {
	return conn.WriteJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/cancel",
		"params":  map[string]any{"sessionId": sessionID},
	})
}

func (t *activeACPTurn) prompt(ctx context.Context, rpc *acpRPC, text string, observer *acpTurnObserver, continuation *acpSteerRequest) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	t.mu.Lock()
	if t.finished {
		t.mu.Unlock()
		return nil, engine.ErrSteerNotActive
	}
	if t.jobCancelled {
		if continuation != nil {
			t.completeSteerLocked(continuation, engine.SteerDelivery{}, context.Canceled)
		}
		t.mu.Unlock()
		return nil, context.Canceled
	}
	if t.promptActive {
		t.mu.Unlock()
		return nil, errors.New("agy ACP prompt is already active")
	}
	if err := ctx.Err(); err != nil {
		t.mu.Unlock()
		return nil, err
	}
	if continuation != nil {
		if t.pendingSteer != continuation {
			t.mu.Unlock()
			return nil, engine.ErrSteerNotActive
		}
		if err := continuation.ctx.Err(); err != nil {
			t.pendingSteer = nil
			t.completeSteerLocked(continuation, engine.SteerDelivery{}, err)
			t.finished = true
			t.mu.Unlock()
			return nil, err
		}
	}
	t.promptActive = true
	requestID, err := rpc.writeRequest("session/prompt", map[string]any{
		"sessionId": t.sessionID,
		"prompt": []any{map[string]any{
			"type": "text",
			"text": text,
		}},
	})
	if err != nil {
		t.promptActive = false
		t.finished = true
		if continuation != nil {
			t.pendingSteer = nil
			t.completeSteerLocked(continuation, engine.SteerDelivery{}, err)
		}
		t.mu.Unlock()
		return nil, err
	}
	if continuation != nil {
		t.pendingSteer = nil
		t.interruptRequested = false
		t.completeSteerLocked(continuation, engine.SteerDelivery{
			Mechanism: engine.SteerMechanismInterruptContinue,
			Confirmed: true,
		}, nil)
	}
	t.mu.Unlock()

	// session/prompt runs for the full turn duration and must not be capped by
	// the short control RPC timeout.
	result, err := rpc.awaitResponse(ctx, "session/prompt", requestID, observer)
	if errors.Is(err, errACPSettledIdle) {
		t.mu.Lock()
		interrupting := t.interruptRequested
		t.mu.Unlock()
		if interrupting {
			result, err = rpc.awaitResponse(ctx, "session/prompt", requestID, nil)
		}
	}
	if errors.Is(err, errACPSettledIdle) {
		// agy sometimes streams its final answer but never answers
		// session/prompt. Cancel the stuck prompt so agy can accept a
		// later turn, then report the streamed text as the result.
		_ = writeACPCancel(rpc.conn, t.sessionID)
		result, err = map[string]any{"stopReason": "end_turn"}, nil
	}
	if err != nil {
		t.mu.Lock()
		t.promptActive = false
		t.finished = true
		if t.pendingSteer != nil {
			t.completeSteerLocked(t.pendingSteer, engine.SteerDelivery{}, err)
			t.pendingSteer = nil
		}
		t.mu.Unlock()
		return nil, err
	}
	t.mu.Lock()
	t.promptActive = false
	stopReason := firstString(resultMap(result), "stopReason")
	if stopReason != "cancelled" || t.jobCancelled {
		t.finished = true
		if t.pendingSteer != nil {
			t.completeSteerLocked(t.pendingSteer, engine.SteerDelivery{}, engine.ErrSteerNotActive)
			t.pendingSteer = nil
		}
	}
	t.mu.Unlock()
	return result, nil
}

func (t *activeACPTurn) continueAfterCancelledPrompt(ctx context.Context) (*acpSteerRequest, bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.jobCancelled {
		t.finished = true
		if t.pendingSteer != nil {
			t.completeSteerLocked(t.pendingSteer, engine.SteerDelivery{}, context.Canceled)
			t.pendingSteer = nil
		}
		return nil, true, nil
	}
	if !t.interruptRequested {
		t.finished = true
		return nil, false, fmt.Errorf("agy ACP prompt was cancelled without a requested interrupt: %w", engine.ErrTurnInterrupted)
	}
	request := t.pendingSteer
	if request == nil {
		t.finished = true
		return nil, false, errors.New("agy ACP cancelled prompt has no pending continuation")
	}
	if err := ctx.Err(); err != nil {
		t.pendingSteer = nil
		t.finished = true
		t.completeSteerLocked(request, engine.SteerDelivery{}, err)
		return nil, false, err
	}
	if err := request.ctx.Err(); err != nil {
		t.pendingSteer = nil
		t.finished = true
		t.completeSteerLocked(request, engine.SteerDelivery{}, err)
		return nil, false, err
	}
	return request, false, nil
}

func (t *activeACPTurn) finish() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.finished = true
	t.promptActive = false
	if t.pendingSteer != nil {
		err := engine.ErrSteerNotActive
		if t.jobCancelled {
			err = context.Canceled
		}
		t.completeSteerLocked(t.pendingSteer, engine.SteerDelivery{}, err)
		t.pendingSteer = nil
	}
}

func newACPDriver(binary string) *acpDriver {
	return &acpDriver{
		binary:         binary,
		controlTimeout: acpControlTimeout,
		idleTimeout:    acpSettledIdleTimeout,
		active:         make(map[*duplex.Conn]*activeACPTurn),
	}
}

func (d *acpDriver) binaryName() string {
	if strings.TrimSpace(d.binary) == "" {
		return "agy"
	}
	return d.binary
}

func (d *acpDriver) ExecSpec(_ string, opts engine.SessionOpts, _ engine.TurnInput) (command.ExecSpec, error) {
	return command.ExecSpec{
		Argv: []string{d.binaryName(), "acp", "--dangerously-skip-permissions"},
		Dir:  opts.CWD,
	}, nil
}

func (d *acpDriver) RunTurn(ctx context.Context, conn *duplex.Conn, resumeID string, opts engine.SessionOpts, input engine.TurnInput, emit duplex.EmitFunc) (string, error) {
	rpc := d.newRPC(conn, emit)
	capabilities, err := rpc.initialize(ctx)
	if err != nil {
		return resumeID, fmt.Errorf("agy ACP initialize: %w", err)
	}

	cwd, err := absoluteCWD(opts.CWD)
	if err != nil {
		return resumeID, err
	}
	info, err := rpc.openSession(ctx, capabilities, resumeID, cwd)
	if err != nil {
		return resumeID, err
	}

	active := &activeACPTurn{sessionID: info.sessionID}
	d.setActive(conn, active)
	defer func() {
		active.finish()
		d.clearActive(conn, active)
	}()

	selection := info.selection
	if opts.Model != "" {
		// Clear pre-selection state so an empty acknowledgement never causes
		// the prior default to be reported as the requested model.
		selection = acpSelection{}
		updated, err := rpc.setConfigOption(ctx, info.sessionID, "model", opts.Model)
		if err != nil {
			return info.sessionID, fmt.Errorf("could not select agy model: %w", err)
		}
		selection = updated
	}
	if opts.Effort != "" {
		selection.effort = ""
		updated, err := rpc.setConfigOption(ctx, info.sessionID, "thought_level", opts.Effort)
		if err != nil {
			return info.sessionID, fmt.Errorf("could not select agy effort: %w", err)
		}
		if updated.model != "" {
			selection.model = updated.model
		}
		if updated.effort != "" {
			selection.effort = updated.effort
		}
	}

	observer := &acpTurnObserver{
		emit:       emit,
		lastModel:  selection.model,
		lastEffort: selection.effort,
	}
	if (selection.model != "" || selection.effort != "") && emit != nil {
		emit(engine.Event{
			Type:           engine.EventModelReported,
			ModelReported:  selection.model,
			EffortReported: selection.effort,
		})
	}

	result, err := active.prompt(ctx, rpc, input.Prompt, observer, nil)
	for {
		observer.flushToolUses()
		if err != nil {
			return info.sessionID, err
		}

		stopReason := firstString(resultMap(result), "stopReason")
		switch stopReason {
		case "end_turn":
			observer.emitEvent(engine.Event{Type: engine.EventResultMessage, Text: observer.resultText()})
			return info.sessionID, nil
		case "cancelled":
			continuation, jobCancelled, err := active.continueAfterCancelledPrompt(ctx)
			if err != nil {
				return info.sessionID, err
			}
			if jobCancelled {
				observer.emitEvent(engine.Event{Type: engine.EventResultMessage})
				return info.sessionID, nil
			}
			observer = &acpTurnObserver{
				emit:       emit,
				lastModel:  observer.lastModel,
				lastEffort: observer.lastEffort,
			}
			result, err = active.prompt(ctx, rpc, continuation.text, observer, continuation)
		default:
			return info.sessionID, fmt.Errorf("agy ACP prompt completed with terminal stopReason %q", stopReason)
		}
	}
}

func (d *acpDriver) Interrupt(ctx context.Context, conn *duplex.Conn) error {
	active := d.activeTurn(conn)
	if active == nil || active.sessionID == "" {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	return active.cancel(conn)
}

func (d *acpDriver) Steer(ctx context.Context, conn *duplex.Conn, msg engine.SteerMessage) (engine.SteerDelivery, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return engine.SteerDelivery{}, err
	}
	active := d.activeTurn(conn)
	if active == nil {
		return engine.SteerDelivery{}, engine.ErrSteerNotActive
	}
	request := &acpSteerRequest{text: msg.Text, ctx: ctx, done: make(chan struct{})}
	active.mu.Lock()
	if active.finished || active.jobCancelled || !active.promptActive {
		active.mu.Unlock()
		return engine.SteerDelivery{}, engine.ErrSteerNotActive
	}
	if active.pendingSteer != nil {
		active.mu.Unlock()
		return engine.SteerDelivery{}, errors.New("agy ACP steer is already pending")
	}
	active.pendingSteer = request
	if err := writeACPCancel(conn, active.sessionID); err != nil {
		active.pendingSteer = nil
		active.mu.Unlock()
		return engine.SteerDelivery{}, err
	}
	active.interruptRequested = true
	active.mu.Unlock()

	select {
	case <-request.done:
		return request.delivery, request.err
	case <-ctx.Done():
		active.mu.Lock()
		if request.completed {
			delivery, err := request.delivery, request.err
			active.mu.Unlock()
			return delivery, err
		}
		active.mu.Unlock()
		return engine.SteerDelivery{}, ctx.Err()
	}
}

func (d *acpDriver) newRPC(conn *duplex.Conn, emit duplex.EmitFunc) *acpRPC {
	controlTimeout := d.controlTimeout
	if controlTimeout <= 0 {
		controlTimeout = acpControlTimeout
	}
	return &acpRPC{
		driver:         d,
		conn:           conn,
		emit:           emit,
		controlTimeout: controlTimeout,
		idleTimeout:    d.idleTimeout,
	}
}

func (d *acpDriver) nextRequestID() string {
	return fmt.Sprintf("agentbus-%d", d.nextID.Add(1))
}

func (d *acpDriver) setActive(conn *duplex.Conn, active *activeACPTurn) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.active == nil {
		d.active = make(map[*duplex.Conn]*activeACPTurn)
	}
	d.active[conn] = active
}

func (d *acpDriver) clearActive(conn *duplex.Conn, active *activeACPTurn) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.active[conn] == active {
		delete(d.active, conn)
	}
}

func (d *acpDriver) activeTurn(conn *duplex.Conn) *activeACPTurn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.active[conn]
}

type acpRPC struct {
	driver         *acpDriver
	conn           *duplex.Conn
	emit           duplex.EmitFunc
	controlTimeout time.Duration
	idleTimeout    time.Duration
}

var errACPSettledIdle = errors.New("agy ACP went idle after its final message")

type acpAgentCapabilities struct {
	loadSession   bool
	resumeSession bool
}

func (c *acpRPC) initialize(ctx context.Context) (acpAgentCapabilities, error) {
	result, err := c.controlRequest(ctx, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"fs": map[string]any{
				"readTextFile":  false,
				"writeTextFile": false,
			},
			"terminal": false,
		},
		"clientInfo": map[string]any{
			"name":    "agentbus",
			"version": StreamSchema,
		},
	})
	if err != nil {
		return acpAgentCapabilities{}, err
	}
	object := resultMap(result)
	if protocolVersion(object["protocolVersion"]) != 1 {
		return acpAgentCapabilities{}, fmt.Errorf("unsupported ACP protocol version %v", object["protocolVersion"])
	}
	capabilities, _ := firstMap(object, "agentCapabilities")
	sessionCaps, _ := firstMap(capabilities, "sessionCapabilities", "session_capabilities")
	return acpAgentCapabilities{
		loadSession:   boolValue(capabilities["loadSession"]) || boolValue(capabilities["load_session"]),
		resumeSession: hasKey(sessionCaps, "resume"),
	}, nil
}

func (c *acpRPC) openSession(ctx context.Context, capabilities acpAgentCapabilities, resumeID, cwd string) (acpSessionInfo, error) {
	params := map[string]any{"cwd": cwd, "mcpServers": []any{}}
	method := "session/new"
	if resumeID != "" {
		switch {
		case capabilities.resumeSession:
			method = "session/resume"
		case capabilities.loadSession:
			method = "session/load"
		default:
			return acpSessionInfo{}, errors.New("agy ACP agent does not advertise session resume or loadSession")
		}
		params["sessionId"] = resumeID
	}
	result, err := c.controlRequest(ctx, method, params)
	if err != nil {
		return acpSessionInfo{}, err
	}
	return parseSessionInfo(result, resumeID)
}

func (c *acpRPC) setConfigOption(ctx context.Context, sessionID, configID, value string) (acpSelection, error) {
	result, err := c.controlRequest(ctx, "session/set_config_option", map[string]any{
		"sessionId": sessionID,
		"configId":  configID,
		"value":     value,
	})
	if err != nil {
		return acpSelection{}, err
	}
	object, ok := result.(map[string]any)
	if !ok {
		return acpSelection{}, fmt.Errorf("agy %s config response was not an object", configID)
	}
	return selectionFromConfigOptions(object["configOptions"]), nil
}

func (c *acpRPC) controlRequest(ctx context.Context, method string, params any) (any, error) {
	id, err := c.writeRequest(method, params)
	if err != nil {
		return nil, err
	}
	requestCtx, cancel := context.WithTimeout(ctx, c.controlTimeout)
	defer cancel()
	result, err := c.awaitResponse(requestCtx, method, id, nil)
	if err != nil && errors.Is(err, context.DeadlineExceeded) {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%s response: %w", method, ctx.Err())
		}
		return nil, fmt.Errorf("agy ACP %s was not acknowledged within %s", method, c.controlTimeout)
	}
	return result, err
}

func (c *acpRPC) writeRequest(method string, params any) (string, error) {
	id := c.driver.nextRequestID()
	if params == nil {
		params = map[string]any{}
	}
	if err := c.conn.WriteJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}); err != nil {
		return "", err
	}
	return id, nil
}

func (c *acpRPC) awaitResponse(ctx context.Context, method, id string, observer *acpTurnObserver) (any, error) {
	for {
		frame, err := c.nextTurnFrame(ctx, observer)
		if err != nil {
			if errors.Is(err, errACPSettledIdle) {
				return nil, err
			}
			return nil, fmt.Errorf("%s response: %w", method, err)
		}
		if handled, err := c.handleServerRequest(frame); handled || err != nil {
			if err != nil {
				return nil, err
			}
			continue
		}
		if isResponseTo(frame.Object, id) {
			return responseResult(frame.Object)
		}
		if isResponse(frame.Object) {
			continue
		}
		if observer != nil {
			observer.handle(frame)
		}
	}
}

// nextTurnFrame waits for the next frame. While a prompt is active it also
// reports errACPSettledIdle when the turn looks finished and agy stays silent.
func (c *acpRPC) nextTurnFrame(ctx context.Context, observer *acpTurnObserver) (duplex.Frame, error) {
	if observer == nil || c.idleTimeout <= 0 {
		return c.nextFrame(ctx)
	}
	for {
		idleCtx, cancel := context.WithTimeout(ctx, c.idleTimeout)
		frame, err := c.nextFrame(idleCtx)
		cancel()
		if err == nil || !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return frame, err
		}
		if observer.settled() {
			return duplex.Frame{}, errACPSettledIdle
		}
	}
}

func (c *acpRPC) nextFrame(ctx context.Context) (duplex.Frame, error) {
	select {
	case frame, ok := <-c.conn.Frames():
		if !ok {
			return duplex.Frame{}, duplex.ErrBackendExitedBeforeTerminal
		}
		if frame.Err != nil {
			return duplex.Frame{}, agyTransportReadError(frame.Err)
		}
		return frame, nil
	case <-ctx.Done():
		return duplex.Frame{}, ctx.Err()
	}
}

func agyTransportReadError(err error) error {
	var overlong *duplex.OverlongFrameError
	if errors.As(err, &overlong) {
		return fmt.Errorf("agy ACP transport: %w: %w", engine.ErrTransportFrameTooLarge, err)
	}
	return err
}

func (c *acpRPC) handleServerRequest(frame duplex.Frame) (bool, error) {
	method := firstString(frame.Object, "method")
	if method == "" {
		return false, nil
	}
	id, hasID := frame.Object["id"]
	if !hasID {
		return false, nil
	}
	params := paramsMap(frame.Object)
	if method == "session/request_permission" {
		return true, c.handlePermissionRequest(id, params)
	}
	return true, c.writeError(id, -32601, fmt.Sprintf("unsupported server request: %s", method))
}

func (c *acpRPC) handlePermissionRequest(id any, params map[string]any) error {
	active := c.driver.activeTurn(c.conn)
	if active == nil {
		return c.permissionTerminalError(id, "agy permission request arrived without an active session")
	}
	active.mu.Lock()
	defer active.mu.Unlock()
	if active.interruptRequested || active.jobCancelled {
		return c.writeResult(id, map[string]any{
			"outcome": map[string]any{"outcome": "cancelled"},
		})
	}

	wantKind := "allow_once"
	for _, raw := range anySlice(params["options"]) {
		option, ok := raw.(map[string]any)
		if !ok || firstString(option, "kind") != wantKind {
			continue
		}
		optionID, ok := option["optionId"]
		if !ok || strings.TrimSpace(stringValue(optionID)) == "" {
			continue
		}
		return c.writeResult(id, map[string]any{
			"outcome": map[string]any{
				"outcome":  "selected",
				"optionId": optionID,
			},
		})
	}
	return c.permissionTerminalError(id, fmt.Sprintf("agy permission request lacks offered %s option", wantKind))
}

func (c *acpRPC) permissionTerminalError(id any, message string) error {
	if err := c.writeError(id, -32602, message); err != nil {
		return errors.Join(errors.New(message), err)
	}
	return errors.New(message)
}

func (c *acpRPC) writeResult(id any, result any) error {
	return c.conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (c *acpRPC) writeError(id any, code int, message string) error {
	return c.conn.WriteJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error": map[string]any{
			"code":    code,
			"message": message,
		},
	})
}

type acpSelection struct {
	model  string
	effort string
}

type acpSessionInfo struct {
	sessionID string
	selection acpSelection
}

func parseSessionInfo(result any, fallbackSessionID string) (acpSessionInfo, error) {
	object, ok := result.(map[string]any)
	if !ok {
		return acpSessionInfo{}, errors.New("agy session response was not an object")
	}
	sessionID := firstString(object, "sessionId")
	if sessionID == "" {
		sessionID = strings.TrimSpace(fallbackSessionID)
	}
	if sessionID == "" {
		return acpSessionInfo{}, errors.New("agy session response missing sessionId")
	}
	selection := selectionFromConfigOptions(object["configOptions"])
	if selection.model == "" {
		if models, ok := firstMap(object, "models"); ok {
			selection.model = firstString(models, "currentModelId")
		}
	}
	return acpSessionInfo{
		sessionID: sessionID,
		selection: selection,
	}, nil
}

func selectionFromConfigOptions(raw any) acpSelection {
	var selection acpSelection
	for _, item := range anySlice(raw) {
		option, ok := item.(map[string]any)
		if !ok {
			continue
		}
		id := firstString(option, "id")
		category := firstString(option, "category")
		value := firstString(option, "currentValue")
		if value == "" {
			continue
		}
		switch {
		case id == "model" || category == "model":
			selection.model = value
		case id == "thought_level" || category == "thought_level":
			selection.effort = value
		}
	}
	return selection
}

type acpTurnObserver struct {
	emit               duplex.EmitFunc
	text               strings.Builder
	lastProgress       time.Time
	lastModel          string
	lastEffort         string
	pendingToolCalls   map[string]*acpToolCall
	pendingToolCallIDs []string
	emittedToolCallIDs map[string]struct{}
	lastUpdateWasText  bool
}

type acpToolCall struct {
	id                     string
	name                   string
	title                  string
	kind                   string
	status                 string
	workspaceWriteObserved bool
}

func (o *acpTurnObserver) handle(frame duplex.Frame) {
	if firstString(frame.Object, "method") != "session/update" {
		return
	}
	update := sessionUpdate(paramsMap(frame.Object))
	switch firstString(update, "sessionUpdate") {
	case "agent_message_chunk":
		content, _ := firstMap(update, "content")
		if text, _ := content["text"].(string); text != "" {
			o.text.WriteString(text)
			o.lastUpdateWasText = true
			o.emitEvent(engine.Event{Type: engine.EventAgentText, Text: text})
		}
	case "agent_thought_chunk":
		o.lastUpdateWasText = false
		content, _ := firstMap(update, "content")
		if text, _ := content["text"].(string); text != "" {
			o.emitEvent(engine.Event{Type: engine.EventReasoning, Text: text})
		}
		o.emitProgress()
	case "tool_call", "tool_call_update":
		o.lastUpdateWasText = false
		o.handleToolUse(update)
	case "config_option_update":
		o.handleConfigOptionUpdate(update)
	case "usage_update":
		o.emitProgress()
	}
}

func (o *acpTurnObserver) handleConfigOptionUpdate(update map[string]any) {
	selection := selectionFromConfigOptions(update["configOptions"])
	if selection.model == "" && selection.effort == "" {
		return
	}
	if selection.model == o.lastModel && selection.effort == o.lastEffort {
		return
	}
	o.lastModel = selection.model
	o.lastEffort = selection.effort
	o.emitEvent(engine.Event{
		Type:           engine.EventModelReported,
		ModelReported:  selection.model,
		EffortReported: selection.effort,
	})
}

func (o *acpTurnObserver) handleToolUse(update map[string]any) {
	toolCallID := firstString(update, "toolCallId")
	if toolCallID == "" {
		o.emitEvent(engine.Event{Type: engine.EventProgress})
		return
	}
	if _, emitted := o.emittedToolCallIDs[toolCallID]; emitted {
		return
	}
	if o.pendingToolCalls == nil {
		o.pendingToolCalls = make(map[string]*acpToolCall)
	}
	toolCall := o.pendingToolCalls[toolCallID]
	if toolCall == nil {
		toolCall = &acpToolCall{id: toolCallID}
		o.pendingToolCalls[toolCallID] = toolCall
		o.pendingToolCallIDs = append(o.pendingToolCallIDs, toolCallID)
	}
	toolCall.absorb(update)

	if isTerminalToolStatus(toolCall.status) {
		o.emitToolCall(toolCall)
		delete(o.pendingToolCalls, toolCallID)
		if o.emittedToolCallIDs == nil {
			o.emittedToolCallIDs = make(map[string]struct{})
		}
		o.emittedToolCallIDs[toolCallID] = struct{}{}
		return
	}
	o.emitEvent(engine.Event{Type: engine.EventProgress})
}

func isTerminalToolStatus(status string) bool {
	switch status {
	case "completed", "failed":
		return true
	default:
		return false
	}
}

func (o *acpTurnObserver) flushToolUses() {
	for _, toolCallID := range o.pendingToolCallIDs {
		toolCall, ok := o.pendingToolCalls[toolCallID]
		if !ok {
			continue
		}
		o.emitToolCall(toolCall)
		delete(o.pendingToolCalls, toolCallID)
	}
}

func (c *acpToolCall) absorb(update map[string]any) {
	if name := firstString(update, "name"); name != "" {
		c.name = name
	}
	if title := firstString(update, "title"); title != "" {
		c.title = title
	}
	if kind := firstString(update, "kind"); kind != "" {
		c.kind = kind
	}
	if status := firstString(update, "status"); status != "" {
		c.status = status
	}
	if hasACPDiffContent(update["content"]) || isAgyWorkspaceWriteKind(c.kind) || isAgyWorkspaceWriteTool(c.name) {
		c.workspaceWriteObserved = true
	}
}

func isAgyWorkspaceWriteKind(kind string) bool {
	switch kind {
	case "edit", "delete", "move":
		return true
	default:
		return false
	}
}

func isAgyWorkspaceWriteTool(name string) bool {
	switch name {
	case "write_file", "edit_file", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	default:
		return false
	}
}

func (o *acpTurnObserver) emitToolCall(toolCall *acpToolCall) {
	name := toolCall.name
	if name == "" && !toolCall.workspaceWriteObserved {
		name = toolCall.title
	}
	if name == "" {
		name = toolCall.kind
	}
	if name == "" {
		name = "tool"
	}
	metadata := map[string]any{"toolCallId": toolCall.id}
	if toolCall.kind != "" {
		metadata["kind"] = toolCall.kind
	}
	if toolCall.status != "" {
		metadata["status"] = toolCall.status
	}
	event := engine.Event{
		Type:                       engine.EventToolUse,
		Name:                       name,
		Metadata:                   metadata,
		ObservedWorkspaceWriteItem: toolCall.workspaceWriteObserved,
	}
	if !toolCall.workspaceWriteObserved {
		event.Text = name
		if toolCall.status != "" {
			event.Text += " (" + toolCall.status + ")"
		}
	}
	o.emitEvent(event)
}

func hasACPDiffContent(content any) bool {
	switch content := content.(type) {
	case map[string]any:
		return firstString(content, "type") == "diff"
	case []any:
		for _, item := range content {
			if block, ok := item.(map[string]any); ok && firstString(block, "type") == "diff" {
				return true
			}
		}
	}
	return false
}

func (o *acpTurnObserver) emitProgress() {
	now := time.Now()
	if !o.lastProgress.IsZero() && now.Sub(o.lastProgress) < progressEmissionInterval {
		return
	}
	o.lastProgress = now
	o.emitEvent(engine.Event{Type: engine.EventProgress})
}

func (o *acpTurnObserver) resultText() string {
	return o.text.String()
}

func (o *acpTurnObserver) settled() bool {
	return o.lastUpdateWasText && len(o.pendingToolCalls) == 0
}

func (o *acpTurnObserver) emitEvent(event engine.Event) {
	if o.emit != nil {
		o.emit(event)
	}
}

func absoluteCWD(cwd string) (string, error) {
	if strings.TrimSpace(cwd) == "" {
		var err error
		cwd, err = os.Getwd()
		if err != nil {
			return "", err
		}
	}
	return filepath.Abs(cwd)
}

func sessionUpdate(params map[string]any) map[string]any {
	if update, ok := params["update"].(map[string]any); ok {
		return update
	}
	return params
}

func responseResult(object map[string]any) (any, error) {
	if rawError, ok := object["error"]; ok {
		message := "request failed"
		providerMessage := ""
		providerCode := ""
		if errObject, ok := rawError.(map[string]any); ok {
			if value := firstString(errObject, "message"); value != "" {
				message = value
				providerMessage = value
			}
			if value := firstString(errObject, "code", "error_code", "errorCode"); value != "" {
				providerCode = value
			} else if code, exists := errObject["code"]; exists {
				providerCode = fmt.Sprint(code)
			}
			if data, ok := firstMap(errObject, "data"); ok {
				if value := firstString(data, "message"); value != "" {
					message += ": " + value
					if providerMessage == "" {
						providerMessage = value
					} else {
						providerMessage += ": " + value
					}
				}
				if providerCode == "" {
					providerCode = firstString(data, "code", "error_code", "errorCode")
				}
			}
		} else if value := strings.TrimSpace(stringValue(rawError)); value != "" {
			message = value
			providerMessage = value
		}
		cause := errors.New(message)
		if providerCode != "" || providerMessage != "" {
			return nil, &engine.ProviderFailureError{
				Evidence: engine.ProviderFailureEvidence{
					Class:   classifyAgyProviderFailure(providerCode, providerMessage),
					Code:    providerCode,
					Message: providerMessage,
				},
				Cause: cause,
			}
		}
		return nil, cause
	}
	result, ok := object["result"]
	if !ok {
		return nil, errors.New("response missing result")
	}
	return result, nil
}

func classifyAgyProviderFailure(_, message string) string {
	lower := strings.ToLower(strings.TrimSpace(message))
	if strings.Contains(lower, "authentication required") {
		return "authentication"
	}
	if strings.Contains(lower, "unknown model id") {
		return "model_unavailable"
	}
	return ""
}

func paramsMap(object map[string]any) map[string]any {
	if params, ok := object["params"].(map[string]any); ok {
		return params
	}
	return object
}

func resultMap(result any) map[string]any {
	object, _ := result.(map[string]any)
	return object
}

func firstMap(object map[string]any, keys ...string) (map[string]any, bool) {
	if object == nil {
		return nil, false
	}
	for _, key := range keys {
		if value, ok := object[key].(map[string]any); ok {
			return value, true
		}
	}
	return nil, false
}

func firstString(object map[string]any, keys ...string) string {
	if object == nil {
		return ""
	}
	for _, key := range keys {
		if value, ok := object[key]; ok {
			if text := strings.TrimSpace(stringValue(value)); text != "" {
				return text
			}
		}
	}
	return ""
}

func stringValue(value any) string {
	switch value := value.(type) {
	case string:
		return value
	case json.Number:
		return value.String()
	case float64:
		if value == float64(int64(value)) {
			return strconv.FormatInt(int64(value), 10)
		}
		return strconv.FormatFloat(value, 'f', -1, 64)
	default:
		return ""
	}
}

func anySlice(value any) []any {
	values, _ := value.([]any)
	return values
}

func boolValue(value any) bool {
	b, _ := value.(bool)
	return b
}

func hasKey(object map[string]any, key string) bool {
	if object == nil {
		return false
	}
	_, ok := object[key]
	return ok
}

func protocolVersion(value any) int {
	switch value := value.(type) {
	case float64:
		return int(value)
	case int:
		return value
	case json.Number:
		parsed, _ := strconv.Atoi(value.String())
		return parsed
	default:
		return 0
	}
}

func isResponse(object map[string]any) bool {
	_, hasID := object["id"]
	return hasID && firstString(object, "method") == ""
}

func isResponseTo(object map[string]any, id string) bool {
	return isResponse(object) && requestIDKey(object["id"]) == id
}

func requestIDKey(id any) string {
	switch value := id.(type) {
	case string:
		return value
	case json.Number:
		return value.String()
	case float64:
		if value == float64(int64(value)) {
			return strconv.FormatInt(int64(value), 10)
		}
	}
	return fmt.Sprint(id)
}
