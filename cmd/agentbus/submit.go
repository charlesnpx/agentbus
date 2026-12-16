package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	agentclient "github.com/charlesnpx/agentbus/client"
	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/daemonlaunch"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

const (
	submitWorkspaceKeyPrefix = "agentbus-v1-"
	submitRequestIDPrefix    = "agentbus-"
	submitMaxFrameBytes      = 4 * 1024 * 1024
	submitFrameHeadroomBytes = 64
)

type submittingProtocolClient interface {
	JobSubmit(context.Context, agentclient.JobSubmitParams) (agentclient.JobSubmitResult, error)
}

type helloResultClient interface {
	HelloResult() agentclient.HelloResult
}

type submitOptions struct {
	Backend       string
	PromptFile    string
	CWD           string
	WorkspaceKey  string
	Intent        engine.Intent
	InputMode     protocol.InputMode
	Model         string
	Effort        string
	Timeout       time.Duration
	TimeoutSet    bool
	SchemaFile    string
	RequestID     string
	ResumeJobID   string
	RetainSession bool
	Tags          map[string]string
}

type submitReceipt struct {
	RequestID       string                `json:"requestId"`
	WorkspaceKey    string                `json:"workspaceKey"`
	JobID           string                `json:"jobId"`
	State           protocol.PublicState  `json:"state"`
	Backend         string                `json:"backend"`
	Intent          engine.Intent         `json:"intent"`
	Deduplicated    bool                  `json:"deduplicated"`
	InputMode       protocol.InputMode    `json:"inputMode"`
	ModelRequested  string                `json:"modelRequested,omitempty"`
	EffortRequested string                `json:"effortRequested,omitempty"`
	Timeout         *submitReceiptTimeout `json:"timeout"`
	Queue           *submitReceiptQueue   `json:"queue,omitempty"`
}

type submitReceiptTimeout struct {
	EffectiveMS int64  `json:"effectiveMs"`
	Source      string `json:"source"`
}

type submitReceiptQueue struct {
	Position       int `json:"position"`
	BackendRunning int `json:"backendRunning"`
	BackendLimit   int `json:"backendLimit"`
	Running        int `json:"running"`
	Limit          int `json:"limit"`
}

type submitTagsFlag map[string]string

func (tags submitTagsFlag) String() string {
	if len(tags) == 0 {
		return ""
	}
	keys := make([]string, 0, len(tags))
	for key := range tags {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key+"="+tags[key])
	}
	return strings.Join(parts, ",")
}

func (tags *submitTagsFlag) Set(value string) error {
	if value == "" {
		return errors.New("--tag must not be empty")
	}
	key, tagValue, found := strings.Cut(value, "=")
	if !found || key == "" {
		return errors.New("--tag must be key=value with a non-empty key")
	}
	if *tags == nil {
		*tags = submitTagsFlag{}
	}
	(*tags)[key] = tagValue
	return nil
}

func printSubmitHelp(out io.Writer) {
	fmt.Fprint(out, `Usage: agentbus submit --backend <name> --prompt-file <path|-> [--cwd <abs-path>] [--workspace-key <key>] [--intent inspect|edit] [--no-steer] [--model <id>] [--effort <level>] [--timeout <duration>] [--schema-file <path>] [--request-id <id>] [--resume <job-id>] [--retain-session] [--tag <key=value>]... [--json]

Flags:
  --backend <name>          backend name (required)
  --prompt-file <path|->    read prompt from file, or - for stdin (required)
  --cwd <abs-path>          absolute working directory (default: current directory)
  --workspace-key <key>     explicit workspace key (default: agentbus-v1-<sha256> from canonical --cwd)
  --intent inspect|edit     task intent (default: inspect)
  --no-steer                submit a fixed-input task that rejects caller steering
  --model <id>              backend model override
  --effort <level>          backend effort override
  --timeout <duration>      execution timeout (default: daemon 2h; 0 or 0s means unlimited; max 4h)
  --schema-file <path>      optional JSON Schema output contract file
  --request-id <id>         caller-owned request identity for idempotent replay
  --resume <job-id>         resume a prior job; creates a new job with a fresh deadline
  --retain-session          request session retention; dispose with agentbus session discard <job-id>
  --tag <key=value>         task tag in key=value form (repeatable)
  --json                    no-op; submit always writes one JSON receipt line to stdout

Operational notices:
  Both intents run with host access. Inspect is a work instruction, not an enforced
  filesystem, network, credential, or tool-permission boundary; ordinary build/test
  artifacts, caches, temporary files, and local services are allowed.
  Finite tasks may receive one best-effort Agentbus deadline notice at 90% of
  execution time, even with fixed input (--no-steer).
`)
}

func (a *app) runSubmit(ctx context.Context, args []string, stdin io.Reader, out, errOut io.Writer, deprecatedAlias bool) int {
	if deprecatedAlias {
		fmt.Fprintln(errOut, `notice: "agentbus task" is a deprecated alias for "agentbus submit"`)
	}
	opts, code, ok := parseSubmitOptions(args, errOut)
	if !ok {
		return code
	}

	prompt, err := readSubmitPrompt(ctx, opts.PromptFile, stdin)
	if err != nil {
		return submitCommandError(errOut, opts.RequestID, err)
	}
	schema, err := readSubmitSchema(opts.SchemaFile)
	if err != nil {
		return submitCommandError(errOut, opts.RequestID, err)
	}

	params := agentclient.JobSubmitParams{
		WorkspaceKey: opts.WorkspaceKey,
		RequestID:    opts.RequestID,
		TaskSpec: agentclient.TaskSpec{
			Backend:       opts.Backend,
			CWD:           opts.CWD,
			Intent:        opts.Intent,
			InputMode:     opts.InputMode,
			ResumeJobID:   opts.ResumeJobID,
			RetainSession: opts.RetainSession,
			Model:         optionalSubmitString(opts.Model),
			Effort:        optionalSubmitString(opts.Effort),
			Prompt:        prompt,
			OutputSchema:  schema,
			Tags:          optionalSubmitTags(opts.Tags),
			TimeoutMS:     submitTimeoutMillis(opts.Timeout, opts.TimeoutSet),
		},
	}
	if err := validateSubmitFrameSize(params); err != nil {
		return submitCommandError(errOut, opts.RequestID, err)
	}

	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return submitCommandError(errOut, opts.RequestID, err)
	}
	defer client.Close()

	helloClient, ok := client.(helloResultClient)
	if !ok {
		return submitCommandError(errOut, opts.RequestID, errors.New("connected client does not expose protocol.hello metadata"))
	}
	if err := validateSubmitBackend(helloClient.HelloResult(), opts.Backend); err != nil {
		return submitCommandError(errOut, opts.RequestID, err)
	}

	submitter, ok := client.(submittingProtocolClient)
	if !ok {
		return submitCommandError(errOut, opts.RequestID, errors.New("connected client does not support job.submit"))
	}

	submitted, err := submitter.JobSubmit(ctx, params)
	if err != nil {
		return submitCommandError(errOut, opts.RequestID, err)
	}

	receipt := buildSubmitReceipt(opts, submitted)
	if err := writeJSON(out, receipt); err != nil {
		fmt.Fprintf(errOut, "agentbus: submit: requestId=%s jobId=%s: job admitted, write receipt: %v\n", opts.RequestID, submitted.JobID, err)
		return cliExitFailure
	}
	if submitted.Queue != nil {
		queue := submitted.Queue
		fmt.Fprintf(errOut, "notice: job is queued at position %d for backend %s (%d of %d backend slots in use, %d of %d daemon slots); it starts when a slot frees.\n",
			queue.Position, opts.Backend, queue.BackendRunning, queue.BackendLimit, queue.Running, queue.Limit)
	}
	return cliExitSuccess
}

func parseSubmitOptions(args []string, errOut io.Writer) (submitOptions, int, bool) {
	fs := flag.NewFlagSet("agentbus submit", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.Usage = func() { printSubmitHelp(errOut) }

	opts := submitOptions{
		Intent:    engine.IntentInspect,
		InputMode: protocol.InputModeSteerable,
	}
	var (
		intentRaw  string
		timeoutRaw string
		noSteer    bool
		tags       submitTagsFlag
	)

	fs.StringVar(&opts.Backend, "backend", "", "backend name")
	fs.StringVar(&opts.PromptFile, "prompt-file", "", "read prompt from file, or - for stdin")
	fs.StringVar(&opts.CWD, "cwd", "", "absolute working directory")
	fs.StringVar(&opts.WorkspaceKey, "workspace-key", "", "explicit workspace key")
	fs.StringVar(&intentRaw, "intent", string(engine.IntentInspect), "task intent: inspect or edit")
	fs.BoolVar(&noSteer, "no-steer", false, "submit a fixed-input task that rejects caller steering")
	fs.StringVar(&opts.Model, "model", "", "backend model")
	fs.StringVar(&opts.Effort, "effort", "", "backend effort")
	fs.StringVar(&timeoutRaw, "timeout", "", "execution timeout (default 2h; 0 or 0s means unlimited; maximum 4h)")
	fs.StringVar(&opts.SchemaFile, "schema-file", "", "optional JSON Schema output contract file")
	fs.StringVar(&opts.RequestID, "request-id", "", "caller-owned request identity")
	fs.StringVar(&opts.ResumeJobID, "resume", "", "resume a prior job")
	fs.BoolVar(&opts.RetainSession, "retain-session", false, "request session retention")
	fs.Var(&tags, "tag", "task tag in key=value form (repeatable)")
	_ = fs.Bool("json", false, "no-op; output is already JSON")

	if code, ok := parseFlags(fs, args); !ok {
		return submitOptions{}, code, false
	}
	if fs.NArg() != 0 {
		return submitOptions{}, submitUsageError(errOut, "submit does not accept positional arguments"), false
	}

	provided := make(map[string]bool)
	var emptyFlag string
	fs.Visit(func(f *flag.Flag) {
		provided[f.Name] = true
		if emptyFlag == "" && !isBoolFlag(f) && f.Value.String() == "" {
			emptyFlag = f.Name
		}
	})
	if emptyFlag != "" {
		return submitOptions{}, submitUsageError(errOut, "--%s must not be empty", emptyFlag), false
	}

	if opts.Backend == "" {
		return submitOptions{}, submitUsageError(errOut, "submit requires --backend"), false
	}
	if opts.PromptFile == "" {
		return submitOptions{}, submitUsageError(errOut, "submit requires --prompt-file"), false
	}

	if noSteer {
		opts.InputMode = protocol.InputModeFixed
	}

	opts.Intent = engine.Intent(intentRaw)
	if !opts.Intent.Valid() {
		return submitOptions{}, submitUsageError(errOut, "--intent must be inspect or edit"), false
	}

	if provided["timeout"] {
		parsed, err := parseSubmitTimeout(timeoutRaw)
		if err != nil {
			return submitOptions{}, submitUsageError(errOut, "%v", err), false
		}
		opts.Timeout = parsed
		opts.TimeoutSet = true
	}

	cwd := opts.CWD
	if cwd == "" {
		var err error
		cwd, err = os.Getwd()
		if err != nil {
			return submitOptions{}, commandError(errOut, fmt.Errorf("resolve working directory: %w", err)), false
		}
	}
	if !filepath.IsAbs(cwd) {
		return submitOptions{}, submitUsageError(errOut, "--cwd must be absolute"), false
	}
	opts.CWD = filepath.Clean(cwd)

	if opts.WorkspaceKey != "" {
		if err := validateSubmitIdentityPart("--workspace-key", opts.WorkspaceKey); err != nil {
			return submitOptions{}, submitUsageError(errOut, "%v", err), false
		}
	} else {
		workspaceKey, err := deriveSubmitWorkspaceKey(opts.CWD)
		if err != nil {
			return submitOptions{}, commandError(errOut, fmt.Errorf("derive workspace key: %w", err)), false
		}
		opts.WorkspaceKey = workspaceKey
	}

	if opts.RequestID != "" {
		if err := validateSubmitIdentityPart("--request-id", opts.RequestID); err != nil {
			return submitOptions{}, submitUsageError(errOut, "%v", err), false
		}
	} else {
		requestID, err := randomSubmitRequestID()
		if err != nil {
			return submitOptions{}, commandError(errOut, fmt.Errorf("generate request id: %w", err)), false
		}
		opts.RequestID = requestID
	}

	if len(tags) > 0 {
		cloned := make(map[string]string, len(tags))
		for key, value := range tags {
			cloned[key] = value
		}
		opts.Tags = cloned
	}

	return opts, 0, true
}

func submitUsageError(errOut io.Writer, format string, args ...any) int {
	fmt.Fprintf(errOut, "agentbus: "+format+"\n\n", args...)
	printSubmitHelp(errOut)
	return cliExitUsageOrRunning
}

func submitCommandError(errOut io.Writer, requestID string, err error) int {
	var startupErr *daemonlaunch.StartupError
	if errors.As(err, &startupErr) {
		fmt.Fprintf(errOut, "agentbus: submit: requestId=%s: %v\n", requestID, startupErr)
		return cliExitDaemonStartupFailure
	}
	var rpcErr *protocol.RPCError
	if errors.As(err, &rpcErr) && rpcErr != nil {
		if rpcErr.Object.Data.Code == protocol.ErrorQueueFull {
			fmt.Fprintf(errOut, "agentbus: submit: requestId=%s: code=%s: %s\n", requestID, rpcErr.Object.Data.Code, rpcErr.Object.Message)
			return cliExitQueueFull
		}
		if rpcErr.Object.Data.JobID != "" {
			if rpcErr.Object.Data.Code != "" {
				fmt.Fprintf(errOut, "agentbus: submit: requestId=%s relatedJobId=%s: code=%s: %s\n", requestID, rpcErr.Object.Data.JobID, rpcErr.Object.Data.Code, rpcErr.Object.Message)
			} else {
				fmt.Fprintf(errOut, "agentbus: submit: requestId=%s relatedJobId=%s: %s\n", requestID, rpcErr.Object.Data.JobID, rpcErr.Object.Message)
			}
			return cliExitFailure
		}
		if rpcErr.Object.Data.Code != "" {
			fmt.Fprintf(errOut, "agentbus: submit: requestId=%s: code=%s: %s\n", requestID, rpcErr.Object.Data.Code, rpcErr.Object.Message)
		} else {
			fmt.Fprintf(errOut, "agentbus: submit: requestId=%s: %s\n", requestID, rpcErr.Object.Message)
		}
		return cliExitFailure
	}
	if err != nil {
		fmt.Fprintf(errOut, "agentbus: submit: requestId=%s: %v\n", requestID, err)
	}
	return cliExitFailure
}

func validateSubmitIdentityPart(flagName, value string) error {
	if value == "" || len(value) > 256 || !utf8.ValidString(value) {
		return fmt.Errorf("%s must be non-empty valid UTF-8 of at most 256 bytes", flagName)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%s must not contain whitespace or control characters", flagName)
		}
	}
	return nil
}

func randomSubmitRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return submitRequestIDPrefix + hex.EncodeToString(b[:]), nil
}

func deriveSubmitWorkspaceKey(absCWD string) (string, error) {
	canonical, err := canonicalSubmitWorkspace(absCWD)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(canonical))
	return submitWorkspaceKeyPrefix + hex.EncodeToString(sum[:]), nil
}

func canonicalSubmitWorkspace(path string) (string, error) {
	if path == "" {
		return "", errors.New("working directory is empty")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	clean := filepath.Clean(abs)
	if evaluated, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(evaluated), nil
	}
	return evalSymlinksDeepestExisting(clean), nil
}

func evalSymlinksDeepestExisting(path string) string {
	var missing []string
	for current := path; ; current = filepath.Dir(current) {
		if _, err := os.Lstat(current); err == nil {
			if evaluated, evalErr := filepath.EvalSymlinks(current); evalErr == nil {
				parts := append([]string{evaluated}, missing...)
				return filepath.Clean(filepath.Join(parts...))
			}
			break
		}
		parent := filepath.Dir(current)
		if parent == current {
			break
		}
		missing = append([]string{filepath.Base(current)}, missing...)
	}
	return path
}

var submitTimeoutComponent = regexp.MustCompile(`([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|µs|μs|ms|s|m|h)`)

func parseSubmitTimeout(raw string) (time.Duration, error) {
	value := strings.TrimSpace(raw)
	if value == "0" {
		return 0, nil
	}
	if strings.HasPrefix(value, "-") {
		return 0, errors.New("--timeout must be non-negative")
	}
	numeric := value != ""
	hasDigit := false
	for index, character := range value {
		if index == 0 && (character == '+' || character == '-') {
			continue
		}
		if character < '0' || character > '9' {
			numeric = false
			break
		}
		hasDigit = true
	}
	if numeric && hasDigit {
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err == nil && seconds >= 0 {
			message := fmt.Sprintf("--timeout %s is missing a duration unit; use %ds", value, seconds)
			if seconds > 0 && seconds%60 == 0 {
				message += fmt.Sprintf(" or %dm", seconds/60)
			}
			return 0, errors.New(message)
		}
		return 0, fmt.Errorf("--timeout %s is missing a duration unit; use an explicit duration such as 40m or 2400s", value)
	}
	if _, err := time.ParseDuration(value); err != nil {
		return 0, fmt.Errorf("invalid --timeout %q: %w", raw, err)
	}
	// time.ParseDuration truncates sub-nanosecond fractions, so compute exact
	// milliseconds with big.Rat to reject fractional millisecond inputs.
	units := map[string]*big.Rat{
		"ns": big.NewRat(1, 1000000),
		"us": big.NewRat(1, 1000),
		"µs": big.NewRat(1, 1000),
		"μs": big.NewRat(1, 1000),
		"ms": big.NewRat(1, 1),
		"s":  big.NewRat(1000, 1),
		"m":  big.NewRat(60000, 1),
		"h":  big.NewRat(3600000, 1),
	}
	milliseconds := new(big.Rat)
	for _, part := range submitTimeoutComponent.FindAllStringSubmatch(value, -1) {
		amount, ok := new(big.Rat).SetString(part[1])
		if !ok {
			return 0, fmt.Errorf("invalid --timeout %q", raw)
		}
		milliseconds.Add(milliseconds, amount.Mul(amount, units[part[3]]))
	}
	if !milliseconds.IsInt() {
		return 0, errors.New("--timeout must be a whole number of milliseconds")
	}
	if milliseconds.Cmp(big.NewRat(protocol.MaxTimeout.Milliseconds(), 1)) > 0 {
		return 0, fmt.Errorf("--timeout must be at most %s", protocol.MaxTimeout)
	}
	return time.Duration(milliseconds.Num().Int64()) * time.Millisecond, nil
}

func readSubmitPrompt(ctx context.Context, path string, stdin io.Reader) (string, error) {
	if path == "-" {
		if stdin == nil {
			return "", errors.New("stdin is unavailable for --prompt-file -")
		}
		if err := ctx.Err(); err != nil {
			return "", fmt.Errorf("read --prompt-file -: %w", err)
		}
		type readResult struct {
			data []byte
			err  error
		}
		done := make(chan readResult, 1)
		go func() {
			raw, err := io.ReadAll(io.LimitReader(stdin, submitMaxFrameBytes+1))
			done <- readResult{data: raw, err: err}
		}()
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("read --prompt-file -: %w", ctx.Err())
		case res := <-done:
			if res.err != nil {
				return "", fmt.Errorf("read --prompt-file -: %w", res.err)
			}
			if len(res.data) == 0 {
				return "", errors.New("--prompt-file - is empty")
			}
			return string(res.data), nil
		}
	}
	raw, err := readBoundedFile(path, submitMaxFrameBytes+1)
	if err != nil {
		return "", fmt.Errorf("read --prompt-file %q: %w", path, err)
	}
	if len(raw) == 0 {
		return "", fmt.Errorf("--prompt-file %q is empty", path)
	}
	return string(raw), nil
}

func readSubmitSchema(path string) (json.RawMessage, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := readBoundedFile(path, submitMaxFrameBytes+1)
	if err != nil {
		return nil, fmt.Errorf("read --schema-file %q: %w", path, err)
	}
	if len(raw) > submitMaxFrameBytes {
		return nil, fmt.Errorf("--schema-file %q exceeds daemon frame limit (%d bytes)", path, submitMaxFrameBytes)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, fmt.Errorf("--schema-file %q is empty", path)
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("--schema-file %q does not contain valid JSON", path)
	}
	return append(json.RawMessage(nil), raw...), nil
}

func readBoundedFile(path string, maxBytes int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(io.LimitReader(file, maxBytes))
}

func validateSubmitFrameSize(params agentclient.JobSubmitParams) error {
	rawParams, err := json.Marshal(params)
	if err != nil {
		return fmt.Errorf("encode job.submit params: %w", err)
	}
	frame, err := json.Marshal(protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"1"`),
		Method:  protocol.MethodJobSubmit,
		Params:  rawParams,
	})
	if err != nil {
		return fmt.Errorf("encode job.submit request: %w", err)
	}
	if len(frame)+1+submitFrameHeadroomBytes > submitMaxFrameBytes {
		return fmt.Errorf("job.submit request frame (%d bytes) exceeds daemon limit (%d bytes)", len(frame)+1, submitMaxFrameBytes)
	}
	return nil
}

func validateSubmitBackend(hello agentclient.HelloResult, backend string) error {
	available := make([]string, 0, len(hello.BackendMetadata))
	for _, info := range hello.BackendMetadata {
		available = append(available, info.Name)
	}
	sort.Strings(available)
	for _, name := range available {
		if name == backend {
			return nil
		}
	}
	if len(available) == 0 {
		return fmt.Errorf("unknown backend %q; daemon advertised no backends", backend)
	}
	return fmt.Errorf("unknown backend %q; available backends: %s", backend, strings.Join(available, ", "))
}

func buildSubmitReceipt(opts submitOptions, submitted agentclient.JobSubmitResult) submitReceipt {
	var timeout *submitReceiptTimeout
	if submitted.Timeout != nil {
		timeout = &submitReceiptTimeout{
			EffectiveMS: submitted.Timeout.Effective,
			Source:      submitted.Timeout.Source,
		}
	}
	var queue *submitReceiptQueue
	if submitted.Queue != nil {
		q := submitted.Queue
		queue = &submitReceiptQueue{
			Position:       q.Position,
			BackendRunning: q.BackendRunning,
			BackendLimit:   q.BackendLimit,
			Running:        q.Running,
			Limit:          q.Limit,
		}
	}
	return submitReceipt{
		RequestID:       opts.RequestID,
		WorkspaceKey:    opts.WorkspaceKey,
		JobID:           submitted.JobID,
		State:           submitted.State,
		Backend:         opts.Backend,
		Intent:          opts.Intent,
		Deduplicated:    submitted.Deduplicated,
		InputMode:       opts.InputMode,
		ModelRequested:  opts.Model,
		EffortRequested: opts.Effort,
		Timeout:         timeout,
		Queue:           queue,
	}
}

func optionalSubmitString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func optionalSubmitTags(tags map[string]string) *map[string]string {
	if len(tags) == 0 {
		return nil
	}
	return &tags
}

func submitTimeoutMillis(timeout time.Duration, set bool) *int64 {
	if !set {
		return nil
	}
	ms := timeout.Milliseconds()
	return &ms
}
