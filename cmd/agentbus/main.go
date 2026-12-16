package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	agentclient "github.com/charlesnpx/agentbus/client"
	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/engine/adapter/agycli"
	"github.com/charlesnpx/agentbus/engine/adapter/claudecli"
	"github.com/charlesnpx/agentbus/engine/adapter/codexcli"
	"github.com/charlesnpx/agentbus/engine/adapter/cursorcli"
	"github.com/charlesnpx/agentbus/internal/agentbusserve"
	"github.com/charlesnpx/agentbus/internal/daemonlaunch"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

const (
	cliJSONSchema = 1

	cliExitSuccess              = 0
	cliExitFailure              = 1
	cliExitUsageOrRunning       = 2
	cliExitContractNoncompliant = 3
	cliExitJobFailed            = 4
	cliExitJobTimeout           = 5
	cliExitJobInterrupted       = 6
	cliExitJobCanceled          = 7
	cliExitUnknownJob           = 10
	cliExitDaemonStartupFailure = 11
	cliExitShutdownForced       = 13
	cliExitUnknownOutcome       = 14
	cliExitResultUnavailable    = 15
	cliExitObservationTimeout   = 16
	cliExitSteerRejected        = 17
	cliExitSteerUnknown         = 18
	cliExitQueueFull            = 19
	cliStatusDefaultLimit       = 50
	cliTranscriptFollowPageSize = 100
	shortSHA256HexLength        = 12
)

const cliObservationPollInterval = 250 * time.Millisecond

var version = "dev"

type app struct {
	version        string
	stateRoot      string
	backends       []engine.Backend
	daemonLauncher func(context.Context, daemonlaunch.Options) (daemonlaunch.Result, error)
	clientConnect  func(context.Context, agentclient.Options) (protocolClient, error)
	lineageEnv     *submitLineageEnv
}

type protocolClient interface {
	BackendInspect(context.Context, agentclient.BackendInspectParams) (agentclient.BackendInspectResult, error)
	JobGet(context.Context, agentclient.JobGetParams) (agentclient.JobGetResult, error)
	JobList(context.Context, agentclient.JobListParams) (agentclient.JobListResult, error)
	JobWait(context.Context, agentclient.JobWaitParams) (agentclient.JobWaitResult, error)
	JobTranscript(context.Context, agentclient.JobTranscriptParams) (agentclient.JobTranscriptResult, error)
	JobCancel(context.Context, agentclient.JobCancelParams) (agentclient.JobCancelResult, error)
	ArtifactsPrune(context.Context, agentclient.ArtifactsPruneParams) (agentclient.ArtifactsPruneResult, error)
	Close() error
}

func main() {
	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt)
	code := newDefaultApp().run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stopSignals()
	os.Exit(code)
}

func newDefaultApp() *app {
	a := &app{
		version:   version,
		stateRoot: os.Getenv("AGENTBUS_STATE_ROOT"),
	}
	a.backends = defaultBackends()
	return a
}

func defaultBackends() []engine.Backend {
	return []engine.Backend{
		codexcli.New(codexcli.Options{Binary: resolvedDefaultBackendBinary("codex")}),
		claudecli.New(claudecli.Options{Binary: resolvedDefaultBackendBinary("claude")}),
		cursorcli.New(cursorcli.Options{Binary: resolvedCursorBinary()}),
		agycli.New(agycli.Options{Binary: resolvedDefaultBackendBinary("agy")}),
	}
}

func resolvedDefaultBackendBinary(name string) string {
	path, err := exec.LookPath(name)
	if err != nil {
		return ""
	}
	return path
}

func resolvedCursorBinary() string {
	for _, name := range []string{"cursor-agent", "agent"} {
		if path, err := exec.LookPath(name); err == nil {
			return path
		}
	}
	return ""
}

func (a *app) run(ctx context.Context, args []string, stdin io.Reader, out, errOut io.Writer) int {
	if len(args) == 0 {
		printRootHelp(errOut)
		return 2
	}
	if args[0] == "--help" || args[0] == "-h" {
		printRootHelp(out)
		return 0
	}
	if args[0] == "help" {
		if len(args) == 1 {
			printRootHelp(out)
			return 0
		}
		if len(args) != 2 || !knownCommand(args[1]) {
			return usageError(errOut, "help accepts one known command")
		}
		printCommandHelp(out, args[1])
		return 0
	}
	if hasHelpFlag(args[1:]) {
		if knownCommand(args[0]) {
			printCommandHelp(out, args[0])
			return 0
		}
	}
	switch args[0] {
	case "version", "--version", "-V":
		return a.runVersion(args[1:], out, errOut)
	case "backends":
		return a.runBackends(ctx, args[1:], out, errOut)
	case "serve":
		return a.runServe(ctx, args[1:], errOut)
	case "submit":
		return a.runSubmit(ctx, args[1:], stdin, out, errOut, false)
	case "task":
		return a.runSubmit(ctx, args[1:], stdin, out, errOut, true)
	case "status":
		return a.runStatus(ctx, args[1:], out, errOut)
	case "wait":
		return a.runWait(ctx, args[1:], out, errOut)
	case "transcript":
		return a.runTranscript(ctx, args[1:], out, errOut)
	case "result":
		return a.runResult(ctx, args[1:], out, errOut)
	case "cancel":
		return a.runCancel(ctx, args[1:], out, errOut)
	case "prune":
		return a.runPrune(ctx, args[1:], out, errOut)
	case "steer":
		return a.runSteer(ctx, args[1:], stdin, out, errOut)
	case "session":
		return a.runSession(ctx, args[1:], out, errOut)
	default:
		return usageError(errOut, "unknown command %q", args[0])
	}
}

func knownCommand(command string) bool {
	switch command {
	case "version", "backends", "serve", "submit", "task", "status", "wait", "transcript", "result", "cancel", "prune", "steer", "session":
		return true
	default:
		return false
	}
}

func hasHelpFlag(args []string) bool {
	for _, arg := range args {
		if arg == "--help" || arg == "-h" {
			return true
		}
	}
	return false
}

func printCommandHelp(out io.Writer, command string) {
	switch command {
	case "version":
		fmt.Fprintln(out, "Usage: agentbus version [--json]")
	case "backends":
		fmt.Fprintln(out, "Usage: agentbus backends [--json]")
	case "serve":
		fmt.Fprintln(out, "Usage: agentbus serve [--foreground] [--max-jobs <n>] [--max-jobs-per-backend <n>] [--max-queued <n>] [--prune-interval 24h]")
		fmt.Fprintln(out, "Automatic pruning of expired diagnostics, transient Codex caches, and aged unretained or discarded Codex homes runs after readiness and every 24h; --prune-interval 0 disables it.")
		fmt.Fprintln(out, "New job.submit requests are rejected with backend_unavailable when the state-root filesystem has less than 64 MiB free.")
	case "submit":
		printSubmitHelp(out)
	case "task":
		fmt.Fprintln(out, `Note: "agentbus task" is a deprecated alias for "agentbus submit".`)
		printSubmitHelp(out)
	case "status":
		fmt.Fprintln(out, "Usage: agentbus status [<job-id>] [--workspace-key <key>] [--tag <key=value>] [--state <state>] [--parent-job <job-id>] [--root-job <job-id>] [--origin-session <session-id>] [--tree] [--limit <n>] [--before <cursor> | --all] [--json]")
	case "wait":
		fmt.Fprintln(out, "Usage: agentbus wait [<job-id>...] [--workspace-key <key>] [--tag <key=value>]... [--cursor <token>] [--ignore-finished] [--timeout 3m] [--quiet-after 3m] [--queued-after 5m] [--first-check-after 0s] [--json]")
		fmt.Fprintln(out, "Blocks until a matching job event occurs or --timeout expires. Exits 0 on events or normal timeout.")
	case "transcript":
		fmt.Fprintln(out, "Usage: agentbus transcript <job-id> [--follow] [--kind <kind>]... [--since <rfc3339>] [--since-ordinal <n>] [--last <n>] [--limit <n>] [--json]")
	case "result":
		fmt.Fprintln(out, "Usage: agentbus result <job-id> [--wait [--wait-timeout <duration>]] [--json]")
		fmt.Fprintln(out, "The observation timeout defaults to 30m and never cancels or extends the job.")
	case "cancel":
		fmt.Fprintln(out, "Usage: agentbus cancel <job-id> [--json]")
	case "prune":
		fmt.Fprintln(out, "Usage: agentbus prune [--apply] [--successful-older-than 168h] [--failed-older-than 720h] [--json]")
		fmt.Fprintln(out, "Preview or remove expired diagnostics (log, transcript), transient Codex home caches (codex_cache), and aged unretained, discarded, or orphaned Codex homes (codex_session); results, job history, and retained conversation homes are preserved.")
	case "steer":
		fmt.Fprintln(out, "Usage: agentbus steer <job-id> --request-id <messageId> --message-file <path|-> [--json]")
	case "session":
		fmt.Fprintln(out, "Usage: agentbus session discard <job-id> [--json]")
		fmt.Fprintln(out, "Permanently removes resume capability for the whole Codex conversation, including retained descendants.")
	default:
		printRootHelp(out)
	}
}

func (a *app) runBackends(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("backends", errOut)
	jsonOut := fs.Bool("json", false, "emit backend.inspect response")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		return usageError(errOut, "backends does not accept positional arguments")
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "backends", err)
	}
	defer client.Close()
	result, err := client.BackendInspect(ctx, agentclient.BackendInspectParams{})
	if err != nil {
		return protocolCommandError(errOut, "backends", err)
	}
	if *jsonOut {
		return writeOrError(out, errOut, result)
	}
	for _, backend := range result.Backends {
		fmt.Fprintf(out, "backend=%s", backend.Backend)
		if backend.ExecutablePath != "" {
			fmt.Fprintf(out, " executablePath=%q", backend.ExecutablePath)
		}
		if backend.Version != "" {
			fmt.Fprintf(out, " version=%q", backend.Version)
		}
		if backend.DefaultModel != "" {
			fmt.Fprintf(out, " defaultModel=%q", backend.DefaultModel)
		}
		if backend.DefaultEffort != "" {
			fmt.Fprintf(out, " defaultEffort=%q", backend.DefaultEffort)
		}
		if backend.Error != "" {
			fmt.Fprintf(out, " error=%q", backend.Error)
		}
		fmt.Fprintln(out)
	}
	return 0
}

func (a *app) runVersion(args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("version", errOut)
	jsonOut := fs.Bool("json", false, fmt.Sprintf("emit JSON: {\"schema\":%d,\"version\":\"...\",\"protocolVersion\":%d}", cliJSONSchema, protocol.Version))
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		return usageError(errOut, "version does not accept positional arguments")
	}
	if *jsonOut {
		return writeOrError(out, errOut, versionOutput{Schema: cliJSONSchema, Version: a.version, ProtocolVersion: protocol.Version})
	}
	fmt.Fprintf(out, "agentbus %s protocol %d\n", a.version, protocol.Version)
	return 0
}

func (a *app) runServe(ctx context.Context, args []string, errOut io.Writer) int {
	fs := newCommandFlagSet("serve", errOut)
	foreground := fs.Bool("foreground", false, "run daemon in foreground")
	maxJobs := fs.Int("max-jobs", 12, "maximum concurrent jobs across all backends (positive integer)")
	maxJobsPerBackend := fs.Int("max-jobs-per-backend", 12, "maximum concurrent jobs per backend (positive integer)")
	maxQueued := fs.Int("max-queued", 64, "maximum waiting jobs before submissions are rejected (positive integer)")
	pruneInterval := fs.Duration("prune-interval", 24*time.Hour, "automatic prune interval for expired diagnostics and Codex session cleanup (default 24h; 0 disables automatic pruning)")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		return usageError(errOut, "serve does not accept positional arguments")
	}
	if *maxJobs <= 0 || *maxJobsPerBackend <= 0 || *maxQueued <= 0 {
		return usageError(errOut, "--max-jobs, --max-jobs-per-backend, and --max-queued must be positive integers")
	}
	if *pruneInterval < 0 {
		return usageError(errOut, "--prune-interval cannot be negative")
	}
	if !*foreground {
		if err := a.startBackgroundDaemon(ctx, *maxJobs, *maxJobsPerBackend, *maxQueued, *pruneInterval); err != nil {
			return protocolCommandError(errOut, "serve", err)
		}
		return 0
	}
	defaults, err := configuredBackendDefaults()
	if err != nil {
		return serveCommandError(errOut, err)
	}
	codexAuthHome := os.Getenv("CODEX_HOME")
	serveCtx, stopSignals := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()
	err = agentbusserve.Serve(serveCtx, agentbusserve.Config{
		Release:           a.version,
		StateRoot:         a.stateRoot,
		Backends:          append([]engine.Backend(nil), a.backends...),
		BackendDefaults:   defaults,
		CodexAuthHome:     codexAuthHome,
		MaxJobs:           *maxJobs,
		MaxJobsPerBackend: *maxJobsPerBackend,
		MaxQueued:         *maxQueued,
		PruneInterval:     *pruneInterval,
	})
	if err != nil {
		return serveCommandError(errOut, err)
	}
	return 0
}

func configuredBackendDefaults() (map[string]agentbusserve.BackendDefaults, error) {
	defaults := make(map[string]agentbusserve.BackendDefaults)
	for _, backend := range []string{"codex", "claude", "cursor", "agy"} {
		prefix := "AGENTBUS_" + strings.ToUpper(backend) + "_DEFAULT_"
		for _, field := range []string{"MODEL", "EFFORT"} {
			if value, set := os.LookupEnv(prefix + field); set && value == "" {
				return nil, fmt.Errorf("%s%s must be nonempty when set", prefix, field)
			}
		}
		selection := agentbusserve.BackendDefaults{
			Model:  os.Getenv(prefix + "MODEL"),
			Effort: os.Getenv(prefix + "EFFORT"),
		}
		if selection.Model != "" || selection.Effort != "" {
			defaults[backend] = selection
		}
	}
	return defaults, nil
}

func (a *app) startBackgroundDaemon(ctx context.Context, maxJobs, maxJobsPerBackend, maxQueued int, pruneInterval time.Duration) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	launcher := daemonlaunch.Launch
	if a.daemonLauncher != nil {
		launcher = a.daemonLauncher
	}
	args := []string{
		"serve", "--foreground",
		"--max-jobs", strconv.Itoa(maxJobs),
		"--max-jobs-per-backend", strconv.Itoa(maxJobsPerBackend),
		"--max-queued", strconv.Itoa(maxQueued),
	}
	args = append(args, "--prune-interval", pruneInterval.String())
	result, err := launcher(ctx, daemonlaunch.Options{
		CommandPath: exe,
		Args:        args,
		StateRoot:   a.stateRoot,
		Timeout:     daemonlaunch.DefaultTimeout,
		Starter:     startDaemonProcess,
	})
	if err != nil {
		return err
	}
	if result.ExistingDaemon {
		return nil
	}
	if result.PID <= 0 {
		killErr := result.KillAndWait()
		return errors.Join(fmt.Errorf("daemon launcher returned invalid pid %d", result.PID), killErr)
	}
	root := result.CanonicalStateRoot
	if root == "" {
		root = a.stateRoot
	}
	if root == "" {
		root, err = engine.ResolveStateRoot()
		if err != nil {
			killErr := result.KillAndWait()
			return errors.Join(err, killErr)
		}
	}
	pidPath := filepath.Join(root, "agentbus.pid")
	if err := atomicWriteFile(pidPath, []byte(fmt.Sprintf("%d\n", result.PID)), 0o600); err != nil {
		removeErr := os.Remove(pidPath)
		if errors.Is(removeErr, os.ErrNotExist) {
			removeErr = nil
		}
		killErr := result.KillAndWait()
		return errors.Join(err, removeErr, killErr)
	}
	return nil
}

type daemonProcess struct {
	cmd *exec.Cmd
}

func startDaemonProcess(config daemonlaunch.ProcessConfig) (daemonlaunch.Process, error) {
	cmd := exec.Command(config.CommandPath, config.Args...)
	cmd.Env = config.Env
	cmd.ExtraFiles = config.ExtraFiles
	cmd.Stdin = config.Stdin
	cmd.Stdout = config.Stdout
	cmd.Stderr = config.Stderr
	if config.Setsid {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return daemonProcess{cmd: cmd}, nil
}

func (process daemonProcess) PID() int {
	return process.cmd.Process.Pid
}

func (process daemonProcess) Kill() error {
	return process.cmd.Process.Kill()
}

func (process daemonProcess) Wait() error {
	return process.cmd.Wait()
}

func atomicWriteFile(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	return os.Chmod(path, mode)
}

func (a *app) runStatus(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("status", errOut)
	jsonOut := fs.Bool("json", false, "emit the protocol response")
	workspaceKey := fs.String("workspace-key", "", "filter list by submitter workspace key")
	parentJob := fs.String("parent-job", "", "filter list by direct parent job ID")
	rootJob := fs.String("root-job", "", "filter list by root job ID")
	originSession := fs.String("origin-session", "", "filter list by origin session ID")
	tree := fs.Bool("tree", false, "render jobs as an ASCII lineage tree")
	limit := fs.Int("limit", cliStatusDefaultLimit, "limit list results (default 50 newest jobs)")
	before := fs.String("before", "", "continue a truncated list from its nextCursor")
	all := fs.Bool("all", false, "list all matching jobs")
	var tagValues []string
	fs.Func("tag", "filter list by key=value (repeatable)", func(value string) error {
		tagValues = append(tagValues, value)
		return nil
	})
	var stateValues []string
	fs.Func("state", "filter list by public state (repeatable)", func(value string) error {
		stateValues = append(stateValues, value)
		return nil
	})
	jobID, code, ok := parseJobFlags(fs, args, false)
	if !ok {
		return code
	}
	limitSet := transcriptFlagSet(fs, "limit")
	beforeSet := transcriptFlagSet(fs, "before")
	listFlagsSet := transcriptFlagSet(fs, "workspace-key") || transcriptFlagSet(fs, "tag") || transcriptFlagSet(fs, "state") ||
		transcriptFlagSet(fs, "parent-job") || transcriptFlagSet(fs, "root-job") || transcriptFlagSet(fs, "origin-session") ||
		limitSet || beforeSet || transcriptFlagSet(fs, "all")
	if jobID != "" && listFlagsSet {
		return usageError(errOut, "--workspace-key, --tag, --state, --parent-job, --root-job, --origin-session, --limit, --before, and --all apply only without a job ID")
	}
	if *all && (limitSet || beforeSet) {
		return usageError(errOut, "--all cannot be combined with --limit or --before")
	}
	if *limit <= 0 {
		return usageError(errOut, "--limit must be a positive integer")
	}
	var listParams agentclient.JobListParams
	if jobID == "" {
		var err error
		listParams, err = a.statusListParams(*workspaceKey, *parentJob, *rootJob, *originSession, tagValues, stateValues)
		if err != nil {
			return commandError(errOut, fmt.Errorf("status list parameters: %w", err))
		}
		if !*all {
			if !*tree || limitSet {
				listParams.Limit = *limit
			}
			listParams.Cursor = *before
		}
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "status", err)
	}
	defer client.Close()
	if jobID == "" {
		list, err := client.JobList(ctx, listParams)
		if err != nil {
			return protocolCommandError(errOut, "status", err)
		}
		if *jsonOut {
			return writeOrError(out, errOut, list)
		}
		if *tree {
			printJobTree(out, list.Jobs)
		} else {
			for _, summary := range list.Jobs {
				printJobSummary(out,
					summary.JobID,
					summary.State,
					summary.Backend,
					summary.Cleanup,
					summary.CreatedAt,
					summary.QueuedAt,
					summary.FailureClass,
					summary.Contract,
					summary.Tags,
					summary.ItemCount,
					summary.LastItemAt,
					summary.LastActivityAt,
					summary.Liveness,
				)
			}
		}
		if list.Truncated {
			fmt.Fprintf(errOut, "agentbus: status list truncated; continue with --before <cursor> --limit %d (nextCursor=%s)\n", *limit, list.NextCursor)
		}
		return 0
	}

	record, err := client.JobGet(ctx, agentclient.JobGetParams{JobID: jobID})
	if err != nil {
		return protocolCommandError(errOut, "status", err)
	}
	if *tree {
		rootID := record.RootJobID
		if rootID == "" {
			rootID = record.JobID
		}
		list, err := client.JobList(ctx, agentclient.JobListParams{RootJobID: rootID})
		if err != nil {
			return protocolCommandError(errOut, "status", err)
		}
		if *jsonOut {
			return writeOrError(out, errOut, list)
		}
		printJobTree(out, list.Jobs)
		return cliExitSuccess
	}
	if *jsonOut {
		if code := writeOrError(out, errOut, record); code != 0 {
			return code
		}
	} else {
		printJobRecordStatus(out, record)
	}
	return cliExitSuccess
}

func (a *app) statusListParams(workspaceKey, parentJobID, rootJobID, originSessionID string, tagValues, stateValues []string) (agentclient.JobListParams, error) {
	tags, err := parseTagFilters(tagValues)
	if err != nil {
		return agentclient.JobListParams{}, err
	}
	states, err := parseStateFilters(stateValues)
	if err != nil {
		return agentclient.JobListParams{}, err
	}
	return agentclient.JobListParams{
		WorkspaceKey:    workspaceKey,
		ParentJobID:     parentJobID,
		RootJobID:       rootJobID,
		OriginSessionID: originSessionID,
		Tags:            tags,
		States:          states,
	}, nil
}

func (a *app) runWait(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("wait", errOut)
	jsonOut := fs.Bool("json", false, "emit the job.wait response")
	workspaceKey := fs.String("workspace-key", "", "watch jobs with this submitter workspace key")
	var tagValues []string
	fs.Func("tag", "watch jobs matching key=value (repeatable)", func(value string) error {
		tagValues = append(tagValues, value)
		return nil
	})
	cursor := fs.String("cursor", "", "stateless cursor token from a prior wait")
	ignoreFinished := fs.Bool("ignore-finished", false, "seed cursor with currently terminal jobs before waiting")
	timeoutValue := fs.String("timeout", "3m", "maximum wait duration (default 3m, max 4h)")
	quietAfterValue := fs.String("quiet-after", "3m", "emit quiet after this duration without activity (0s disables)")
	queuedAfterValue := fs.String("queued-after", "5m", "emit queued_too_long after this duration queued (0s disables)")
	firstCheckAfterValue := fs.String("first-check-after", "0s", "emit first_check once after running for this duration (0s disables)")

	jobIDs, code, ok := parseMultiJobFlags(fs, args)
	if !ok {
		return code
	}
	for _, id := range jobIDs {
		if strings.TrimSpace(id) == "" {
			return usageError(errOut, "job IDs must not be empty")
		}
	}
	tags, err := parseTagFilters(tagValues)
	if err != nil {
		return usageError(errOut, "%v", err)
	}
	hasJobIDs := len(jobIDs) > 0
	hasFilter := *workspaceKey != "" || len(tags) > 0
	if !hasJobIDs && !hasFilter {
		return usageError(errOut, "wait requires at least one job ID, --workspace-key, or --tag")
	}
	if hasJobIDs && hasFilter {
		return usageError(errOut, "job IDs cannot be combined with --workspace-key or --tag")
	}
	if *ignoreFinished && *cursor != "" {
		return usageError(errOut, "--ignore-finished cannot be combined with --cursor")
	}
	timeout, err := parseWaitFlagDuration("--timeout", *timeoutValue, false)
	if err != nil {
		return usageError(errOut, "%v", err)
	}
	if timeout > protocol.MaxTimeout {
		return usageError(errOut, "--timeout must not exceed %s", protocol.MaxTimeout)
	}
	quietAfter, err := parseWaitFlagDuration("--quiet-after", *quietAfterValue, true)
	if err != nil {
		return usageError(errOut, "%v", err)
	}
	queuedAfter, err := parseWaitFlagDuration("--queued-after", *queuedAfterValue, true)
	if err != nil {
		return usageError(errOut, "%v", err)
	}
	firstCheckAfter, err := parseWaitFlagDuration("--first-check-after", *firstCheckAfterValue, true)
	if err != nil {
		return usageError(errOut, "%v", err)
	}

	params := agentclient.JobWaitParams{
		JobIDs:            jobIDs,
		WorkspaceKey:      *workspaceKey,
		Tags:              tags,
		Cursor:            *cursor,
		IgnoreFinished:    *ignoreFinished,
		TimeoutMS:         timeout.Milliseconds(),
		QuietAfterMS:      quietAfter.Milliseconds(),
		QueuedAfterMS:     queuedAfter.Milliseconds(),
		FirstCheckAfterMS: firstCheckAfter.Milliseconds(),
	}

	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "wait", err)
	}
	defer client.Close()

	result, err := client.JobWait(ctx, params)
	if err != nil {
		return protocolCommandError(errOut, "wait", err)
	}
	if result.Events == nil {
		result.Events = []agentclient.WaitEventWire{}
	}
	if *jsonOut {
		return writeOrError(out, errOut, result)
	}
	if result.TimedOut || len(result.Events) == 0 {
		fmt.Fprintln(out, "no event")
		fmt.Fprintf(out, "cursor=%s\n", result.Cursor)
		return cliExitSuccess
	}
	for _, ev := range result.Events {
		fmt.Fprintf(out, "%s %s state=%s", ev.Event, ev.JobID, ev.State)
		if ev.Liveness != "" {
			fmt.Fprintf(out, " liveness=%s", ev.Liveness)
		}
		if len(ev.Tags) > 0 {
			fmt.Fprintf(out, " tags=%s", formatTags(ev.Tags))
		}
		fmt.Fprintln(out)
	}
	fmt.Fprintf(out, "cursor=%s\n", result.Cursor)
	return cliExitSuccess
}

func parseWaitFlagDuration(flagName, value string, allowZero bool) (time.Duration, error) {
	if allowZero && strings.TrimSpace(value) == "0" {
		return 0, nil
	}
	if _, err := strconv.ParseFloat(value, 64); err == nil && strings.TrimSpace(value) == value && value != "" {
		unitful := value + "s"
		parsed, parseErr := time.ParseDuration(unitful)
		if parseErr == nil {
			alternate := parsed.String()
			if parsed%time.Minute == 0 {
				alternate = fmt.Sprintf("%dm", parsed/time.Minute)
			}
			return 0, fmt.Errorf("%s: %s is ambiguous; use %s or %s", flagName, value, unitful, alternate)
		}
		return 0, fmt.Errorf("%s: %s is ambiguous; include a unit, for example 180s or 3m", flagName, value)
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s requires a duration with an explicit unit: %w", flagName, err)
	}
	if allowZero {
		if duration < 0 {
			return 0, fmt.Errorf("%s must not be negative", flagName)
		}
		if duration > 0 && duration < time.Millisecond {
			return 0, fmt.Errorf("%s must be 0 or at least 1ms", flagName)
		}
		return duration, nil
	}
	if duration < time.Millisecond {
		return 0, fmt.Errorf("%s must be at least 1ms", flagName)
	}
	return duration, nil
}

func (a *app) runTranscript(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("transcript", errOut)
	jsonOut := fs.Bool("json", false, "emit the job.transcript response")
	follow := fs.Bool("follow", false, "follow transcript items until the job is terminal and pages are drained")
	var kinds []string
	fs.Func("kind", "include transcript kind (repeatable)", func(value string) error {
		kinds = append(kinds, value)
		return nil
	})
	since := fs.String("since", "", "include items after this RFC3339 timestamp")
	sinceOrdinal := fs.Int("since-ordinal", 0, "include items after this ordinal")
	last := fs.Int("last", 0, "include the last N matching items")
	limit := fs.Int("limit", 0, "limit matching items")
	jobID, code, ok := parseJobFlags(fs, args, true)
	if !ok {
		return code
	}

	params := agentclient.JobTranscriptParams{JobID: jobID, Kinds: append([]string(nil), kinds...)}
	if transcriptFlagSet(fs, "since") {
		parsed, err := time.Parse(time.RFC3339Nano, *since)
		if err != nil {
			return usageError(errOut, "--since requires an RFC3339 timestamp: %v", err)
		}
		params.Since = &parsed
	}
	if transcriptFlagSet(fs, "since-ordinal") {
		params.SinceOrdinal = sinceOrdinal
	}
	if transcriptFlagSet(fs, "last") {
		params.Last = last
	}
	if transcriptFlagSet(fs, "limit") {
		params.Limit = limit
	}

	if *follow {
		if transcriptFlagSet(fs, "since") || transcriptFlagSet(fs, "last") || transcriptFlagSet(fs, "limit") {
			return usageError(errOut, "--follow can be combined with --kind and --since-ordinal, but not --since, --last, or --limit")
		}
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "transcript", err)
	}
	defer client.Close()
	if *follow {
		return a.followTranscript(ctx, client, jobID, kinds, *sinceOrdinal, transcriptFlagSet(fs, "since-ordinal"), *jsonOut, out, errOut)
	}
	transcript, err := client.JobTranscript(ctx, params)
	if err != nil {
		return protocolCommandError(errOut, "transcript", err)
	}
	if *jsonOut {
		if code := writeOrError(out, errOut, transcript); code != 0 {
			return code
		}
	} else {
		printJobTranscript(out, transcript, transcriptIsDigestRequest(params))
	}
	return cliExitSuccess
}

func transcriptFlagSet(fs *flag.FlagSet, name string) bool {
	set := false
	fs.Visit(func(current *flag.Flag) {
		if current.Name == name {
			set = true
		}
	})
	return set
}

func transcriptIsDigestRequest(params agentclient.JobTranscriptParams) bool {
	return len(params.Kinds) == 0 && params.Since == nil && params.SinceOrdinal == nil && params.Last == nil && params.Limit == nil
}

func printJobTranscript(out io.Writer, transcript agentclient.JobTranscriptResult, digest bool) {
	fmt.Fprintf(out, "state=%s itemCount=%d", transcript.State, transcript.ItemCount)
	if transcript.Liveness != "" {
		fmt.Fprintf(out, " liveness=%s", transcript.Liveness)
	}
	fmt.Fprintf(out, " gap=%t", transcript.Gap)
	if transcript.Pruned {
		fmt.Fprint(out, " pruned=true")
	}
	fmt.Fprintln(out)
	if digest {
		fmt.Fprintf(out, "counts message=%d reasoning=%d tool=%d toolResult=%d fileChange=%d warning=%d error=%d\n",
			transcript.Counts["message"],
			transcript.Counts["reasoning"],
			transcript.Counts["tool"],
			transcript.Counts["toolResult"],
			transcript.Counts["fileChange"],
			transcript.Counts["warning"],
			transcript.Counts["error"],
		)
	}
	for _, item := range transcript.Items {
		fmt.Fprintf(out, "%d kind=%s at=%s", item.Ordinal, item.Kind, humanTime(item.At))
		if item.Name != "" {
			fmt.Fprintf(out, " name=%q", item.Name)
		}
		if item.Text != "" {
			fmt.Fprintf(out, " text=%q", item.Text)
		}
		if item.Truncated {
			fmt.Fprint(out, " truncated=true")
		}
		fmt.Fprintln(out)
	}
}

type transcriptFollowSummary struct {
	Type      string               `json:"type"`
	State     protocol.PublicState `json:"state"`
	Liveness  protocol.Liveness    `json:"liveness,omitempty"`
	ItemCount int                  `json:"itemCount"`
	Counts    map[string]int       `json:"counts"`
	FirstAt   *time.Time           `json:"firstAt,omitempty"`
	LastAt    *time.Time           `json:"lastAt,omitempty"`
	Gap       bool                 `json:"gap"`
}

func (a *app) followTranscript(ctx context.Context, client protocolClient, jobID string, kinds []string, startOrdinal int, hasStartOrdinal, jsonOut bool, out, errOut io.Writer) int {
	cursor := 0
	if hasStartOrdinal {
		cursor = startOrdinal
	}
	pageSize := cliTranscriptFollowPageSize
	delay := cliObservationPollInterval
	var latest agentclient.JobTranscriptResult
	for {
		sinceOrdinal := cursor
		page, err := client.JobTranscript(ctx, agentclient.JobTranscriptParams{
			JobID:        jobID,
			Kinds:        append([]string(nil), kinds...),
			SinceOrdinal: &sinceOrdinal,
			Limit:        &pageSize,
		})
		if err != nil {
			if errors.Is(err, context.Canceled) && ctx.Err() != nil {
				if err := writeTranscriptFollowSummary(out, latest, jsonOut); err != nil {
					return commandError(errOut, err)
				}
				return cliExitSuccess
			}
			return protocolCommandError(errOut, "transcript", err)
		}
		latest = page
		for _, item := range page.Items {
			if item.Ordinal <= cursor {
				continue
			}
			if jsonOut {
				if code := writeOrError(out, errOut, item); code != 0 {
					return code
				}
			} else {
				printTranscriptItem(out, item)
			}
			cursor = item.Ordinal
		}
		if page.State.IsTerminal() && len(page.Items) < pageSize {
			break
		}
		if !page.State.IsTerminal() && len(page.Items) < pageSize {
			if !waitForObservation(ctx, delay, 0) {
				if err := writeTranscriptFollowSummary(out, latest, jsonOut); err != nil {
					return commandError(errOut, err)
				}
				return cliExitSuccess
			}
			if delay < 2*time.Second {
				delay *= 2
				if delay > 2*time.Second {
					delay = 2 * time.Second
				}
			}
		}
	}
	if err := writeTranscriptFollowSummary(out, latest, jsonOut); err != nil {
		return commandError(errOut, err)
	}
	return cliExitSuccess
}

func printTranscriptItem(out io.Writer, item agentclient.TranscriptItem) {
	fmt.Fprintf(out, "%d kind=%s at=%s", item.Ordinal, item.Kind, humanTime(item.At))
	if item.Name != "" {
		fmt.Fprintf(out, " name=%q", item.Name)
	}
	if item.Text != "" {
		fmt.Fprintf(out, " text=%q", item.Text)
	}
	if item.Truncated {
		fmt.Fprint(out, " truncated=true")
	}
	fmt.Fprintln(out)
}

func writeTranscriptFollowSummary(out io.Writer, transcript agentclient.JobTranscriptResult, jsonOut bool) error {
	if jsonOut {
		return writeJSON(out, transcriptFollowSummary{
			Type: "summary", State: transcript.State, Liveness: transcript.Liveness,
			ItemCount: transcript.ItemCount, Counts: transcript.Counts, FirstAt: transcript.FirstAt,
			LastAt: transcript.LastAt, Gap: transcript.Gap,
		})
	}
	if _, err := fmt.Fprintf(out, "state=%s itemCount=%d", transcript.State, transcript.ItemCount); err != nil {
		return err
	}
	if transcript.Liveness != "" {
		if _, err := fmt.Fprintf(out, " liveness=%s", transcript.Liveness); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(out, " gap=%t\n", transcript.Gap)
	return err
}

func waitForObservation(ctx context.Context, delay time.Duration, remaining time.Duration) bool {
	if remaining > 0 && delay > remaining {
		delay = remaining
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func parseTagFilters(values []string) (map[string]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	tags := make(map[string]string, len(values))
	for _, value := range values {
		key, tagValue, ok := strings.Cut(value, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("--tag requires key=value, got %q", value)
		}
		if _, exists := tags[key]; exists {
			return nil, fmt.Errorf("--tag repeats key %q", key)
		}
		tags[key] = tagValue
	}
	return tags, nil
}

func parseStateFilters(values []string) ([]protocol.PublicState, error) {
	if len(values) == 0 {
		return nil, nil
	}
	states := make([]protocol.PublicState, 0, len(values))
	for _, value := range values {
		state := protocol.PublicState(value)
		if !state.Valid() {
			return nil, fmt.Errorf("--state requires a public state, got %q", value)
		}
		states = append(states, state)
	}
	return states, nil
}

func (a *app) runResult(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("result", errOut)
	jsonOut := fs.Bool("json", false, "emit the protocol job.get response")
	wait := fs.Bool("wait", false, "observe the job until it is terminal or the timeout expires")
	waitTimeoutValue := fs.String("wait-timeout", "30m", "maximum observation time (requires --wait; include a unit such as 30m)")
	jobID, code, ok := parseJobFlags(fs, args, true)
	if !ok {
		return code
	}
	waitTimeoutSet := transcriptFlagSet(fs, "wait-timeout")
	waitTimeout := 30 * time.Minute
	if *wait || waitTimeoutSet {
		var err error
		waitTimeout, err = parseWaitDuration(*waitTimeoutValue)
		if err != nil {
			return usageError(errOut, "%v", err)
		}
	}
	if waitTimeoutSet && !*wait {
		return usageError(errOut, "--wait-timeout requires --wait")
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "result", err)
	}
	defer client.Close()
	var record agentclient.JobGetResult
	observationTimedOut := false
	if *wait {
		record, observationTimedOut, err = a.observeJob(ctx, client, jobID, waitTimeout)
	} else {
		record, err = client.JobGet(ctx, agentclient.JobGetParams{JobID: jobID})
	}
	if err != nil {
		return protocolCommandError(errOut, "result", err)
	}
	if observationTimedOut && record.JobID == "" {
		fmt.Fprintln(errOut, "result observation timed out before the job could be read")
		return cliExitObservationTimeout
	}
	code = cliExitCodeForRecord(record)
	if *jsonOut {
		if writeCode := writeOrError(out, errOut, record); writeCode != 0 {
			return writeCode
		}
		if observationTimedOut {
			return cliExitObservationTimeout
		}
		if resultArtifactUnavailable(record) {
			return cliExitResultUnavailable
		}
		return code
	}
	if observationTimedOut {
		fmt.Fprintln(errOut, "result observation timed out before a terminal outcome")
		return cliExitObservationTimeout
	}
	if resultCode := printJobRecordResult(out, errOut, record); resultCode != 0 {
		return resultCode
	}
	return code
}

func (a *app) observeJob(ctx context.Context, client protocolClient, jobID string, timeout time.Duration) (agentclient.JobGetResult, bool, error) {
	deadline := time.Now().Add(timeout)
	delay := cliObservationPollInterval
	requestCtx, cancel := context.WithDeadline(ctx, deadline)
	requestDeadline, _ := requestCtx.Deadline()
	callerDeadline, hasCallerDeadline := ctx.Deadline()
	observationDeadlineBoundsRequest := requestDeadline.Equal(deadline) && (!hasCallerDeadline || deadline.Before(callerDeadline))
	last, err := client.JobGet(requestCtx, agentclient.JobGetParams{JobID: jobID})
	cancel()
	if err != nil {
		if ctx.Err() == nil && observationDeadlineBoundsRequest && time.Until(deadline) <= 0 && isDeadlineError(err) {
			return agentclient.JobGetResult{}, true, nil
		}
		return agentclient.JobGetResult{}, false, err
	}
	if last.State.IsTerminal() {
		return last, false, nil
	}
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return last, true, nil
		}
		if !waitForObservation(ctx, delay, remaining) {
			if ctx.Err() != nil {
				return last, false, ctx.Err()
			}
			return last, true, nil
		}
		if time.Until(deadline) <= 0 {
			return last, true, nil
		}
		requestCtx, cancel := context.WithDeadline(ctx, deadline)
		requestDeadline, _ := requestCtx.Deadline()
		callerDeadline, hasCallerDeadline := ctx.Deadline()
		observationDeadlineBoundsRequest := requestDeadline.Equal(deadline) && (!hasCallerDeadline || deadline.Before(callerDeadline))
		record, err := client.JobGet(requestCtx, agentclient.JobGetParams{JobID: jobID})
		cancel()
		if err != nil {
			if ctx.Err() == nil && observationDeadlineBoundsRequest && time.Until(deadline) <= 0 && isDeadlineError(err) {
				return last, true, nil
			}
			return last, false, err
		}
		last = record
		if record.State.IsTerminal() {
			return record, false, nil
		}
		if delay < 2*time.Second {
			delay *= 2
			if delay > 2*time.Second {
				delay = 2 * time.Second
			}
		}
	}
}

func isDeadlineError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var timeoutErr interface{ Timeout() bool }
	return errors.As(err, &timeoutErr) && timeoutErr.Timeout()
}

func parseWaitDuration(value string) (time.Duration, error) {
	if _, err := strconv.ParseFloat(value, 64); err == nil && strings.TrimSpace(value) == value && value != "" {
		unitful := value + "s"
		parsed, parseErr := time.ParseDuration(unitful)
		if parseErr == nil {
			alternate := parsed.String()
			if parsed%time.Minute == 0 {
				alternate = fmt.Sprintf("%dm", parsed/time.Minute)
			}
			return 0, fmt.Errorf("%s is ambiguous; use %s or %s", value, unitful, alternate)
		}
		return 0, fmt.Errorf("%s is ambiguous; include a unit, for example 2400s or 40m", value)
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("--wait-timeout requires a duration with an explicit unit: %w", err)
	}
	if duration <= 0 {
		return 0, errors.New("--wait-timeout must be greater than zero")
	}
	return duration, nil
}

func (a *app) runCancel(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("cancel", errOut)
	jsonOut := fs.Bool("json", false, "emit the protocol job.cancel response")
	jobID, code, ok := parseJobFlags(fs, args, true)
	if !ok {
		return code
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "cancel", err)
	}
	defer client.Close()
	result, err := client.JobCancel(ctx, agentclient.JobCancelParams{JobID: jobID})
	if err != nil {
		return protocolCommandError(errOut, "cancel", err)
	}
	// job.cancel has only jobId and state. Fetch the full record before choosing
	// an exit code so a completed noncompliant job retains exit 3.
	record, err := client.JobGet(ctx, agentclient.JobGetParams{JobID: jobID})
	if err != nil {
		return protocolCommandError(errOut, "cancel", err)
	}
	if *jsonOut {
		if code := writeOrError(out, errOut, result); code != 0 {
			return code
		}
	} else {
		fmt.Fprintf(out, "jobId=%s state=%s\n", result.JobID, result.State)
	}
	return cliExitCodeForRecord(record)
}

func (a *app) runPrune(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := newCommandFlagSet("prune", errOut)
	apply := fs.Bool("apply", false, "delete eligible artifacts (default is dry-run)")
	successfulAge := fs.Duration("successful-older-than", 168*time.Hour, "minimum age for completed jobs")
	failedAge := fs.Duration("failed-older-than", 720*time.Hour, "minimum age for failed, canceled, or unknown jobs")
	jsonOut := fs.Bool("json", false, "emit the artifacts.prune response")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		return usageError(errOut, "prune does not accept positional arguments")
	}
	if *successfulAge <= 0 || *failedAge <= 0 {
		return usageError(errOut, "prune age thresholds must be greater than zero")
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "prune", err)
	}
	defer client.Close()
	dryRun := !*apply
	result, err := client.ArtifactsPrune(ctx, agentclient.ArtifactsPruneParams{
		DryRun:              &dryRun,
		SuccessfulOlderThan: successfulAge.String(),
		FailedOlderThan:     failedAge.String(),
	})
	if err != nil {
		return protocolCommandError(errOut, "prune", err)
	}
	if *jsonOut {
		return writeOrError(out, errOut, result)
	}
	mode := "apply"
	if result.DryRun {
		mode = "dry-run"
	}
	fmt.Fprintf(out, "mode=%s successfulOlderThan=%s failedOlderThan=%s wouldRemoveCount=%d removedCount=%d skippedCount=%d wouldRemoveBytes=%d removedBytes=%d detailsTruncated=%t\n",
		mode, result.SuccessfulOlderThan, result.FailedOlderThan, result.WouldRemoveCount, result.RemovedCount, result.SkippedCount, result.WouldRemoveBytes, result.RemovedBytes, result.DetailsTruncated)
	for _, item := range result.WouldRemove {
		fmt.Fprintf(out, "would-remove jobId=%s kind=%s bytes=%d path=%q\n", item.JobID, item.Kind, item.Bytes, item.Path)
	}
	for _, item := range result.Removed {
		fmt.Fprintf(out, "removed jobId=%s kind=%s bytes=%d path=%q\n", item.JobID, item.Kind, item.Bytes, item.Path)
	}
	for _, skipped := range result.Skipped {
		fmt.Fprintf(out, "skipped jobId=%s reason=%q", skipped.JobID, skipped.Reason)
		if skipped.Path != "" {
			fmt.Fprintf(out, " path=%q", skipped.Path)
		}
		fmt.Fprintln(out)
	}
	return 0
}

type steeringProtocolClient interface {
	Steer(context.Context, agentclient.JobSteerParams) (agentclient.JobSteerResult, error)
}

type sessionDiscardClient interface {
	SessionDiscard(context.Context, agentclient.SessionDiscardParams) (agentclient.SessionDiscardResult, error)
}

func (a *app) runSession(ctx context.Context, args []string, out, errOut io.Writer) int {
	if len(args) == 0 || args[0] != "discard" {
		return usageError(errOut, "session requires the discard subcommand")
	}
	fs := newCommandFlagSet("session discard", errOut)
	jsonOut := fs.Bool("json", false, "emit the session.discard response")
	jobID, code, ok := parseJobFlags(fs, args[1:], true)
	if !ok {
		return code
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "session discard", err)
	}
	defer client.Close()
	discarder, ok := client.(sessionDiscardClient)
	if !ok {
		return commandError(errOut, errors.New("connected client does not support session.discard"))
	}
	result, err := discarder.SessionDiscard(ctx, agentclient.SessionDiscardParams{JobID: jobID})
	if err != nil {
		return protocolCommandError(errOut, "session discard", err)
	}
	if *jsonOut {
		if code := writeOrError(out, errOut, result); code != 0 {
			return code
		}
	} else {
		fmt.Fprintf(out, "rootJobId=%s sessionDiscardedAt=%s homeRemoval=%s\n", result.RootJobID, result.SessionDiscardedAt.Format(time.RFC3339Nano), result.HomeRemoval)
		if result.Diagnostic != "" {
			fmt.Fprintln(errOut, result.Diagnostic)
		}
	}
	if result.HomeRemoval == protocol.HomeRemovalFailed {
		return cliExitFailure
	}
	return cliExitSuccess
}

func (a *app) runSteer(ctx context.Context, args []string, stdin io.Reader, out, errOut io.Writer) int {
	fs := newCommandFlagSet("steer", errOut)
	jsonOut := fs.Bool("json", false, "emit the job.steer receipt as JSON")
	messageID := fs.String("request-id", "", "caller-generated steering message id")
	messageFile := fs.String("message-file", "", "file containing steering text, or - for stdin")
	jobID, code, ok := parseJobFlags(fs, args, true)
	if !ok {
		return code
	}
	if *messageID == "" || *messageFile == "" {
		return usageError(errOut, "steer requires --request-id <messageId> and --message-file <path|->")
	}
	message, err := readSteerMessage(*messageFile, stdin)
	if err != nil {
		return commandError(errOut, err)
	}
	client, err := a.connectProtocolClient(ctx, errOut)
	if err != nil {
		return protocolCommandError(errOut, "steer", err)
	}
	defer client.Close()
	steerer, ok := client.(steeringProtocolClient)
	if !ok {
		return commandError(errOut, errors.New("connected client does not support job.steer"))
	}
	receipt, err := steerer.Steer(ctx, agentclient.JobSteerParams{JobID: jobID, MessageID: *messageID, Text: message})
	if err != nil {
		return protocolCommandError(errOut, "steer", err)
	}
	if *jsonOut {
		if code := writeOrError(out, errOut, receipt); code != 0 {
			return code
		}
	} else {
		fmt.Fprintf(out, "jobId=%s messageId=%s status=%s", receipt.JobID, receipt.MessageID, receipt.Status)
		if receipt.Mechanism != "" {
			fmt.Fprintf(out, " mechanism=%s", receipt.Mechanism)
		}
		if receipt.Reason != "" {
			fmt.Fprintf(out, " reason=%s", receipt.Reason)
		}
		fmt.Fprintf(out, " deduplicated=%t\n", receipt.Deduplicated)
	}
	switch receipt.Status {
	case protocol.SteerStatusAdmitted, protocol.SteerStatusDelivered:
		return 0
	case protocol.SteerStatusRejected:
		return cliExitSteerRejected
	case protocol.SteerStatusUnknown:
		return cliExitSteerUnknown
	default:
		return commandError(errOut, fmt.Errorf("daemon returned invalid steering status %q", receipt.Status))
	}
}

func readSteerMessage(path string, stdin io.Reader) (string, error) {
	var source io.Reader
	var file *os.File
	if path == "-" {
		source = stdin
	} else {
		opened, err := os.Open(path)
		if err != nil {
			return "", fmt.Errorf("open steering message file: %w", err)
		}
		file = opened
		defer file.Close()
		source = file
	}
	if source == nil {
		return "", errors.New("stdin is unavailable for --message-file -")
	}
	message, err := io.ReadAll(io.LimitReader(source, 64*1024+1))
	if err != nil {
		return "", fmt.Errorf("read steering message: %w", err)
	}
	if len(message) > 64*1024 {
		return "", errors.New("steering message exceeds 65536 bytes")
	}
	return string(message), nil
}

func (a *app) connectProtocolClient(ctx context.Context, errOut io.Writer) (protocolClient, error) {
	disableAutoStart := false
	switch value := os.Getenv("AGENTBUS_NO_AUTOSTART"); value {
	case "", "0":
	case "1":
		disableAutoStart = true
	default:
		return nil, fmt.Errorf("AGENTBUS_NO_AUTOSTART must be empty, 0, or 1 (got %q)", value)
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	opts := agentclient.Options{
		StateRoot:        a.stateRoot,
		CommandPath:      exe,
		Release:          a.version,
		DisableAutoStart: disableAutoStart,
	}
	var client protocolClient
	if a.clientConnect != nil {
		client, err = a.clientConnect(ctx, opts)
	} else {
		client, err = agentclient.Connect(ctx, opts)
	}
	if err != nil {
		return nil, err
	}
	if source, ok := client.(interface {
		HelloResult() agentclient.HelloResult
	}); ok {
		printReleaseNotice(errOut, a.version, source.HelloResult())
	}
	return client, nil
}

func printReleaseNotice(out io.Writer, clientRelease string, hello agentclient.HelloResult) {
	if clientRelease == "" || clientRelease == "dev" {
		clientRelease = "unknown"
	}
	daemonRelease := hello.DaemonRelease
	if daemonRelease == "" || daemonRelease == "dev" {
		daemonRelease = "unknown"
	}
	if clientRelease == "unknown" || daemonRelease == "unknown" || clientRelease != daemonRelease {
		fmt.Fprintf(out, "agentbus: client release %s; daemon release %s (protocol %d, executable %s)\n", clientRelease, daemonRelease, hello.ProtocolVersion, hello.DaemonExecutable)
	}
}

func printJobSummary(out io.Writer, jobID string, state protocol.PublicState, backend string, cleanup protocol.Cleanup, createdAt, queuedAt time.Time, failureClass protocol.FailureClass, contract *protocol.ContractVerdict, tags map[string]string, itemCount *int, lastItemAt, lastActivityAt *time.Time, liveness protocol.Liveness) {
	if queuedAt.IsZero() {
		queuedAt = createdAt
	}
	fmt.Fprintf(out, "jobId=%s state=%s backend=%s cleanup=%s queuedAt=%s age=%s", jobID, state, backend, cleanup, humanTime(queuedAt), jobAge(createdAt))
	if failureClass != "" {
		fmt.Fprintf(out, " failure.class=%s", failureClass)
	}
	if contract != nil {
		fmt.Fprintf(out, " contract.evaluated=%t contract.compliant=%t", contract.Evaluated, contract.Compliant)
	}
	if len(tags) > 0 {
		fmt.Fprintf(out, " tags=%s", formatTags(tags))
	}
	if itemCount != nil {
		fmt.Fprintf(out, " itemCount=%d", *itemCount)
	}
	if lastItemAt != nil {
		fmt.Fprintf(out, " lastItemAt=%s", humanTime(*lastItemAt))
	}
	if lastActivityAt != nil {
		fmt.Fprintf(out, " lastActivityAt=%s", humanTime(*lastActivityAt))
	}
	if liveness != "" {
		fmt.Fprintf(out, " liveness=%s", liveness)
	}
	fmt.Fprintln(out)
}

func printJobRecordStatus(out io.Writer, record agentclient.JobGetResult) {
	printJobSummary(out, record.JobID, record.State, record.Backend, record.Cleanup, record.CreatedAt, record.QueuedAt, "", nil, nil, nil, nil, nil, "")
	if record.Queue != nil && record.State == protocol.PublicStateQueued {
		fmt.Fprintf(out, "queue: position %d for backend %s (%d/%d running for %s; %d/%d total)\n",
			record.Queue.Position, record.Backend,
			record.Queue.BackendRunning, record.Queue.BackendLimit, record.Backend,
			record.Queue.Running, record.Queue.Limit,
		)
	}
	fmt.Fprintf(out, "createdAt=%s", humanTime(record.CreatedAt))
	if record.StartedAt != nil {
		fmt.Fprintf(out, " startedAt=%s", humanTime(*record.StartedAt))
	}
	if record.FinishedAt != nil {
		fmt.Fprintf(out, " finishedAt=%s", humanTime(*record.FinishedAt))
	}
	if record.Timeout != nil {
		fmt.Fprintf(out, " timeout.effective=%d timeout.source=%s", record.Timeout.Effective, record.Timeout.Source)
	}
	fmt.Fprintf(out, " inputMode=%s", protocol.EffectiveInputMode(record.InputMode))
	if record.Deadline != nil {
		fmt.Fprintf(out, " deadline=%s", humanTime(*record.Deadline))
	}
	if record.RemainingMs != nil {
		fmt.Fprintf(out, " remainingMs=%d", *record.RemainingMs)
	}
	if record.ModelRequested != nil {
		fmt.Fprintf(out, " model.requested=%q", *record.ModelRequested)
	}
	if record.EffortRequested != nil {
		fmt.Fprintf(out, " effort.requested=%q", *record.EffortRequested)
	}
	if record.ModelReported != "" {
		fmt.Fprintf(out, " model.reported=%q", record.ModelReported)
	}
	if record.EffortReported != "" {
		fmt.Fprintf(out, " effort.reported=%q", record.EffortReported)
	}
	fmt.Fprintf(out, " tags=%s", formatTags(record.Tags))
	if record.Resumable != nil {
		fmt.Fprintf(out, " resumable.eligible=%t resumable.reason=%q", record.Resumable.Eligible, record.Resumable.Reason)
	}
	if record.SessionDiscardedAt != nil {
		fmt.Fprintf(out, " sessionDiscardedAt=%s", humanTime(*record.SessionDiscardedAt))
	}
	if record.CancellationReason != "" {
		fmt.Fprintf(out, " cancellationReason=%s", record.CancellationReason)
	}
	if record.Result != nil {
		fmt.Fprintf(out, " result.bytes=%d result.sha256=%s", record.Result.Bytes, shortSHA256(record.Result.SHA256))
	}
	if record.Failure != nil {
		fmt.Fprintf(out, " failure.class=%s failure.reason=%s", record.Failure.Class, record.Failure.Reason)
		if record.Failure.ProviderCode != "" {
			fmt.Fprintf(out, " failure.providerCode=%q", record.Failure.ProviderCode)
		}
		if record.Failure.ProviderMessage != "" {
			fmt.Fprintf(out, " failure.providerMessage=%q", record.Failure.ProviderMessage)
		}
		if record.Failure.Stage != "" {
			fmt.Fprintf(out, " failure.stage=%s", record.Failure.Stage)
		}
		if record.Failure.RetryAfter != nil {
			fmt.Fprintf(out, " failure.retryAfter=%s", humanTime(*record.Failure.RetryAfter))
		}
	}
	if record.Contract != nil {
		fmt.Fprintf(out, " contract.evaluated=%t contract.compliant=%t", record.Contract.Evaluated, record.Contract.Compliant)
	}
	if record.LogPaths != nil {
		fmt.Fprintf(out, " logPaths.stdout=%s logPaths.stderr=%s", record.LogPaths.Stdout, record.LogPaths.Stderr)
		printLogPathTruncationStatus(out, "stdout", record.LogPaths.Stdout, record.LogPaths.StdoutTruncated)
		printLogPathTruncationStatus(out, "stderr", record.LogPaths.Stderr, record.LogPaths.StderrTruncated)
	}
	fmt.Fprintf(out, " intent=%s", record.Intent)
	if record.Selection != nil {
		fmt.Fprintf(out, " model.selected=%q effort.selected=%q", record.Selection.Model, record.Selection.Effort)
	}
	if record.ParentJobID != "" {
		fmt.Fprintf(out, " parentJobId=%s", record.ParentJobID)
	}
	if record.RootJobID != "" {
		fmt.Fprintf(out, " rootJobId=%s", record.RootJobID)
	}
	if record.Origin != nil && (record.Origin.Harness != "" || record.Origin.SessionID != "") {
		fmt.Fprintf(out, " origin=%s:%s", record.Origin.Harness, record.Origin.SessionID)
	}
	if record.ProviderSessionID != "" {
		fmt.Fprintf(out, " providerSessionId=%s", record.ProviderSessionID)
	}
	if record.ProviderSessionDir != "" {
		fmt.Fprintf(out, " providerSessionDir=%s", record.ProviderSessionDir)
	}
	fmt.Fprintln(out)
	for _, steer := range record.Steers {
		fmt.Fprintf(out, "steer.messageId=%s status=%s", steer.MessageID, steer.Status)
		if steer.Mechanism != "" {
			fmt.Fprintf(out, " mechanism=%s", steer.Mechanism)
		}
		fmt.Fprintf(out, " time=%s\n", humanTime(steer.Time))
	}
}

func printJobTree(out io.Writer, jobs []agentclient.JobSummaryWire) {
	if len(jobs) == 0 {
		return
	}
	byID := make(map[string]agentclient.JobSummaryWire, len(jobs))
	for _, job := range jobs {
		byID[job.JobID] = job
	}
	children := make(map[string][]agentclient.JobSummaryWire)
	roots := make([]agentclient.JobSummaryWire, 0)
	for _, job := range jobs {
		if job.ParentJobID != "" && job.ParentJobID != job.JobID {
			if _, exists := byID[job.ParentJobID]; exists {
				children[job.ParentJobID] = append(children[job.ParentJobID], job)
				continue
			}
		}
		roots = append(roots, job)
	}
	sortJobSummariesAsc(roots)
	for parentID := range children {
		sortJobSummariesAsc(children[parentID])
	}

	visited := make(map[string]bool, len(jobs))
	var renderChildren func(parent agentclient.JobSummaryWire, prefix string)
	renderChildren = func(parent agentclient.JobSummaryWire, prefix string) {
		kids := children[parent.JobID]
		unvisited := make([]agentclient.JobSummaryWire, 0, len(kids))
		for _, child := range kids {
			if !visited[child.JobID] {
				unvisited = append(unvisited, child)
			}
		}
		for i, child := range unvisited {
			if visited[child.JobID] {
				continue
			}
			visited[child.JobID] = true
			isLast := i == len(unvisited)-1
			connector := "|-- "
			childPrefix := prefix + "|   "
			if isLast {
				connector = "`-- "
				childPrefix = prefix + "    "
			}
			fmt.Fprintf(out, "%s%s%s\n", prefix, connector, formatJobTreeNode(child, parent.Origin))
			renderChildren(child, childPrefix)
		}
	}

	for _, root := range roots {
		if visited[root.JobID] {
			continue
		}
		visited[root.JobID] = true
		fmt.Fprintln(out, formatJobTreeNode(root, nil))
		renderChildren(root, "")
	}

	if len(visited) < len(jobs) {
		remaining := make([]agentclient.JobSummaryWire, 0, len(jobs)-len(visited))
		for _, job := range jobs {
			if !visited[job.JobID] {
				remaining = append(remaining, job)
			}
		}
		sortJobSummariesAsc(remaining)
		for _, node := range remaining {
			if visited[node.JobID] {
				continue
			}
			visited[node.JobID] = true
			fmt.Fprintln(out, formatJobTreeNode(node, nil))
			renderChildren(node, "")
		}
	}
}

func sortJobSummariesAsc(jobs []agentclient.JobSummaryWire) {
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].CreatedAt.Equal(jobs[j].CreatedAt) {
			return jobs[i].JobID < jobs[j].JobID
		}
		return jobs[i].CreatedAt.Before(jobs[j].CreatedAt)
	})
}

func formatJobTreeNode(job agentclient.JobSummaryWire, parentOrigin *protocol.JobOrigin) string {
	line := fmt.Sprintf("%s backend=%s state=%s", job.JobID, job.Backend, job.State)
	if job.Origin != nil && (job.Origin.Harness != "" || job.Origin.SessionID != "") {
		if parentOrigin == nil || parentOrigin.Harness != job.Origin.Harness || parentOrigin.SessionID != job.Origin.SessionID {
			line += fmt.Sprintf(" origin=%s:%s", job.Origin.Harness, job.Origin.SessionID)
		}
	}
	return line
}

func printLogPathTruncationStatus(out io.Writer, stream, path string, truncated *bool) {
	if path == "" || (truncated != nil && !*truncated) {
		return
	}
	if truncated == nil {
		fmt.Fprintf(out, " logPaths.%s.truncation=unknown", stream)
		return
	}
	fmt.Fprintf(out, " logPaths.%s.truncation=truncated", stream)
}

func printJobRecordResult(out, errOut io.Writer, record agentclient.JobGetResult) int {
	switch record.State {
	case protocol.PublicStateFailed:
		class, reason := "", ""
		if record.Failure != nil {
			class, reason = string(record.Failure.Class), record.Failure.Reason
		}
		fmt.Fprintf(errOut, "jobId=%s state=%s failure.class=%s failure.reason=%s\n", record.JobID, record.State, class, reason)
		return 0
	case protocol.PublicStateQueued, protocol.PublicStateRunning:
		fmt.Fprintf(errOut, "jobId=%s state=%s\n", record.JobID, record.State)
		return 0
	case protocol.PublicStateCanceled, protocol.PublicStateUnknown:
		fmt.Fprintf(errOut, "jobId=%s state=%s: no authoritative result\n", record.JobID, record.State)
		return 0
	case protocol.PublicStateCompleted:
		if record.Result == nil || record.Result.ResultPath == "" || record.Result.SHA256 == "" || record.Result.Bytes < 0 {
			fmt.Fprintf(errOut, "jobId=%s state=%s: no authoritative result\n", record.JobID, record.State)
			return cliExitResultUnavailable
		}
		artifact, err := openVerifiedResultArtifact(record.Result)
		if err != nil {
			fmt.Fprintf(errOut, "jobId=%s state=%s: %v\n", record.JobID, record.State, err)
			return cliExitResultUnavailable
		}
		defer artifact.Close()
		if _, err := io.Copy(out, artifact); err != nil {
			fmt.Fprintf(errOut, "jobId=%s state=%s: write result artifact %q: %v\n", record.JobID, record.State, record.Result.ResultPath, err)
			return 1
		}
		return 0
	default:
		fmt.Fprintf(errOut, "jobId=%s state=%s: no authoritative result\n", record.JobID, record.State)
		return 0
	}
}

func openVerifiedResultArtifact(result *protocol.ResultInfoWire) (*os.File, error) {
	artifact, err := os.Open(result.ResultPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("result artifact %q is missing: %w", result.ResultPath, err)
		}
		return nil, fmt.Errorf("result artifact %q is unreadable: %w", result.ResultPath, err)
	}

	digest := sha256.New()
	bytes, err := io.Copy(digest, artifact)
	if err != nil {
		_ = artifact.Close()
		return nil, fmt.Errorf("result artifact %q is unreadable during verification: %w", result.ResultPath, err)
	}
	if bytes != result.Bytes {
		_ = artifact.Close()
		return nil, fmt.Errorf("result artifact %q byte-count check failed: got %d, want %d", result.ResultPath, bytes, result.Bytes)
	}
	actualSHA256 := hex.EncodeToString(digest.Sum(nil))
	if actualSHA256 != result.SHA256 {
		_ = artifact.Close()
		return nil, fmt.Errorf("result artifact %q SHA-256 check failed: got %s, want %s", result.ResultPath, actualSHA256, result.SHA256)
	}
	if _, err := artifact.Seek(0, io.SeekStart); err != nil {
		_ = artifact.Close()
		return nil, fmt.Errorf("result artifact %q is unreadable after verification: %w", result.ResultPath, err)
	}
	return artifact, nil
}

// resultArtifactUnavailable checks the artifact only when the record needs it
// to deliver a completed result. JSON still emits the authoritative record;
// its exit status must nevertheless report an unusable large result.
func resultArtifactUnavailable(record agentclient.JobGetResult) bool {
	if record.State != protocol.PublicStateCompleted {
		return false
	}
	if record.Result == nil || record.Result.ResultPath == "" || record.Result.SHA256 == "" || record.Result.Bytes < 0 {
		return true
	}
	artifact, err := openVerifiedResultArtifact(record.Result)
	if err != nil {
		return true
	}
	_ = artifact.Close()
	return false
}

func jobAge(createdAt time.Time) string {
	if createdAt.IsZero() {
		return "unknown"
	}
	age := time.Since(createdAt)
	if age < 0 {
		age = 0
	}
	return age.Round(time.Second).String()
}

func humanTime(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}

func formatTags(tags map[string]string) string {
	if len(tags) == 0 {
		return "-"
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

func shortSHA256(value string) string {
	digest := value
	if len(digest) > shortSHA256HexLength {
		digest = digest[:shortSHA256HexLength]
	}
	if digest == "" {
		return ""
	}
	return "sha256:" + digest
}

func cliExitCodeForRecord(record agentclient.JobGetResult) int {
	switch record.State {
	case protocol.PublicStateCompleted:
		if record.Contract != nil && record.Contract.Evaluated && !record.Contract.Compliant {
			return cliExitContractNoncompliant
		}
		return cliExitSuccess
	case protocol.PublicStateQueued, protocol.PublicStateRunning:
		return cliExitUsageOrRunning
	case protocol.PublicStateFailed:
		if record.Failure != nil {
			switch record.Failure.Class {
			case protocol.FailureClassTimeout:
				return cliExitJobTimeout
			case protocol.FailureClassInterrupted:
				return cliExitJobInterrupted
			}
		}
		return cliExitJobFailed
	case protocol.PublicStateCanceled:
		return cliExitJobCanceled
	case protocol.PublicStateUnknown:
		return cliExitUnknownOutcome
	default:
		return cliExitFailure
	}
}

func newCommandFlagSet(name string, errOut io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("agentbus "+name, flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.Usage = func() { printRootHelp(errOut) }
	return fs
}

func parseFlags(fs *flag.FlagSet, args []string) (int, bool) {
	if duplicate := duplicateSingletonFlag(fs, args); duplicate != "" {
		fmt.Fprintf(fs.Output(), "agentbus: flag --%s specified more than once\n\n", duplicate)
		fs.Usage()
		return 2, false
	}
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0, false
		}
		return 2, false
	}
	return 0, true
}

// parseJobFlags permits options on either side of the sole positional ID.
func parseJobFlags(fs *flag.FlagSet, args []string, required bool) (string, int, bool) {
	flags := make([]string, 0, len(args))
	positions := make([]string, 0, 1)
	endOptions := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !endOptions && arg == "--" {
			endOptions = true
			continue
		}
		if !endOptions && strings.HasPrefix(arg, "-") && arg != "-" {
			flags = append(flags, arg)
			name := strings.TrimLeft(arg, "-")
			name, _, hasValue := strings.Cut(name, "=")
			if option := fs.Lookup(name); option != nil && !hasValue && !isBoolFlag(option) && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		positions = append(positions, arg)
	}
	if code, ok := parseFlags(fs, flags); !ok {
		return "", code, false
	}
	if len(positions) > 1 || (required && (len(positions) != 1 || strings.TrimSpace(positions[0]) == "")) {
		return "", usageError(fs.Output(), "provide exactly one job ID"), false
	}
	if len(positions) == 1 {
		return positions[0], 0, true
	}
	return "", 0, true
}

// parseMultiJobFlags permits options on either side of zero or more positional job IDs.
func parseMultiJobFlags(fs *flag.FlagSet, args []string) ([]string, int, bool) {
	flags := make([]string, 0, len(args))
	positions := make([]string, 0)
	endOptions := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !endOptions && arg == "--" {
			endOptions = true
			continue
		}
		if !endOptions && strings.HasPrefix(arg, "-") && arg != "-" {
			flags = append(flags, arg)
			name := strings.TrimLeft(arg, "-")
			name, _, hasValue := strings.Cut(name, "=")
			if option := fs.Lookup(name); option != nil && !hasValue && !isBoolFlag(option) && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		positions = append(positions, arg)
	}
	if code, ok := parseFlags(fs, flags); !ok {
		return nil, code, false
	}
	return positions, 0, true
}

func duplicateSingletonFlag(fs *flag.FlagSet, args []string) string {
	repeatable := map[string]bool{"kind": true, "tag": true, "state": true}
	counts := make(map[string]int)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		name := strings.TrimLeft(arg, "-")
		if flagName, _, hasValue := strings.Cut(name, "="); hasValue {
			name = flagName
		}
		flag := fs.Lookup(name)
		if flag == nil {
			continue
		}
		counts[name]++
		if counts[name] > 1 && !repeatable[name] {
			return name
		}
		if !strings.Contains(arg, "=") && !isBoolFlag(flag) && i+1 < len(args) {
			i++
		}
	}
	return ""
}

func isBoolFlag(flag *flag.Flag) bool {
	value, ok := flag.Value.(interface{ IsBoolFlag() bool })
	return ok && value.IsBoolFlag()
}

func usageError(errOut io.Writer, format string, args ...any) int {
	fmt.Fprintf(errOut, "agentbus: "+format+"\n\n", args...)
	printRootHelp(errOut)
	return 2
}

func commandError(errOut io.Writer, err error) int {
	if err != nil {
		fmt.Fprintf(errOut, "agentbus: %v\n", err)
	}
	return 1
}

func serveCommandError(errOut io.Writer, err error) int {
	if errors.Is(err, agentbusserve.ErrShutdownDeadlineExceeded) {
		fmt.Fprintf(errOut, "agentbus: %v\n", err)
		return cliExitShutdownForced
	}
	if err != nil {
		fmt.Fprintf(errOut, "agentbus: %v\n", err)
	}
	return cliExitDaemonStartupFailure
}

func protocolCommandError(errOut io.Writer, operation string, err error) int {
	var startupErr *daemonlaunch.StartupError
	if errors.As(err, &startupErr) {
		fmt.Fprintf(errOut, "agentbus: %s: %v\n", operation, startupErr)
		return cliExitDaemonStartupFailure
	}
	var rpcErr *protocol.RPCError
	if errors.As(err, &rpcErr) && rpcErr.Object.Data.Code == protocol.ErrorQueueFull {
		fmt.Fprintf(errOut, "agentbus: %s: code=%s: %s\n", operation, rpcErr.Object.Data.Code, rpcErr.Object.Message)
		return cliExitQueueFull
	}
	if errors.As(err, &rpcErr) && rpcErr.Object.Data.Code == protocol.ErrorUnknownJob {
		jobID := rpcErr.Object.Data.JobID
		if jobID == "" {
			jobID = "unknown"
		}
		fmt.Fprintf(errOut, "agentbus: %s: code=%s jobId=%s: %s\n", operation, rpcErr.Object.Data.Code, jobID, rpcErr.Object.Message)
		return cliExitUnknownJob
	}
	if err != nil {
		fmt.Fprintf(errOut, "agentbus: %s: %v\n", operation, err)
	}
	return 1
}

func writeOrError(out, errOut io.Writer, v any) int {
	if err := writeJSON(out, v); err != nil {
		return commandError(errOut, err)
	}
	return 0
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

func printRootHelp(out io.Writer) {
	fmt.Fprint(out, `Usage:
  agentbus --help | -h | help
  agentbus version | --version | -V [--json]
  agentbus backends [--json]
  agentbus serve [--foreground] [--max-jobs <n>] [--max-jobs-per-backend <n>] [--max-queued <n>] [--prune-interval 24h]
  agentbus submit --backend <name> --prompt-file <path|-> [--cwd <abs-path>] [--workspace-key <key>] [--intent inspect|edit] [--no-steer] [--model <id>] [--effort <level>] [--timeout <duration>] [--schema-file <path>] [--request-id <id>] [--resume <job-id>] [--retain-session] [--parent-job <job-id>] [--origin-harness <name>] [--origin-session <id>] [--tag <key=value>]... [--json]
  agentbus status [<job-id>] [--workspace-key <key>] [--tag <key=value>] [--state <state>] [--parent-job <job-id>] [--root-job <job-id>] [--origin-session <session-id>] [--tree] [--limit <n>] [--before <cursor> | --all] [--json]
  agentbus wait [<job-id>...] [--workspace-key <key>] [--tag <key=value>]... [--cursor <token>] [--ignore-finished] [--timeout 3m] [--quiet-after 3m] [--queued-after 5m] [--first-check-after 0s] [--json]
  agentbus transcript <job-id> [--follow] [--kind <kind>]... [--last <n>] [--since <rfc3339>] [--since-ordinal <n>] [--limit <n>] [--json]
  agentbus result <job-id> [--wait [--wait-timeout <duration>]] [--json]
  agentbus cancel <job-id> [--json]
  agentbus prune [--apply] [--successful-older-than 168h] [--failed-older-than 720h] [--json]
  agentbus steer <job-id> --request-id <messageId> --message-file <path|-> [--json]
  agentbus session discard <job-id> [--json]

status and result use the same job.get record for a selected job. Their JSON
output is identical; status is the operator projection and result is pipeable.
The status list defaults to 50 newest jobs; use --before with the returned
nextCursor to continue, or --all for full history. Duration values require
units: 2400 is ambiguous; use 2400s or 40m.

Status and transcript reads exit zero when successful. Result and cancel exit codes:
  completed=0, queued/running=2, completed-noncompliant=3, failed=4,
  timeout=5, interrupted=6, canceled=7, unknown-job=10,
  daemon-startup-failure=11, shutdown-deadline=13, unknown=14,
  result-artifact-unavailable=15: completed, but the authoritative result artifact is missing, unreadable, or does not match its recorded digest,
  observation-timeout=16: result observation expired; the job was not canceled
  queue-full=19: submission rejected because the daemon's waiting queue is full

Steering exit codes: rejected=17, delivery-unknown=18.
Session discard permanently revokes resume for the whole Codex conversation.
Set AGENTBUS_NO_AUTOSTART=1 to prevent clients from starting a daemon.
Submit tasks with agentbus submit (deprecated alias: agentbus task) or the
typed client. Inspect and edit share one host execution policy; inspect is an
instruction, not a permissions boundary. Inspect can use ordinary build/test
artifacts, caches, temporary files, and local services.
`)
}

type versionOutput struct {
	Schema          int    `json:"schema"`
	Version         string `json:"version"`
	ProtocolVersion int    `json:"protocolVersion"`
}
