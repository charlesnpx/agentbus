package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/internal/daemonlaunch"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

func TestMain(m *testing.M) {
	if os.Getenv("AGENTBUS_AUTOSTART_FAILURE_HELPER") == "1" &&
		len(os.Args) == 3 && os.Args[1] == "serve" && os.Args[2] == "--foreground" {
		os.Exit(runAutostartFailureDaemon())
	}
	if os.Getenv("AGENTBUS_AUTOSTART_DETACH_HELPER") == "1" &&
		len(os.Args) == 3 && os.Args[1] == "serve" && os.Args[2] == "--foreground" {
		os.Exit(runAutostartDetachDaemon())
	}
	cacheDir, err := os.MkdirTemp(os.TempDir(), "ab-client-cache-")
	if err == nil {
		autostartUserCacheDir = func() (string, error) {
			return cacheDir, nil
		}
	}
	code := m.Run()
	if cacheDir != "" {
		_ = os.RemoveAll(cacheDir)
	}
	os.Exit(code)
}

func runAutostartFailureDaemon() int {
	_, _ = os.Stderr.WriteString("autostart helper startup stderr\n")
	reporter, hasReporter, err := daemonlaunch.InheritedReporterFromEnv()
	if err != nil {
		_, _ = os.Stderr.WriteString(err.Error() + "\n")
		return 2
	}
	if !hasReporter {
		_, _ = os.Stderr.WriteString("missing readiness reporter\n")
		return 2
	}
	_ = reporter.Failed("strict admission support unavailable", "strict diagnostic from autostart helper")
	return 1
}

func runAutostartDetachDaemon() int {
	root := os.Getenv("AGENTBUS_STATE_ROOT")
	if root == "" {
		root = os.Getenv("AGENTBUS_AUTOSTART_DETACH_ROOT")
	}
	if _, err := startClientTestDaemon(context.Background(), root, os.Getenv("AGENTBUS_AUTOSTART_DETACH_TOKEN")); err != nil {
		recordAutostartDetachDaemonError(err)
		return 1
	}
	reporter, hasReporter, err := daemonlaunch.InheritedReporterFromEnv()
	if err != nil {
		recordAutostartDetachDaemonError(err)
		return 1
	}
	if hasReporter {
		canonicalRoot, err := daemonlaunch.CanonicalStateRoot(root)
		if err != nil {
			recordAutostartDetachDaemonError(err)
			return 1
		}
		if err := reporter.Ready(canonicalRoot, filepath.Join(root, protocol.SocketName)); err != nil {
			recordAutostartDetachDaemonError(err)
			return 1
		}
	}
	select {}
}

func recordAutostartDetachDaemonError(err error) {
	if path := os.Getenv("AGENTBUS_AUTOSTART_DETACH_ERROR_PATH"); path != "" {
		_ = os.WriteFile(path, []byte(err.Error()), 0o600)
	}
}

const clientTestSandboxBindDeniedEnv = "AGENTBUS_TEST_SANDBOX_BIND_DENIED"

func clientTestBindDeniedOutput(output string) bool {
	output = strings.ToLower(output)
	return strings.Contains(output, "bind: operation not permitted") ||
		strings.Contains(output, "bind: permission denied") ||
		strings.Contains(output, "unix socket bind denied by sandbox")
}

func clientTestSkipOrFailBindDenied(t *testing.T, context string, detail any) {
	t.Helper()
	if os.Getenv(clientTestSandboxBindDeniedEnv) == "1" {
		t.Skipf("Unix socket bind denied by sandbox in %s (%s=1): %v", context, clientTestSandboxBindDeniedEnv, detail)
	}
	t.Fatalf("Unix socket bind denied in %s without %s=1; failing to expose daemon bind regressions: %v", context, clientTestSandboxBindDeniedEnv, detail)
}

func TestClientHelloParsesBackendMetadata(t *testing.T) {
	hello := runClientHello(t, `{"protocolVersion":4,"backends":[{"backend":"codex","models":["gpt-5"],"efforts":["high"]}]}`)

	if hello.ProtocolVersion != protocol.Version {
		t.Fatalf("hello = %+v", hello)
	}
	if len(hello.BackendMetadata) != 1 {
		t.Fatalf("backend metadata = %+v", hello.BackendMetadata)
	}
	info := hello.BackendMetadata[0]
	if info.Name != "codex" || len(info.Models) != 1 || info.Models[0] != "gpt-5" || len(info.Efforts) != 1 || info.Efforts[0] != "high" {
		t.Fatalf("backend metadata = %+v", hello.BackendMetadata)
	}
}

func TestClientHelloRejectsProtocolVersionMismatch(t *testing.T) {
	err := runClientHelloError(t, `{"protocolVersion":1,"backends":[]}`)
	if !errors.Is(err, ErrProtocolVersionMismatch) {
		t.Fatalf("clientHello error = %v, want ErrProtocolVersionMismatch", err)
	}
	var mismatch *ProtocolVersionMismatchError
	if !errors.As(err, &mismatch) || mismatch.Received != 1 {
		t.Fatalf("clientHello mismatch = %#v, want server version 1", mismatch)
	}
	if !strings.Contains(err.Error(), "expected 4") || !strings.Contains(err.Error(), "received 1") {
		t.Fatalf("clientHello error message = %q, want expected and received versions", err.Error())
	}
}

func TestDisabledAutostartNeverStartsForConnectOrReconnect(t *testing.T) {
	starts := 0
	opts := Options{
		StateRoot:        t.TempDir(),
		DisableAutoStart: true,
		CommandPath:      "/selected/agentbus",
		Starter: func(context.Context, StartOptions) (StartResult, error) {
			starts++
			return StartResult{}, errors.New("unexpected daemon start")
		},
	}
	if connected, err := Connect(context.Background(), opts); err == nil {
		connected.Close()
		t.Fatal("connect to an absent daemon unexpectedly succeeded")
	}
	client, err := newClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.reconnect(context.Background()); err == nil {
		t.Fatal("reconnect to an absent daemon unexpectedly succeeded")
	}
	if starts != 0 {
		t.Fatalf("disabled autostart launched %d daemons", starts)
	}
}

func TestDrainingResponseDoesNotAutostartOrReplay(t *testing.T) {
	starts := 0
	client, err := newClient(Options{StateRoot: t.TempDir(), Starter: func(context.Context, StartOptions) (StartResult, error) {
		starts++
		return StartResult{}, errors.New("unexpected daemon start")
	}})
	if err != nil {
		t.Fatal(err)
	}
	clientConn, serverConn := net.Pipe()
	client.conn = clientConn
	client.reader = bufio.NewReader(clientConn)
	go client.readLoop(clientConn, client.reader)
	defer client.Close()
	served := make(chan error, 1)
	go func() {
		defer serverConn.Close()
		var request protocol.Request
		if err := json.NewDecoder(serverConn).Decode(&request); err != nil {
			served <- err
			return
		}
		served <- json.NewEncoder(serverConn).Encode(protocol.Response{
			JSONRPC: "2.0", ID: request.ID,
			Error: protocol.NewError(protocol.ErrorDaemonDraining, "daemon is draining", protocol.ErrorData{}),
		})
	}()
	_, err = client.JobGet(context.Background(), JobGetParams{JobID: "job-1"})
	var rpcErr *protocol.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Object.Data.Code != protocol.ErrorDaemonDraining || starts != 0 {
		t.Fatalf("draining request: err=%v starts=%d", err, starts)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestConnectProtocolVersionMismatchDoesNotAutostart(t *testing.T) {
	t.Parallel()
	root := shortClientTempDir(t)
	socketPath := filepath.Join(root, protocol.SocketName)
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		if clientTestBindDeniedOutput(err.Error()) {
			clientTestSkipOrFailBindDenied(t, "protocol-mismatch listener", err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				done <- nil
				return
			}
			done <- err
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		if _, err := reader.ReadBytes('\n'); err != nil {
			done <- err
			return
		}
		done <- json.NewEncoder(conn).Encode(protocol.Response{
			JSONRPC: "2.0",
			ID:      json.RawMessage(`"hello"`),
			Result: protocol.HelloResult{
				ProtocolVersion: 1,
			},
		})
	}()

	var starts atomic.Int64
	starter := Starter(func(context.Context, StartOptions) (StartResult, error) {
		starts.Add(1)
		return StartResult{}, errors.New("starter should not be invoked for protocol mismatch")
	})
	client, err := Connect(context.Background(), Options{
		StateRoot:    root,
		Token:        "token",
		StartTimeout: 100 * time.Millisecond,
		Starter:      starter,
	})
	if client != nil {
		_ = client.Close()
	}
	if !errors.Is(err, ErrProtocolVersionMismatch) {
		t.Fatalf("Connect error = %v, want ErrProtocolVersionMismatch", err)
	}
	if got := starts.Load(); got != 0 {
		t.Fatalf("starter calls = %d, want 0", got)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestConnectBadTokenDoesNotAutostart(t *testing.T) {
	t.Parallel()
	root := shortClientTempDir(t)
	serverCtx, cancelServer := context.WithCancel(context.Background())
	done, err := startClientTestDaemon(serverCtx, root, "server-token")
	if err != nil {
		if clientTestBindDeniedOutput(err.Error()) {
			clientTestSkipOrFailBindDenied(t, "bad-token daemon", err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancelServer()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("server exited with error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("server did not stop")
		}
	})

	var starts atomic.Int64
	starter := Starter(func(context.Context, StartOptions) (StartResult, error) {
		starts.Add(1)
		return StartResult{}, errors.New("starter should not be invoked for bad token")
	})
	client, err := Connect(context.Background(), Options{
		StateRoot:    root,
		Token:        "client-token",
		StartTimeout: 100 * time.Millisecond,
		Starter:      starter,
	})
	if client != nil {
		_ = client.Close()
	}
	var rpcErr *protocol.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Object.Data.Code != protocol.ErrorUnauthorized {
		t.Fatalf("Connect error = %v, want unauthorized RPC error", err)
	}
	if got := starts.Load(); got != 0 {
		t.Fatalf("starter calls = %d, want 0", got)
	}
}

func runClientHello(t *testing.T, result string) HelloResult {
	t.Helper()
	hello, err := runClientHelloResult(t, result)
	if err != nil {
		t.Fatal(err)
	}
	return hello
}

func runClientHelloError(t *testing.T, result string) error {
	t.Helper()
	_, err := runClientHelloResult(t, result)
	if err == nil {
		t.Fatal("clientHello succeeded, want error")
	}
	return err
}

func runClientHelloResult(t *testing.T, result string) (HelloResult, error) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})

	errCh := make(chan error, 1)
	go func() {
		reader := bufio.NewReader(serverConn)
		if _, err := reader.ReadBytes('\n'); err != nil {
			errCh <- err
			return
		}
		var value any
		if err := json.Unmarshal([]byte(result), &value); err != nil {
			errCh <- err
			return
		}
		errCh <- json.NewEncoder(serverConn).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      "hello",
			"result":  value,
		})
	}()

	hello, err := clientHelloWithRelease(context.Background(), clientConn, bufio.NewReader(clientConn), "token", "")
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	return hello, err
}

func TestJobGetReflectWalksEveryRecordField(t *testing.T) {
	want := reflectPopulatedValue[JobGetResult](t)
	client, requests, done := newOneShotClient(t, protocol.Response{Result: want})

	got, err := client.JobGet(context.Background(), JobGetParams{JobID: "job-reflect"})
	if err != nil {
		t.Fatal(err)
	}
	assertJobGetRequest(t, <-requests, JobGetParams{JobID: "job-reflect"})
	assertOneShotClientDone(t, done)
	assertReflectDecoded(t, reflect.ValueOf(want), reflect.ValueOf(got), "job.get record")
}

func TestSteerUsesJobSteerWireMethod(t *testing.T) {
	want := JobSteerResult{
		JobID: "job-steer", MessageID: "message-1", Status: protocol.SteerStatusAdmitted,
	}
	client, requests, done := newOneShotClient(t, protocol.Response{Result: want})
	params := JobSteerParams{JobID: "job-steer", MessageID: "message-1", Text: "continue"}
	got, err := client.Steer(context.Background(), params)
	if err != nil {
		t.Fatal(err)
	}
	request := <-requests
	if request.Method != protocol.MethodJobSteer {
		t.Fatalf("method = %q, want %q", request.Method, protocol.MethodJobSteer)
	}
	var gotParams JobSteerParams
	if err := json.Unmarshal(request.Params, &gotParams); err != nil {
		t.Fatalf("decode job.steer params: %v", err)
	}
	if gotParams != params {
		t.Fatalf("job.steer params = %#v, want %#v", gotParams, params)
	}
	assertOneShotClientDone(t, done)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("job.steer result = %#v, want %#v", got, want)
	}
}

func TestJobListReflectWalksEverySummaryField(t *testing.T) {
	want := reflectPopulatedValue[JobSummaryWire](t)
	params := JobListParams{
		WorkspaceKey: "workspace-reflect",
		Tags:         map[string]string{"team": "core"},
		States:       []PublicState{protocol.PublicStateRunning},
	}
	client, requests, done := newOneShotClient(t, protocol.Response{
		Result: JobListResult{Jobs: []JobSummaryWire{want}},
	})

	got, err := client.JobList(context.Background(), params)
	if err != nil {
		t.Fatal(err)
	}
	assertJobListRequest(t, <-requests, params)
	assertOneShotClientDone(t, done)
	if len(got.Jobs) != 1 {
		t.Fatalf("job.list summaries = %d, want 1", len(got.Jobs))
	}
	assertReflectDecoded(t, reflect.ValueOf(want), reflect.ValueOf(got.Jobs[0]), "job.list summary")
}

func TestJobTranscriptReflectWalksEveryTranscriptField(t *testing.T) {
	want := reflectPopulatedValue[JobTranscriptResult](t)
	since := time.Date(2025, time.January, 2, 3, 4, 5, 0, time.UTC)
	sinceOrdinal := 7
	last := 3
	limit := 2
	params := JobTranscriptParams{
		JobID:        "job-reflect",
		Kinds:        []string{"message", "error"},
		Since:        &since,
		SinceOrdinal: &sinceOrdinal,
		Last:         &last,
		Limit:        &limit,
	}
	client, requests, done := newOneShotClient(t, protocol.Response{Result: want})

	got, err := client.JobTranscript(context.Background(), params)
	if err != nil {
		t.Fatal(err)
	}
	assertJobTranscriptRequest(t, <-requests, params)
	assertOneShotClientDone(t, done)
	assertReflectDecoded(t, reflect.ValueOf(want), reflect.ValueOf(got), "job.transcript result")
}

func TestArtifactsPruneSendsTypedRequestAndReadsResult(t *testing.T) {
	dryRun := false
	params := ArtifactsPruneParams{
		DryRun:              &dryRun,
		SuccessfulOlderThan: "168h",
		FailedOlderThan:     "720h",
	}
	want := reflectPopulatedValue[ArtifactsPruneResult](t)
	client, requests, done := newOneShotClient(t, protocol.Response{Result: want})
	got, err := client.ArtifactsPrune(context.Background(), params)
	if err != nil {
		t.Fatal(err)
	}
	request := <-requests
	if request.Method != protocol.MethodArtifactsPrune {
		t.Fatalf("method = %q, want %q", request.Method, protocol.MethodArtifactsPrune)
	}
	var gotParams ArtifactsPruneParams
	if err := json.Unmarshal(request.Params, &gotParams); err != nil {
		t.Fatalf("decode artifacts.prune params: %v", err)
	}
	if !reflect.DeepEqual(gotParams, params) {
		t.Fatalf("artifacts.prune params = %#v, want %#v", gotParams, params)
	}
	assertOneShotClientDone(t, done)
	assertReflectDecoded(t, reflect.ValueOf(want), reflect.ValueOf(got), "artifacts.prune result")
}

func TestJobGetEmptyIDReturnsTypedRPCError(t *testing.T) {
	client, requests, done := newOneShotClient(t, protocol.Response{Error: protocol.NewError(
		protocol.ErrorInvalidTaskSpec,
		"jobId is required",
		protocol.ErrorData{},
	)})

	_, err := client.JobGet(context.Background(), JobGetParams{})
	assertJobGetRequest(t, <-requests, JobGetParams{})
	assertOneShotClientDone(t, done)
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		t.Fatalf("JobGet empty ID error = %T %v, want *RPCError", err, err)
	}
	if rpcErr.Object.Data.Code != protocol.ErrorInvalidTaskSpec {
		t.Fatalf("JobGet empty ID code = %q, want %q", rpcErr.Object.Data.Code, protocol.ErrorInvalidTaskSpec)
	}
}

func TestJobGetReturnsTypedRPCError(t *testing.T) {
	const jsonRPCCode = -32017
	client, _, done := newOneShotClient(t, protocol.Response{Error: &protocol.ErrorObject{
		Code:    jsonRPCCode,
		Message: "backend unavailable",
		Data: protocol.ErrorData{
			Code: protocol.ErrorBackendUnavailable,
		},
	}})

	_, err := client.JobGet(context.Background(), JobGetParams{JobID: "job-error"})
	if err == nil {
		t.Fatal("JobGet succeeded, want RPC error")
	}
	assertOneShotClientDone(t, done)
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		t.Fatalf("JobGet error = %T %v, want *RPCError", err, err)
	}
	if rpcErr.Object.Code != jsonRPCCode {
		t.Fatalf("JSON-RPC code = %d, want %d", rpcErr.Object.Code, jsonRPCCode)
	}
	if got, want := FailureClass(rpcErr.Object.Data.Code), protocol.FailureClassBackendUnavailable; got != want {
		t.Fatalf("failure class = %q, want %q", got, want)
	}
}

func TestJobGetVersionMismatchRPCErrorIsTyped(t *testing.T) {
	const jsonRPCCode = -32018
	client, _, done := newOneShotClient(t, protocol.Response{Error: &protocol.ErrorObject{
		Code:    jsonRPCCode,
		Message: "protocol version mismatch",
		Data: protocol.ErrorData{
			Code:                  protocol.ErrorVersionMismatch,
			ServerProtocolVersion: protocol.Version + 1,
		},
	}})

	_, err := client.JobGet(context.Background(), JobGetParams{JobID: "job-version-mismatch"})
	if err == nil {
		t.Fatal("JobGet succeeded, want protocol version mismatch")
	}
	assertOneShotClientDone(t, done)
	if !errors.Is(err, ErrProtocolVersionMismatch) {
		t.Fatalf("JobGet error = %v, want ErrProtocolVersionMismatch", err)
	}
	var mismatch *ProtocolVersionMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("JobGet error = %T %v, want *ProtocolVersionMismatchError", err, err)
	}
	if mismatch.Expected != protocol.Version || mismatch.Received != protocol.Version+1 {
		t.Fatalf("version mismatch = %#v, want expected %d received %d", mismatch, protocol.Version, protocol.Version+1)
	}
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		t.Fatalf("JobGet error = %T %v, want wrapped *RPCError", err, err)
	}
	if !errors.Is(err, rpcErr) {
		t.Fatalf("JobGet error = %v, want errors.Is through wrapped RPC error", err)
	}
	if rpcErr.Object.Code != jsonRPCCode || rpcErr.Object.Data.Code != protocol.ErrorVersionMismatch {
		t.Fatalf("wrapped RPC error = %#v, want JSON-RPC code %d and stable code %q", rpcErr, jsonRPCCode, protocol.ErrorVersionMismatch)
	}
}

func newOneShotClient(t *testing.T, response protocol.Response) (*Client, <-chan protocol.Request, <-chan error) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	client := &Client{
		conn:    clientConn,
		reader:  bufio.NewReader(clientConn),
		pending: make(map[string]pendingRequest),
	}
	requests := make(chan protocol.Request, 1)
	done := make(chan error, 1)
	go client.readLoop(clientConn, client.reader)
	go func() {
		defer serverConn.Close()
		line, err := bufio.NewReader(serverConn).ReadBytes('\n')
		if err != nil {
			done <- err
			return
		}
		var request protocol.Request
		if err := json.Unmarshal(line, &request); err != nil {
			done <- err
			return
		}
		requests <- request
		response.JSONRPC = "2.0"
		response.ID = request.ID
		done <- json.NewEncoder(serverConn).Encode(response)
	}()
	t.Cleanup(func() {
		_ = client.Close()
		_ = serverConn.Close()
	})
	return client, requests, done
}

func assertJobGetRequest(t *testing.T, request protocol.Request, want JobGetParams) {
	t.Helper()
	if request.Method != protocol.MethodJobGet {
		t.Fatalf("method = %q, want %q", request.Method, protocol.MethodJobGet)
	}
	var got JobGetParams
	if err := json.Unmarshal(request.Params, &got); err != nil {
		t.Fatalf("decode job.get params: %v", err)
	}
	if got != want {
		t.Fatalf("job.get params = %#v, want %#v", got, want)
	}
	if want.JobID == "" && len(request.Params) == 0 {
		t.Fatal("empty job.get params were omitted")
	}
}

func assertJobListRequest(t *testing.T, request protocol.Request, want JobListParams) {
	t.Helper()
	if request.Method != protocol.MethodJobList {
		t.Fatalf("method = %q, want %q", request.Method, protocol.MethodJobList)
	}
	var got JobListParams
	if err := json.Unmarshal(request.Params, &got); err != nil {
		t.Fatalf("decode job.list params: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("job.list params = %#v, want %#v", got, want)
	}
}

func assertJobTranscriptRequest(t *testing.T, request protocol.Request, want JobTranscriptParams) {
	t.Helper()
	if request.Method != protocol.MethodJobTranscript {
		t.Fatalf("method = %q, want %q", request.Method, protocol.MethodJobTranscript)
	}
	var got JobTranscriptParams
	if err := json.Unmarshal(request.Params, &got); err != nil {
		t.Fatalf("decode job.transcript params: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("job.transcript params = %#v, want %#v", got, want)
	}
}

func assertOneShotClientDone(t *testing.T, done <-chan error) {
	t.Helper()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func reflectPopulatedValue[T any](t *testing.T) T {
	t.Helper()
	return reflectPopulated(t, reflect.TypeFor[T]()).Interface().(T)
}

func reflectPopulated(t *testing.T, typ reflect.Type) reflect.Value {
	t.Helper()
	if typ == reflect.TypeFor[time.Time]() {
		return reflect.ValueOf(time.Date(2025, time.January, 2, 3, 4, 5, 0, time.UTC))
	}
	if typ == reflect.TypeFor[json.RawMessage]() {
		return reflect.ValueOf(json.RawMessage(`{"reflect":true}`))
	}

	switch typ.Kind() {
	case reflect.Bool:
		value := reflect.New(typ).Elem()
		value.SetBool(true)
		return value
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		value := reflect.New(typ).Elem()
		value.SetInt(7)
		return value
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		value := reflect.New(typ).Elem()
		value.SetUint(7)
		return value
	case reflect.Float32, reflect.Float64:
		value := reflect.New(typ).Elem()
		value.SetFloat(7.5)
		return value
	case reflect.String:
		value := reflect.New(typ).Elem()
		value.SetString("reflect-value")
		return value
	case reflect.Pointer:
		value := reflect.New(typ.Elem())
		value.Elem().Set(reflectPopulated(t, typ.Elem()))
		return value
	case reflect.Slice:
		value := reflect.MakeSlice(typ, 1, 1)
		value.Index(0).Set(reflectPopulated(t, typ.Elem()))
		return value
	case reflect.Array:
		value := reflect.New(typ).Elem()
		for i := 0; i < value.Len(); i++ {
			value.Index(i).Set(reflectPopulated(t, typ.Elem()))
		}
		return value
	case reflect.Map:
		value := reflect.MakeMapWithSize(typ, 1)
		value.SetMapIndex(reflectPopulated(t, typ.Key()), reflectPopulated(t, typ.Elem()))
		return value
	case reflect.Struct:
		value := reflect.New(typ).Elem()
		for i := 0; i < typ.NumField(); i++ {
			if !value.Field(i).CanSet() {
				continue
			}
			value.Field(i).Set(reflectPopulated(t, typ.Field(i).Type))
		}
		return value
	case reflect.Interface:
		value := reflect.New(typ).Elem()
		value.Set(reflect.ValueOf("reflect-value"))
		return value
	default:
		t.Fatalf("unsupported reflected response field type %s", typ)
		return reflect.Value{}
	}
}

func assertReflectDecoded(t *testing.T, want, got reflect.Value, path string) {
	t.Helper()
	if want.Type() != got.Type() {
		t.Fatalf("%s type = %s, want %s", path, got.Type(), want.Type())
	}
	if want.Type() == reflect.TypeFor[time.Time]() {
		if !reflect.DeepEqual(want.Interface(), got.Interface()) {
			t.Fatalf("%s = %#v, want %#v", path, got.Interface(), want.Interface())
		}
		return
	}

	switch want.Kind() {
	case reflect.Struct:
		for i := 0; i < want.NumField(); i++ {
			if want.Type().Field(i).PkgPath != "" {
				continue
			}
			assertReflectDecoded(t, want.Field(i), got.Field(i), path+"."+want.Type().Field(i).Name)
		}
	case reflect.Pointer:
		if want.IsNil() != got.IsNil() {
			t.Fatalf("%s nil = %t, want %t", path, got.IsNil(), want.IsNil())
		}
		if !want.IsNil() {
			assertReflectDecoded(t, want.Elem(), got.Elem(), path)
		}
	case reflect.Interface:
		if want.IsNil() != got.IsNil() {
			t.Fatalf("%s nil = %t, want %t", path, got.IsNil(), want.IsNil())
		}
		if !want.IsNil() {
			assertReflectDecoded(t, want.Elem(), got.Elem(), path)
		}
	case reflect.Slice, reflect.Array:
		if want.Len() != got.Len() {
			t.Fatalf("%s length = %d, want %d", path, got.Len(), want.Len())
		}
		for i := 0; i < want.Len(); i++ {
			assertReflectDecoded(t, want.Index(i), got.Index(i), fmt.Sprintf("%s[%d]", path, i))
		}
	case reflect.Map:
		if want.Len() != got.Len() {
			t.Fatalf("%s length = %d, want %d", path, got.Len(), want.Len())
		}
		for _, key := range want.MapKeys() {
			gotValue := got.MapIndex(key)
			if !gotValue.IsValid() {
				t.Fatalf("%s missing key %v", path, key.Interface())
			}
			assertReflectDecoded(t, want.MapIndex(key), gotValue, fmt.Sprintf("%s[%v]", path, key.Interface()))
		}
	default:
		if !reflect.DeepEqual(want.Interface(), got.Interface()) {
			t.Fatalf("%s = %#v, want %#v", path, got.Interface(), want.Interface())
		}
	}
}

func TestAutostartRaceStartsOneDaemon(t *testing.T) {
	t.Parallel()
	root := shortClientTempDir(t)
	serverCtx, cancelServer := context.WithCancel(context.Background())
	defer cancelServer()
	var starts atomic.Int64
	starter := Starter(func(ctx context.Context, opts StartOptions) (StartResult, error) {
		starts.Add(1)
		_, err := startClientTestDaemon(serverCtx, root, "race-token")
		if err != nil {
			return StartResult{}, err
		}
		if err := ctx.Err(); err != nil {
			return StartResult{}, ctx.Err()
		}
		return StartResult{PID: os.Getpid()}, nil
	})

	opts := Options{
		StateRoot:    root,
		Token:        "race-token",
		StartTimeout: 2 * time.Second,
		Starter:      starter,
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	clients := make(chan *Client, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := Connect(context.Background(), opts)
			if err != nil {
				errs <- err
				return
			}
			clients <- c
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if clientTestBindDeniedOutput(err.Error()) ||
			strings.Contains(strings.ToLower(err.Error()), "connect: no such file") {
			clientTestSkipOrFailBindDenied(t, "autostart race", err)
		}
		t.Fatalf("connect error: %v", err)
	}
	close(clients)
	for c := range clients {
		if c.HelloResult().ProtocolVersion != protocol.Version {
			t.Fatalf("hello = %+v", c.HelloResult())
		}
		_ = c.Close()
	}
	if got := starts.Load(); got != 1 {
		t.Fatalf("starts = %d, want 1", got)
	}
}

func TestAutostartTempFallbackRejectsUnsafeLockDir(t *testing.T) {
	originalUserCacheDir := autostartUserCacheDir
	originalTempDir := autostartTempDir
	t.Cleanup(func() {
		autostartUserCacheDir = originalUserCacheDir
		autostartTempDir = originalTempDir
	})
	tmp := t.TempDir()
	autostartUserCacheDir = func() (string, error) {
		return "", errors.New("no user cache for test")
	}
	autostartTempDir = func() string {
		return tmp
	}
	lockDir := filepath.Join(tmp, fmt.Sprintf("agentbus-start-locks-%d", os.Getuid()))
	if err := os.Mkdir(lockDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := autostartLockPath("unsafe-temp-dir-test")
	if !errors.Is(err, ErrAutostartLockUnsafe) {
		t.Fatalf("autostartLockPath error = %v, want ErrAutostartLockUnsafe", err)
	}
}

func TestAutostartPrimaryRejectsWorldWritableLockDir(t *testing.T) {
	originalUserCacheDir := autostartUserCacheDir
	t.Cleanup(func() { autostartUserCacheDir = originalUserCacheDir })
	cacheDir := t.TempDir()
	autostartUserCacheDir = func() (string, error) {
		return cacheDir, nil
	}
	lockDir := filepath.Join(cacheDir, "agentbus", "start-locks")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(lockDir, 0o777); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(lockDir, 0o700) })

	_, err := autostartLockPath("unsafe-primary-dir-test")
	if !errors.Is(err, ErrAutostartLockUnsafe) {
		t.Fatalf("autostartLockPath error = %v, want ErrAutostartLockUnsafe", err)
	}
}

func TestAutostartLockOpenRejectsSymlinkLockFile(t *testing.T) {
	originalUserCacheDir := autostartUserCacheDir
	t.Cleanup(func() { autostartUserCacheDir = originalUserCacheDir })
	cacheDir := t.TempDir()
	autostartUserCacheDir = func() (string, error) {
		return cacheDir, nil
	}
	lockKey := "symlink-lock-file-test"
	lockPath, err := autostartLockPath(lockKey)
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(target, []byte("target"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, lockPath); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	lock, err := openAutostartLockFileForKey(lockKey)
	if err == nil {
		_ = lock.Close()
		t.Fatal("openAutostartLockFileForKey succeeded for symlink lock file")
	}
	if !errors.Is(err, ErrAutostartLockUnsafe) {
		t.Fatalf("openAutostartLockFileForKey error = %v, want ErrAutostartLockUnsafe", err)
	}
}

func TestConnectHelloEOFAutostartsReplacement(t *testing.T) {
	t.Parallel()
	testConnectHelloTransportFailureAutostartsReplacement(t, "eof-token", nil)
}

func TestConnectHelloGarbageAutostartsReplacement(t *testing.T) {
	t.Parallel()
	testConnectHelloTransportFailureAutostartsReplacement(t, "garbage-token", func(conn net.Conn) error {
		_, err := conn.Write([]byte("not json\n"))
		return err
	})
}

func testConnectHelloTransportFailureAutostartsReplacement(t *testing.T, token string, write func(net.Conn) error) {
	t.Helper()
	root := shortClientTempDir(t)
	socketPath := filepath.Join(root, protocol.SocketName)
	startHelloTransportFailureDaemon(t, socketPath, write)

	serverCtx, cancelServer := context.WithCancel(context.Background())
	serverDone := make(chan error, 1)
	var starts atomic.Int64
	var serverStarted atomic.Bool
	starter := Starter(func(ctx context.Context, opts StartOptions) (StartResult, error) {
		starts.Add(1)
		done, err := startClientTestDaemon(serverCtx, root, token)
		if err != nil {
			return StartResult{}, err
		}
		serverStarted.Store(true)
		go func() { serverDone <- <-done }()
		if err := ctx.Err(); err != nil {
			return StartResult{}, ctx.Err()
		}
		return StartResult{PID: os.Getpid()}, nil
	})
	t.Cleanup(func() {
		cancelServer()
		if !serverStarted.Load() {
			return
		}
		select {
		case err := <-serverDone:
			if err != nil {
				t.Errorf("autostarted server exited with error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("autostarted server did not stop")
		}
	})

	client, err := Connect(context.Background(), Options{
		StateRoot:    root,
		Token:        token,
		StartTimeout: 2 * time.Second,
		Starter:      starter,
	})
	if err != nil {
		if clientTestBindDeniedOutput(err.Error()) {
			clientTestSkipOrFailBindDenied(t, "hello transport replacement", err)
		}
		t.Fatal(err)
	}
	defer client.Close()
	if got := starts.Load(); got != 1 {
		t.Fatalf("starts = %d, want 1", got)
	}
	if client.HelloResult().ProtocolVersion != protocol.Version {
		t.Fatalf("hello = %+v", client.HelloResult())
	}
}

func startHelloTransportFailureDaemon(t *testing.T, socketPath string, write func(net.Conn) error) {
	t.Helper()
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		if clientTestBindDeniedOutput(err.Error()) {
			clientTestSkipOrFailBindDenied(t, "hello transport listener", err)
		}
		t.Fatal(err)
	}
	unixListener, ok := listener.(*net.UnixListener)
	if !ok {
		t.Fatalf("listener type = %T, want *net.UnixListener", listener)
	}
	unixListener.SetUnlinkOnClose(false)
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				done <- nil
				return
			}
			done <- err
			return
		}
		_ = listener.Close()
		if write != nil {
			if err := write(conn); err != nil {
				_ = conn.Close()
				done <- err
				return
			}
		}
		done <- conn.Close()
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("hello failure daemon exited with error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("hello failure daemon did not stop")
		}
	})
}

func TestAutostartReplacesRefusedSocket(t *testing.T) {
	t.Parallel()
	root := shortClientTempDir(t)
	socketPath := filepath.Join(root, "agentbus.sock")
	stale, err := net.Listen("unix", socketPath)
	if err != nil {
		if clientTestBindDeniedOutput(err.Error()) {
			clientTestSkipOrFailBindDenied(t, "refused-socket listener", err)
		}
		t.Fatal(err)
	}
	unixListener, ok := stale.(*net.UnixListener)
	if !ok {
		t.Fatalf("listener type = %T, want *net.UnixListener", stale)
	}
	unixListener.SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	// A connect can transiently land in the closed listener's dying backlog
	// (observed on macOS under load); the precondition under test is only that
	// the socket BECOMES refused, so retry briefly instead of failing on the
	// first successful dial.
	refusedDeadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.DialTimeout("unix", socketPath, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			if time.Now().After(refusedDeadline) {
				t.Fatal("socket never became connection-refused after listener close")
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("dial to closed socket error = %v, want connection refused", err)
		}
		break
	}

	serverCtx, cancelServer := context.WithCancel(context.Background())
	serverDone := make(chan error, 1)
	var starts atomic.Int64
	starter := Starter(func(ctx context.Context, opts StartOptions) (StartResult, error) {
		starts.Add(1)
		done, err := startClientTestDaemon(serverCtx, root, "refused-token")
		if err != nil {
			return StartResult{}, err
		}
		go func() { serverDone <- <-done }()
		if err := ctx.Err(); err != nil {
			return StartResult{}, ctx.Err()
		}
		return StartResult{PID: os.Getpid()}, nil
	})
	t.Cleanup(func() {
		cancelServer()
		select {
		case err := <-serverDone:
			if err != nil {
				t.Errorf("autostarted server exited with error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("autostarted server did not stop")
		}
	})

	client, err := Connect(context.Background(), Options{
		StateRoot:    root,
		Token:        "refused-token",
		StartTimeout: 2 * time.Second,
		Starter:      starter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if got := starts.Load(); got != 1 {
		t.Fatalf("starts = %d, want 1", got)
	}
}

func TestConnectAutostartSurfacesLauncherFailureOnce(t *testing.T) {
	root := shortClientTempDir(t)
	bin, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTBUS_AUTOSTART_FAILURE_HELPER", "1")

	var starts atomic.Int64
	starter := Starter(func(ctx context.Context, opts StartOptions) (StartResult, error) {
		starts.Add(1)
		return defaultStarter(ctx, opts)
	})
	client, err := Connect(context.Background(), Options{
		StateRoot:    root,
		Token:        "token",
		CommandPath:  bin,
		StartTimeout: 2 * time.Second,
		Starter:      starter,
	})
	if client != nil {
		_ = client.Close()
	}
	var startup *daemonlaunch.StartupError
	if !errors.As(err, &startup) || !errors.Is(err, daemonlaunch.ErrStartupFailed) {
		t.Fatalf("Connect error = %T %v, want daemon launch startup failure", err, err)
	}
	if startup.Code != "strict admission support unavailable" ||
		!strings.Contains(startup.Message, "strict diagnostic from autostart helper") ||
		!strings.Contains(startup.StderrTail, "autostart helper startup stderr") {
		t.Fatalf("startup error = %+v, want typed diagnostic and stderr", startup)
	}
	if got := starts.Load(); got != 1 {
		t.Fatalf("starter calls = %d, want 1", got)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "startup-diagnostic.log" {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("state root entries after unsupported autostart = %v, want startup-diagnostic.log", names)
	}
	diagnostic, err := os.ReadFile(filepath.Join(root, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(diagnostic), "strict diagnostic from autostart helper") || !strings.Contains(string(diagnostic), "autostart helper startup stderr") {
		t.Fatalf("startup diagnostic = %q, want failed frame and stderr tail", diagnostic)
	}
}

func TestConnectAutostartStartResultKeepsTimeoutBehavior(t *testing.T) {
	t.Parallel()
	root := shortClientTempDir(t)
	const startTimeout = 180 * time.Millisecond
	starter := Starter(func(context.Context, StartOptions) (StartResult, error) {
		return StartResult{PID: 12345}, nil
	})

	start := time.Now()
	client, err := Connect(context.Background(), Options{
		StateRoot:    root,
		Token:        "token",
		StartTimeout: startTimeout,
		Starter:      starter,
	})
	elapsed := time.Since(start)
	if client != nil {
		_ = client.Close()
	}
	if err == nil {
		t.Fatal("Connect succeeded, want timeout")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Connect error = %v, want deadline exceeded", err)
	}
	if elapsed < startTimeout-40*time.Millisecond {
		t.Fatalf("Connect elapsed = %s, want timeout path near %s", elapsed, startTimeout)
	}
}

func TestConnectAutostartHelloHangUsesSingleStartTimeout(t *testing.T) {
	t.Parallel()
	root := shortClientTempDir(t)
	socketPath := filepath.Join(root, protocol.SocketName)
	const timeout = 200 * time.Millisecond
	listenerReady := make(chan struct{})
	listenerDone := make(chan error, 1)
	stopListener := make(chan struct{})
	var listenerStarted atomic.Bool
	var listenerMu sync.Mutex
	var hungListener net.Listener
	starter := Starter(func(context.Context, StartOptions) (StartResult, error) {
		listener, err := net.Listen("unix", socketPath)
		if err != nil {
			return StartResult{}, err
		}
		listenerMu.Lock()
		hungListener = listener
		listenerMu.Unlock()
		listenerStarted.Store(true)
		close(listenerReady)
		go func() {
			defer listener.Close()
			conn, err := listener.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					listenerDone <- nil
					return
				}
				listenerDone <- err
				return
			}
			defer conn.Close()
			_, _ = bufio.NewReader(conn).ReadBytes('\n')
			<-stopListener
			listenerDone <- nil
		}()
		return StartResult{ExistingDaemon: true}, nil
	})
	t.Cleanup(func() {
		if !listenerStarted.Load() {
			return
		}
		close(stopListener)
		listenerMu.Lock()
		if hungListener != nil {
			_ = hungListener.Close()
		}
		listenerMu.Unlock()
		select {
		case err := <-listenerDone:
			if err != nil {
				t.Errorf("hung listener exited with error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("hung listener did not stop")
		}
	})
	start := time.Now()
	client, err := Connect(context.Background(), Options{
		StateRoot:    root,
		SocketPath:   socketPath,
		Token:        "hung-token",
		StartTimeout: timeout,
		Starter:      starter,
	})
	elapsed := time.Since(start)
	if client != nil {
		_ = client.Close()
	}
	if err == nil {
		t.Fatal("Connect succeeded, want hello timeout")
	}
	if clientTestBindDeniedOutput(err.Error()) {
		clientTestSkipOrFailBindDenied(t, "hello-hang listener", err)
	}
	select {
	case <-listenerReady:
	default:
		t.Fatal("starter did not create hung listener")
	}
	if elapsed > 600*time.Millisecond {
		t.Fatalf("Connect elapsed = %s, want within one StartTimeout budget", elapsed)
	}
	if !errors.Is(err, context.DeadlineExceeded) && !strings.Contains(err.Error(), "i/o timeout") {
		t.Fatalf("Connect error = %v, want deadline/timeout", err)
	}
}

func TestDefaultStarterDoesNotCancelDaemonAfterStartupContextEnds(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix process signaling test")
	}
	dir := shortClientTempDir(t)
	bin, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTBUS_AUTOSTART_DETACH_HELPER", "1")
	t.Setenv("AGENTBUS_AUTOSTART_DETACH_ROOT", dir)
	t.Setenv("AGENTBUS_AUTOSTART_DETACH_TOKEN", "default-starter-token")
	errorPath := filepath.Join(dir, "default-starter-helper-error")
	t.Setenv("AGENTBUS_AUTOSTART_DETACH_ERROR_PATH", errorPath)
	ctx, cancel := context.WithCancel(context.Background())
	started, err := defaultStarter(ctx, StartOptions{
		StateRoot:   dir,
		SocketPath:  filepath.Join(dir, "agentbus.sock"),
		TokenPath:   filepath.Join(dir, "token"),
		CommandPath: bin,
	})
	if err != nil {
		if helperErr, readErr := os.ReadFile(errorPath); readErr == nil {
			if strings.Contains(string(helperErr), "operation not permitted") {
				clientTestSkipOrFailBindDenied(t, "default-starter detach helper", string(helperErr))
			}
			t.Fatalf("%v; helper error: %s", err, helperErr)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = started.KillAndWait() })
	cancel()
	time.Sleep(100 * time.Millisecond)
	if err := syscall.Kill(started.PID, 0); err != nil {
		t.Fatalf("autostarted daemon exited after startup context cancel: %v", err)
	}
}

func TestAutostartedDaemonSurvivesLauncherProcessGroupTermination(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("Unix process-group test")
	}
	root := shortClientTempDir(t)
	testBinary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	const token = "detach-token"
	errorPath := filepath.Join(root, "autostart-detach-daemon-error")

	cmd := exec.Command(testBinary, "-test.run=^TestAutostartDetachHelper$")
	cmd.Env = append(os.Environ(),
		"AGENTBUS_AUTOSTART_DETACH_HELPER=1",
		"AGENTBUS_AUTOSTART_DETACH_ROOT="+root,
		"AGENTBUS_AUTOSTART_DETACH_TOKEN="+token,
		"AGENTBUS_AUTOSTART_DETACH_COMMAND="+testBinary,
		"AGENTBUS_AUTOSTART_DETACH_ERROR_PATH="+errorPath,
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var output strings.Builder
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	helperPID := cmd.Process.Pid
	pidPath := filepath.Join(root, "agentbus.pid")
	daemonPID := 0
	helperWaited := false
	t.Cleanup(func() {
		if daemonPID == 0 {
			if pidData, readErr := os.ReadFile(pidPath); readErr == nil {
				daemonPID, _ = strconv.Atoi(strings.TrimSpace(string(pidData)))
			}
		}
		if daemonPID > 0 {
			if err := syscall.Kill(daemonPID, syscall.SIGTERM); err == nil {
				deadline := time.Now().Add(5 * time.Second)
				for syscall.Kill(daemonPID, 0) == nil && time.Now().Before(deadline) {
					time.Sleep(20 * time.Millisecond)
				}
				if syscall.Kill(daemonPID, 0) == nil {
					_ = syscall.Kill(daemonPID, syscall.SIGKILL)
					t.Errorf("autostarted daemon %d did not exit after SIGTERM; sent SIGKILL", daemonPID)
				}
			} else if !errors.Is(err, syscall.ESRCH) {
				t.Errorf("stop autostarted daemon: %v", err)
			}
		}
		if !helperWaited && cmd.ProcessState == nil {
			_ = syscall.Kill(-helperPID, syscall.SIGKILL)
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	waitErr := cmd.Wait()
	helperWaited = true
	if waitErr != nil {
		if daemonErr, readErr := os.ReadFile(errorPath); readErr == nil && strings.Contains(string(daemonErr), "operation not permitted") {
			clientTestSkipOrFailBindDenied(t, "process-group detach helper", string(daemonErr))
		}
		t.Fatalf("autostart helper failed: %v\n%s", waitErr, output.String())
	}

	pidData, err := os.ReadFile(pidPath)
	if err != nil {
		t.Fatal(err)
	}
	daemonPID, err = strconv.Atoi(strings.TrimSpace(string(pidData)))
	if err != nil {
		t.Fatalf("parse daemon pid %q: %v", pidData, err)
	}

	if err := syscall.Kill(-helperPID, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("terminate helper process group: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := syscall.Kill(daemonPID, 0); err != nil {
		t.Fatalf("autostarted daemon exited with launcher process group: %v", err)
	}

	client, err := Connect(context.Background(), Options{
		StateRoot:        root,
		Token:            token,
		DisableAutoStart: true,
	})
	if err != nil {
		t.Fatalf("connect to daemon after launcher process-group termination: %v", err)
	}
	defer client.Close()
}

func TestAutostartDetachHelper(t *testing.T) {
	if os.Getenv("AGENTBUS_AUTOSTART_DETACH_HELPER") != "1" {
		t.Skip("autostart detach helper")
	}
	client, err := Connect(context.Background(), Options{
		StateRoot:    os.Getenv("AGENTBUS_AUTOSTART_DETACH_ROOT"),
		Token:        os.Getenv("AGENTBUS_AUTOSTART_DETACH_TOKEN"),
		CommandPath:  os.Getenv("AGENTBUS_AUTOSTART_DETACH_COMMAND"),
		StartTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func startClientTestDaemon(ctx context.Context, root, token string) (<-chan error, error) {
	if root == "" {
		return nil, errors.New("state root is required")
	}
	if token == "" {
		token = "test-token"
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	if err := atomicWrite(filepath.Join(root, protocol.TokenFileName), []byte(token+"\n"), 0o600); err != nil {
		return nil, err
	}
	socketPath := filepath.Join(root, protocol.SocketName)
	_ = os.Remove(socketPath)
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() {
		<-ctx.Done()
		_ = listener.Close()
	}()
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					done <- nil
					return
				}
				done <- err
				return
			}
			go serveClientTestConn(conn, token)
		}
	}()
	return done, nil
}

func serveClientTestConn(conn net.Conn, token string) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	encoder := json.NewEncoder(conn)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return
		}
		var req protocol.Request
		if err := json.Unmarshal([]byte(strings.TrimSpace(string(line))), &req); err != nil {
			continue
		}
		resp := protocol.Response{JSONRPC: "2.0", ID: req.ID}
		switch req.Method {
		case protocol.MethodHello:
			var params protocol.HelloParams
			if err := json.Unmarshal(req.Params, &params); err != nil {
				resp.Error = protocol.NewError(protocol.ErrorInvalidTaskSpec, "invalid hello params", protocol.ErrorData{})
				break
			}
			if params.Token != token {
				resp.Error = protocol.NewError(protocol.ErrorUnauthorized, "unauthorized", protocol.ErrorData{})
				break
			}
			if params.ClientProtocolVersion != protocol.Version {
				resp.Error = protocol.NewError(
					protocol.ErrorVersionMismatch,
					"protocol version mismatch",
					protocol.ErrorData{ServerProtocolVersion: protocol.Version},
				)
				break
			}
			resp.Result = protocol.HelloResult{
				ProtocolVersion: protocol.Version,
			}
		default:
			resp.Error = protocol.NewError(protocol.ErrorMethodNotFound, "method not found", protocol.ErrorData{})
		}
		if err := encoder.Encode(resp); err != nil {
			return
		}
	}
}

func shortClientTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(os.TempDir(), "ab-client-")
	if err != nil {
		t.Fatal(err)
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func buildClientRealAgentbusBinary(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "agentbus")
	cmd := exec.Command("go", "build", "-o", path, "./cmd/agentbus")
	cmd.Dir = clientRepoRootFromCaller(t)
	cmd.Env = os.Environ()
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build ./cmd/agentbus: %v\n%s", err, output)
	}
	return path
}

func clientRepoRootFromCaller(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), ".."))
}

func TestClientJobWaitRoundTripAndTimeout(t *testing.T) {
	client, err := newClient(Options{StateRoot: t.TempDir(), DisableAutoStart: true})
	if err != nil {
		t.Fatal(err)
	}
	clientConn, serverConn := net.Pipe()
	client.conn = clientConn
	client.reader = bufio.NewReader(clientConn)
	go client.readLoop(clientConn, client.reader)
	defer client.Close()

	served := make(chan error, 1)
	go func() {
		defer serverConn.Close()
		dec := json.NewDecoder(serverConn)
		enc := json.NewEncoder(serverConn)

		// First call: delayed event response
		var req1 protocol.Request
		if err := dec.Decode(&req1); err != nil {
			served <- err
			return
		}
		if req1.Method != protocol.MethodJobWait {
			served <- fmt.Errorf("method = %q, want %q", req1.Method, protocol.MethodJobWait)
			return
		}
		var params1 JobWaitParams
		if err := json.Unmarshal(req1.Params, &params1); err != nil {
			served <- err
			return
		}
		if len(params1.JobIDs) != 1 || params1.JobIDs[0] != "job-1" || params1.TimeoutMS != 500 || params1.QuietAfterMS != 200 {
			served <- fmt.Errorf("unexpected params1: %+v", params1)
			return
		}
		time.Sleep(80 * time.Millisecond)
		now := time.Date(2026, time.December, 9, 12, 0, 0, 0, time.UTC)
		if err := enc.Encode(protocol.Response{
			JSONRPC: "2.0",
			ID:      req1.ID,
			Result: JobWaitResult{
				Events: []WaitEventWire{{
					Event:    WaitEventFinished,
					JobID:    "job-1",
					Backend:  "codex",
					State:    protocol.PublicStateCompleted,
					QueuedAt: now,
				}},
				Cursor:   "cur-1",
				TimedOut: false,
			},
		}); err != nil {
			served <- err
			return
		}

		// Second call: timed-out response
		var req2 protocol.Request
		if err := dec.Decode(&req2); err != nil {
			served <- err
			return
		}
		var params2 JobWaitParams
		if err := json.Unmarshal(req2.Params, &params2); err != nil {
			served <- err
			return
		}
		if params2.Cursor != "cur-1" {
			served <- fmt.Errorf("params2.Cursor = %q, want cur-1", params2.Cursor)
			return
		}
		served <- enc.Encode(protocol.Response{
			JSONRPC: "2.0",
			ID:      req2.ID,
			Result: JobWaitResult{
				Events:   []WaitEventWire{},
				Cursor:   "cur-1",
				TimedOut: true,
			},
		})
	}()

	res1, err := client.JobWait(context.Background(), JobWaitParams{
		JobIDs:       []string{"job-1"},
		TimeoutMS:    500,
		QuietAfterMS: 200,
	})
	if err != nil {
		t.Fatalf("JobWait 1 error = %v", err)
	}
	if res1.TimedOut || res1.Cursor != "cur-1" || len(res1.Events) != 1 || res1.Events[0].Event != WaitEventFinished {
		t.Fatalf("JobWait 1 result = %+v", res1)
	}

	res2, err := client.JobWait(context.Background(), JobWaitParams{
		JobIDs:    []string{"job-1"},
		Cursor:    res1.Cursor,
		TimeoutMS: 500,
	})
	if err != nil {
		t.Fatalf("JobWait 2 error = %v", err)
	}
	if !res2.TimedOut || res2.Cursor != "cur-1" || len(res2.Events) != 0 {
		t.Fatalf("JobWait 2 result = %+v", res2)
	}

	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestClientJobWaitCancelClosesConnection(t *testing.T) {
	client, err := newClient(Options{StateRoot: t.TempDir(), DisableAutoStart: true})
	if err != nil {
		t.Fatal(err)
	}
	clientConn, serverConn := net.Pipe()
	client.conn = clientConn
	client.reader = bufio.NewReader(clientConn)
	go client.readLoop(clientConn, client.reader)
	defer client.Close()

	eofSeen := make(chan struct{})
	go func() {
		defer serverConn.Close()
		reader := bufio.NewReader(serverConn)
		if _, err := reader.ReadBytes('\n'); err != nil {
			return
		}
		// Block reading until client drops the connection on cancel.
		_, _ = reader.ReadByte()
		close(eofSeen)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = client.JobWait(ctx, JobWaitParams{JobIDs: []string{"job-1"}, TimeoutMS: 60000})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("JobWait error = %v, want context.DeadlineExceeded", err)
	}
	select {
	case <-eofSeen:
	case <-time.After(time.Second):
		t.Fatal("server did not observe EOF after JobWait context canceled")
	}
}

type delayedReadErrorConn struct {
	net.Conn
	releaseErr chan struct{}
	readOnce   sync.Once
	readDone   chan struct{}
}

func (c *delayedReadErrorConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		<-c.releaseErr
		c.readOnce.Do(func() { close(c.readDone) })
	}
	return n, err
}

func TestClientDropConnectionOldReadLoopDoesNotFailNewConnection(t *testing.T) {
	client, err := newClient(Options{StateRoot: t.TempDir(), DisableAutoStart: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	oldPipeClient, oldPipeServer := net.Pipe()
	defer oldPipeServer.Close()
	oldConn := &delayedReadErrorConn{
		Conn:       oldPipeClient,
		releaseErr: make(chan struct{}),
		readDone:   make(chan struct{}),
	}
	client.conn = oldConn
	client.reader = bufio.NewReader(oldConn)
	go client.readLoop(oldConn, client.reader)

	// Drop the old connection while its readLoop is still delayed before handling the error.
	client.dropConnection(oldConn)

	// Install a new connection and start a request on it before the old readLoop finishes unwinding.
	newClientConn, newServerConn := net.Pipe()
	defer newServerConn.Close()
	client.mu.Lock()
	client.conn = newClientConn
	client.reader = bufio.NewReader(newClientConn)
	client.mu.Unlock()
	go client.readLoop(newClientConn, client.reader)

	newReqReceived := make(chan protocol.Request, 1)
	releaseNewReply := make(chan struct{})
	serverErr := make(chan error, 1)
	go func() {
		dec := json.NewDecoder(newServerConn)
		var req protocol.Request
		if err := dec.Decode(&req); err != nil {
			serverErr <- err
			return
		}
		newReqReceived <- req
		<-releaseNewReply
		serverErr <- json.NewEncoder(newServerConn).Encode(protocol.Response{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  JobGetResult{JobID: "job-new", State: protocol.PublicStateCompleted},
		})
	}()

	getDone := make(chan struct {
		res JobGetResult
		err error
	}, 1)
	go func() {
		res, err := client.JobGet(context.Background(), JobGetParams{JobID: "job-new"})
		getDone <- struct {
			res JobGetResult
			err error
		}{res: res, err: err}
	}()

	select {
	case <-newReqReceived:
	case <-time.After(time.Second):
		t.Fatal("new connection did not receive JobGet request")
	}

	// Let the old readLoop observe its error and run failPendingForConn while newConn has an in-flight request.
	close(oldConn.releaseErr)
	select {
	case <-oldConn.readDone:
	case <-time.After(time.Second):
		t.Fatal("old readLoop did not exit")
	}
	// Give the old readLoop a moment to finish failPendingForConn and its connection check.
	time.Sleep(20 * time.Millisecond)

	// Now reply on the new connection; JobGet must succeed and client.conn must remain newClientConn.
	close(releaseNewReply)
	select {
	case got := <-getDone:
		if got.err != nil || got.res.JobID != "job-new" || got.res.State != protocol.PublicStateCompleted {
			t.Fatalf("new connection JobGet = (%+v, %v), want completed job-new", got.res, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("new connection JobGet did not complete")
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
	client.mu.Lock()
	activeConn := client.conn
	client.mu.Unlock()
	if activeConn != newClientConn {
		t.Fatalf("client.conn = %v, want newClientConn", activeConn)
	}
}
