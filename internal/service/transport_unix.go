//go:build darwin || linux

package service

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

type connection struct {
	server  *Server
	conn    net.Conn
	waitCtx context.Context
	hello   bool
}

func (c *connection) waitContext() context.Context {
	if c != nil && c.waitCtx != nil {
		return c.waitCtx
	}
	return context.Background()
}

const maxQueuedConnectionFrames = 64

type scannedFrame struct {
	line []byte
	err  error
}

type connectionFrameQueue struct {
	mu     sync.Mutex
	frames []scannedFrame
	closed bool
	notify chan struct{}
}

func newConnectionFrameQueue() *connectionFrameQueue {
	return &connectionFrameQueue{notify: make(chan struct{}, 1)}
}

func (q *connectionFrameQueue) push(frame scannedFrame) bool {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return false
	}
	if frame.err == nil && len(q.frames) >= maxQueuedConnectionFrames {
		q.frames = append(q.frames, scannedFrame{err: errors.New("too many pipelined JSON-RPC frames")})
		q.closed = true
		q.mu.Unlock()
		q.signal()
		return false
	}
	q.frames = append(q.frames, frame)
	q.mu.Unlock()
	q.signal()
	return true
}

func (q *connectionFrameQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.signal()
}

func (q *connectionFrameQueue) signal() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *connectionFrameQueue) pop() (scannedFrame, bool) {
	for {
		q.mu.Lock()
		if len(q.frames) > 0 {
			frame := q.frames[0]
			q.frames[0] = scannedFrame{}
			q.frames = q.frames[1:]
			q.mu.Unlock()
			return frame, true
		}
		if q.closed {
			q.mu.Unlock()
			return scannedFrame{}, false
		}
		q.mu.Unlock()
		<-q.notify
	}
}

func (c *connection) serve() {
	defer c.conn.Close()
	waitCtx, cancelWait := context.WithCancel(context.Background())
	defer cancelWait()
	c.waitCtx = waitCtx

	queue := newConnectionFrameQueue()
	go func() {
		defer queue.close()
		defer cancelWait()
		scanner := bufio.NewScanner(c.conn)
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for scanner.Scan() {
			line := bytes.TrimSpace(scanner.Bytes())
			if len(line) == 0 {
				continue
			}
			if !queue.push(scannedFrame{line: append([]byte(nil), line...)}) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			queue.push(scannedFrame{err: err})
		}
	}()

	for {
		frame, ok := queue.pop()
		if !ok {
			break
		}
		if frame.err != nil {
			message := "JSON-RPC connection read failed"
			if errors.Is(frame.err, bufio.ErrTooLong) {
				message = "JSON-RPC request frame exceeded 4194304 byte limit"
			}
			_ = c.writeOversizedRequestResponse(protocol.Response{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   protocol.NewError(protocol.ErrorInvalidTaskSpec, message, protocol.ErrorData{}),
			})
			break
		}
		var request protocol.Request
		if err := json.Unmarshal(frame.line, &request); err != nil {
			if err := c.writeResponse(protocol.Response{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   protocol.NewError(protocol.ErrorInvalidTaskSpec, "malformed JSON-RPC frame", protocol.ErrorData{}),
			}); err != nil {
				break
			}
			continue
		}
		if len(request.ID) == 0 && requiresRequestID(request.Method) {
			if err := c.writeResponse(protocol.Response{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   protocol.NewError(protocol.ErrorInvalidTaskSpec, request.Method+" requires a JSON-RPC id", protocol.ErrorData{}),
			}); err != nil {
				break
			}
			continue
		}
		admitted := false
		isWait := request.Method == protocol.MethodJobWait
		var outcome requestOutcome
		if request.Method != protocol.MethodHello && c.hello {
			if isWait {
				admitted = c.server.beginWaitRequest()
			} else {
				admitted = c.server.beginRequest()
			}
		}
		if request.Method != protocol.MethodHello && c.hello && !admitted {
			outcome.err = protocol.NewError(protocol.ErrorDaemonDraining, "daemon is draining", protocol.ErrorData{})
		} else {
			outcome = c.server.handle(c, request)
		}
		var writeErr error
		if len(request.ID) != 0 {
			response := protocol.Response{JSONRPC: "2.0", ID: request.ID, Result: outcome.result, Error: outcome.err}
			writeErr = c.writeResponse(response)
		}
		if admitted {
			if isWait {
				c.server.endWaitRequest()
			} else {
				c.server.endRequest()
			}
		}
		if writeErr != nil {
			break
		}
	}
}

func (c *connection) writeOversizedRequestResponse(response protocol.Response) error {
	if c == nil || c.conn == nil {
		return net.ErrClosed
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(oversizedWriteTimeout)); err != nil {
		_ = c.conn.Close()
		return err
	}
	defer c.conn.SetWriteDeadline(time.Time{})
	return c.writeResponse(response)
}

func requiresRequestID(method string) bool {
	return method == protocol.MethodHello || method == protocol.MethodBackendInspect || method == protocol.MethodArtifactsPrune || method == protocol.MethodSessionDiscard || method == protocol.MethodJobWait
}

func (c *connection) writeResponse(response protocol.Response) error {
	if err := c.conn.SetWriteDeadline(time.Now().Add(oversizedWriteTimeout)); err != nil {
		return err
	}
	defer c.conn.SetWriteDeadline(time.Time{})
	return writeFrame(c.conn, response)
}

func writeFrame(writer io.Writer, value any) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	_, err = writer.Write(encoded)
	return err
}

type requestOutcome struct {
	result any
	err    *protocol.ErrorObject
}

func (s *Server) handle(connection *connection, request protocol.Request) requestOutcome {
	return s.enrichUnknownFieldOutcome(s.dispatch(connection, request))
}

func (s *Server) dispatch(connection *connection, request protocol.Request) requestOutcome {
	if request.JSONRPC != "2.0" || request.Method == "" {
		return requestOutcome{err: protocol.NewError(protocol.ErrorInvalidTaskSpec, "invalid JSON-RPC request", protocol.ErrorData{})}
	}
	if !connection.hello && request.Method != protocol.MethodHello {
		return requestOutcome{err: protocol.NewError(protocol.ErrorUnauthorized, "protocol.hello is required before other methods", protocol.ErrorData{})}
	}
	if connection.hello && request.Method == protocol.MethodHello {
		return requestOutcome{err: protocol.NewError(protocol.ErrorInvalidTaskSpec, "protocol.hello has already been completed on this connection", protocol.ErrorData{})}
	}
	switch request.Method {
	case protocol.MethodHello:
		return s.handleHello(connection, request.Params)
	case protocol.MethodJobSubmit:
		return s.handleJobSubmit(request.Params)
	case protocol.MethodJobGet:
		return s.handleJobGet(request.Params)
	case protocol.MethodJobList:
		return s.handleJobList(request.Params)
	case protocol.MethodJobWait:
		return s.handleJobWait(connection.waitContext(), request.Params)
	case protocol.MethodJobTranscript:
		return s.handleJobTranscript(request.Params)
	case protocol.MethodJobCancel:
		return s.handleJobCancel(request.Params)
	case protocol.MethodBackendInspect:
		return s.handleBackendInspect(request.Params)
	case protocol.MethodArtifactsPrune:
		return s.handleArtifactsPrune(request.Params)
	case protocol.MethodSessionDiscard:
		return s.handleSessionDiscard(request.Params)
	case protocol.MethodJobSteer:
		return s.handleJobSteer(request.Params)
	default:
		return requestOutcome{err: protocol.NewError(protocol.ErrorMethodNotFound, "method not found", protocol.ErrorData{})}
	}
}

func (s *Server) enrichUnknownFieldOutcome(outcome requestOutcome) requestOutcome {
	if outcome.err == nil || outcome.err.Data.Code != protocol.ErrorInvalidTaskSpec {
		return outcome
	}
	if !strings.Contains(outcome.err.Message, "unknown field") || strings.Contains(outcome.err.Message, "client/daemon version skew") {
		return outcome
	}
	enriched := *outcome.err
	enriched.Message = fmt.Sprintf("%s (daemon release %s, protocol %d; client/daemon version skew)", enriched.Message, releaseName(s.release), ProtocolVersion)
	outcome.err = &enriched
	return outcome
}

func (s *Server) handleHello(connection *connection, raw json.RawMessage) requestOutcome {
	var params protocol.HelloParams
	if err := decodeStrict(raw, &params); err != nil {
		return invalidParams(err)
	}
	if params.Token == "" || params.Token != s.token {
		return requestOutcome{err: protocol.NewError(protocol.ErrorUnauthorized, "missing or invalid hello token", protocol.ErrorData{})}
	}
	if params.ClientProtocolVersion != ProtocolVersion {
		return requestOutcome{err: protocol.NewError(protocol.ErrorVersionMismatch, "protocol version mismatch", protocol.ErrorData{ServerProtocolVersion: ProtocolVersion, ClientProtocolVersion: params.ClientProtocolVersion, ClientRelease: releaseName(params.ClientRelease), DaemonRelease: releaseName(s.release), DaemonExecutable: s.daemonExecutable()})}
	}
	connection.hello = true
	return requestOutcome{result: protocol.HelloResult{
		ProtocolVersion:  ProtocolVersion,
		DaemonRelease:    releaseName(s.release),
		DaemonExecutable: s.daemonExecutable(),
		BackendMetadata:  s.backendMetadata(),
	}}
}

func ensureStateRoot(root string) (string, error) {
	var err error
	if root == "" {
		root, err = engine.ResolveStateRoot()
		if err != nil {
			return "", err
		}
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", err
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func ensureToken(path, configured string) (string, error) {
	token, err := readExistingToken(path)
	if err == nil {
		return token, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	token = configured
	if token == "" {
		token, err = randomToken()
		if err != nil {
			return "", err
		}
	}
	created, err := createTokenExclusive(path, token)
	if err == nil {
		return created, nil
	}
	if errors.Is(err, os.ErrExist) {
		return waitForExistingToken(path)
	}
	return "", err
}

func randomToken() (string, error) {
	var bytes [32]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes[:]), nil
}

func readExistingToken(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", errors.New("agentbus token file is empty")
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return "", err
	}
	return token, nil
}

func waitForExistingToken(path string) (string, error) {
	deadline := time.Now().Add(time.Second)
	var last error
	for {
		token, err := readExistingToken(path)
		if err == nil {
			return token, nil
		}
		last = err
		if !errors.Is(err, os.ErrNotExist) && !strings.Contains(err.Error(), "token file is empty") {
			return "", err
		}
		if time.Now().After(deadline) {
			return "", last
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func createTokenExclusive(path, token string) (string, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	if _, err := file.Write([]byte(token + "\n")); err != nil {
		_ = file.Close()
		return "", err
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return "", err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	return token, nil
}

func isAddrInUse(err error) bool {
	return errors.Is(err, syscall.EADDRINUSE)
}

func (s *Server) lockSocketState() (*os.File, error) {
	file, err := os.OpenFile(filepath.Join(s.stateRoot, protocol.SocketName+".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if s.beforeSocketStateFlockHook != nil {
		s.beforeSocketStateFlockHook(file)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func unlockSocketState(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
}

// listenUnixSocketPrivate is called while the state-root socket lock is held.
func listenUnixSocketPrivate(path string) (net.Listener, socketFileIdentity, error) {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, socketFileIdentity{}, err
	}
	// Socket removal is identity checked by the caller, so net must not unlink
	// this path when listener setup later fails or the listener closes.
	listener.SetUnlinkOnClose(false)
	identity, err := statSocketFileIdentity(path)
	if err != nil {
		_ = listener.Close()
		return nil, socketFileIdentity{}, fmt.Errorf("lstat daemon socket %q after bind: %w", path, err)
	}
	failBound := func(err error) (net.Listener, socketFileIdentity, error) {
		_ = listener.Close()
		removeSocketPathIfIdentityLocked(path, identity, "listener setup failure")
		return nil, socketFileIdentity{}, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return failBound(err)
	}
	return listener, identity, nil
}

func statSocketFileIdentity(path string) (socketFileIdentity, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return socketFileIdentity{}, err
	}
	return socketFileIdentityFromStat(info.Sys())
}

func socketFileIdentityFromStat(sys any) (socketFileIdentity, error) {
	stat, ok := sys.(*syscall.Stat_t)
	if !ok {
		return socketFileIdentity{}, fmt.Errorf("unexpected socket stat type %T", sys)
	}
	return socketFileIdentity{dev: uint64(stat.Dev), ino: uint64(stat.Ino)}, nil
}

func (s *Server) removeOwnedSocket(owned socketFileIdentity, phase string) {
	socketLock, err := s.lockSocketState()
	if err != nil {
		log.Printf("agentbus daemon: lock socket removal during %s: %v", phase, err)
		return
	}
	defer socketLock.Close()
	defer func() { _ = unlockSocketState(socketLock) }()
	removeSocketPathIfIdentityLocked(s.socketPath, owned, phase)
}

// removeSocketPathIfIdentityLocked removes a socket only while the state-root
// socket lock is held.
func removeSocketPathIfIdentityLocked(path string, owned socketFileIdentity, phase string) {
	actual, err := statSocketFileIdentity(path)
	if err != nil {
		log.Printf("agentbus daemon: skipping socket removal during %s: cannot stat %s (%v); a replacement daemon may own the path", phase, path, err)
		return
	}
	if actual != owned {
		log.Printf("agentbus daemon: skipping socket removal during %s: replacement daemon owns %s", phase, path)
		return
	}
	if conn, dialErr := net.DialTimeout("unix", path, 250*time.Millisecond); dialErr == nil {
		_ = conn.Close()
		log.Printf("agentbus daemon: skipping socket removal during %s: %s accepts connections; a replacement daemon owns it", phase, path)
		return
	}
	if err := os.Remove(path); err != nil {
		log.Printf("agentbus daemon: remove owned socket during %s: %v", phase, err)
		return
	}
	log.Printf("agentbus daemon: removed owned socket during %s", phase)
}

func (s *Server) removeOwnedPIDFile(ctx context.Context, phase string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pidPath := filepath.Join(s.stateRoot, "agentbus.pid")
	raw, owned, err := readPIDFileNoFollow(pidPath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("agentbus daemon: skipping pid removal during %s: read %s: %v", phase, pidPath, err)
			return fmt.Errorf("%w: read %s: %w", ErrShutdownPIDTeardownFailed, pidPath, err)
		}
		return nil
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		log.Printf("agentbus daemon: skipping pid removal during %s: invalid pid file %s", phase, pidPath)
		return nil
	}
	if pid != os.Getpid() {
		log.Printf("agentbus daemon: skipping pid removal during %s: %s belongs to pid %d", phase, pidPath, pid)
		return nil
	}
	quarantineDir, quarantinePath, err := createPIDFileQuarantine(s.stateRoot)
	if err != nil {
		log.Printf("agentbus daemon: skipping pid removal during %s: create pid quarantine: %v", phase, err)
		return fmt.Errorf("%w: create pid quarantine: %w", ErrShutdownPIDTeardownFailed, err)
	}
	defer func() {
		if err := os.Remove(quarantineDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("agentbus daemon: remove pid quarantine directory during %s: %v", phase, err)
		}
	}()
	if err := os.Rename(pidPath, quarantinePath); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("agentbus daemon: skipping pid removal during %s: quarantine %s: %v", phase, pidPath, err)
			return fmt.Errorf("%w: quarantine %s: %w", ErrShutdownPIDTeardownFailed, pidPath, err)
		}
		return nil
	}
	quarantinedRaw, quarantined, err := readPIDFileNoFollow(quarantinePath)
	if err != nil {
		restoreErr := restoreQuarantinedPIDFile(pidPath, quarantinePath, phase)
		return errors.Join(
			fmt.Errorf("%w: validate quarantined pid %s: %w", ErrShutdownPIDTeardownFailed, quarantinePath, err),
			wrapPIDRestoreError(restoreErr),
		)
	}
	quarantinedPID, err := strconv.Atoi(strings.TrimSpace(string(quarantinedRaw)))
	if err != nil || quarantined != owned || quarantinedPID != os.Getpid() {
		restoreErr := restoreQuarantinedPIDFile(pidPath, quarantinePath, phase)
		return wrapPIDRestoreError(restoreErr)
	}
	if err := os.Remove(quarantinePath); err != nil {
		restoreErr := restoreQuarantinedPIDFile(pidPath, quarantinePath, phase)
		return errors.Join(
			fmt.Errorf("%w: remove owned pid during %s: %w", ErrShutdownPIDTeardownFailed, phase, err),
			wrapPIDRestoreError(restoreErr),
		)
	}
	log.Printf("agentbus daemon: removed owned pid during %s", phase)
	return nil
}

func readPIDFileNoFollow(path string) ([]byte, socketFileIdentity, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, socketFileIdentity{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, socketFileIdentity{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, socketFileIdentity{}, fmt.Errorf("unexpected pid stat type %T", info.Sys())
	}
	raw, err := io.ReadAll(file)
	if err != nil {
		return nil, socketFileIdentity{}, err
	}
	return raw, socketFileIdentity{dev: uint64(stat.Dev), ino: uint64(stat.Ino)}, nil
}

func createPIDFileQuarantine(stateRoot string) (string, string, error) {
	base := fmt.Sprintf("agentbus.pid.quarantine.%d.%d", os.Getpid(), time.Now().UnixNano())
	for i := 0; i < 10; i++ {
		dir := filepath.Join(stateRoot, fmt.Sprintf("%s.%d", base, i))
		if err := os.Mkdir(dir, 0o700); err == nil {
			return dir, filepath.Join(dir, "agentbus.pid"), nil
		} else if !errors.Is(err, os.ErrExist) {
			return "", "", err
		}
	}
	return "", "", fmt.Errorf("could not allocate unique pid quarantine path in %s", stateRoot)
}

func restoreQuarantinedPIDFile(pidPath, quarantinePath, phase string) error {
	if err := os.Link(quarantinePath, pidPath); err == nil {
		if removeErr := os.Remove(quarantinePath); removeErr != nil {
			log.Printf("agentbus daemon: restored pid during %s but could not remove quarantine %s: %v", phase, quarantinePath, removeErr)
			return removeErr
		}
		return nil
	} else if errors.Is(err, os.ErrExist) {
		if removeErr := os.Remove(quarantinePath); removeErr != nil {
			log.Printf("agentbus daemon: canonical pid exists during %s and quarantine %s remains: %v", phase, quarantinePath, removeErr)
			return removeErr
		}
		return nil
	} else {
		log.Printf("agentbus daemon: could not restore replacement pid during %s from %s to %s: %v", phase, quarantinePath, pidPath, err)
		return err
	}
}

func wrapPIDRestoreError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: restore pid ownership signal: %w", ErrShutdownPIDTeardownFailed, err)
}

func decodeStrict(raw json.RawMessage, dst any) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte("{}")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return errors.New("params must contain one JSON object")
	}
	return nil
}

func invalidParams(err error) requestOutcome {
	return requestOutcome{err: protocol.NewError(protocol.ErrorInvalidTaskSpec, err.Error(), protocol.ErrorData{})}
}

func releaseName(value string) string {
	if value == "" || value == "dev" {
		return "unknown"
	}
	return value
}
func (s *Server) daemonExecutable() string {
	s.mu.Lock()
	path := s.executablePath
	s.mu.Unlock()
	if path == "" {
		path, _ = os.Executable()
	}
	return path
}
