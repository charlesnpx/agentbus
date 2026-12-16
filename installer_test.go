package agentbus_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/charlesnpx/agentbus/internal/protocol"
)

type installerResult struct {
	Schema    int                              `json:"schema"`
	Name      string                           `json:"name"`
	Version   string                           `json:"version"`
	Operation string                           `json:"operation"`
	Kind      string                           `json:"kind"`
	Setup     []installerSetup                 `json:"setup"`
	Targets   map[string]installerTargetResult `json:"targets"`
	Warnings  []string                         `json:"warnings"`
}

type installerSetup struct {
	Kind        string `json:"kind"`
	Executable  string `json:"executable"`
	Remediation string `json:"remediation"`
}

type installerTargetResult struct {
	Files []installerFileResult `json:"files"`
}

type installerFileResult struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type cliVersionResult struct {
	Schema          int    `json:"schema"`
	Version         string `json:"version"`
	ProtocolVersion int    `json:"protocolVersion"`
}

var (
	offlineModCacheOnce sync.Once
	offlineModCachePath string
	offlineModCacheErr  error
)

func TestInstallerPlanJSONWithoutGoOnPath(t *testing.T) {
	root := repoRoot(t)
	version := readVersion(t, root)
	home := t.TempDir()
	canonicalHome, err := filepath.EvalSymlinks(home)
	if err != nil {
		t.Fatal(err)
	}
	cmd := installerCommand(t, root, "--plan", "--target", "all", "--json")
	cmd.Env = commandEnv(t, map[string]string{
		"HOME":       home,
		"CODEX_HOME": "",
		"PATH":       "/usr/bin:/bin",
	})
	stdout, stderr, err := runCommand(cmd)
	if err != nil {
		t.Fatalf("plan failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}

	result := decodeInstallerResult(t, stdout)
	if result.Schema != 1 || result.Name != "agentbus" || result.Version != version || result.Operation != "plan" || result.Kind != "delegated" {
		t.Fatalf("plan result = %+v", result)
	}
	for _, req := range result.Setup {
		if req.Executable == "go" {
			t.Fatalf("setup requires go, but release binaries make it optional: %+v", result.Setup)
		}
	}
	wantPaths := map[string]string{
		"tools":  filepath.Join(canonicalHome, ".local", "bin", "agentbus"),
		"claude": filepath.Join(canonicalHome, ".claude", "skills", "agentbus", "SKILL.md"),
		"codex":  filepath.Join(canonicalHome, ".codex", "skills", "agentbus", "SKILL.md"),
		"agy":    filepath.Join(canonicalHome, ".gemini", "config", "skills", "agentbus", "SKILL.md"),
	}
	if len(result.Targets) != len(wantPaths) {
		t.Fatalf("targets = %+v, want %d targets", result.Targets, len(wantPaths))
	}
	for target, wantPath := range wantPaths {
		targetResult, ok := result.Targets[target]
		if !ok {
			t.Fatalf("%s target missing from %+v", target, result.Targets)
		}
		if len(targetResult.Files) != 1 || targetResult.Files[0].Path != wantPath || targetResult.Files[0].SHA256 != "" {
			t.Fatalf("plan %s files = %+v, want path=%q and empty sha256", target, targetResult.Files, wantPath)
		}
		if _, err := os.Stat(wantPath); !os.IsNotExist(err) {
			t.Fatalf("plan created %s: stat err=%v", wantPath, err)
		}
	}
}

func TestInstallerInstallAndUninstallStagedTools(t *testing.T) {
	root := repoRoot(t)
	version := readVersion(t, root)
	stage := t.TempDir()

	cmd := installerCommand(t, root, "--install", "--target", "tools", "--json", "--install-root", stage)
	cmd.Env = offlineGoEnv(t)
	stdout, stderr, err := runCommand(cmd)
	if err != nil {
		t.Fatalf("install failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	installResult := decodeInstallerResult(t, stdout)
	if installResult.Operation != "install" || installResult.Version != version {
		t.Fatalf("install result = %+v", installResult)
	}
	tools := installResult.Targets["tools"].Files
	if len(tools) != 1 {
		t.Fatalf("tools files = %+v", tools)
	}
	tool := tools[0]
	canonicalStage, err := filepath.EvalSymlinks(stage)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(tool.Path, canonicalStage+string(os.PathSeparator)) {
		t.Fatalf("tool path %q is not inside stage %q", tool.Path, stage)
	}
	if tool.SHA256 == "" {
		t.Fatalf("installed tool missing sha256: %+v", tool)
	}
	if got := fileSHA256(t, tool.Path); got != tool.SHA256 {
		t.Fatalf("sha256 = %s, want %s", got, tool.SHA256)
	}

	versionCmd := exec.Command(tool.Path, "version", "--json")
	versionOut, versionErr, err := runCommand(versionCmd)
	if err != nil {
		t.Fatalf("staged binary version failed: %v stderr=%s stdout=%s", err, versionErr, versionOut)
	}
	var cli cliVersionResult
	if err := json.Unmarshal([]byte(versionOut), &cli); err != nil {
		t.Fatalf("decode version JSON: %v: %s", err, versionOut)
	}
	if cli.Version != version || cli.Schema != 1 || cli.ProtocolVersion != protocol.Version {
		t.Fatalf("CLI version = %+v", cli)
	}

	uninstallCmd := installerCommand(t, root, "--uninstall", "--target", "tools", "--json", "--install-root", stage)
	uninstallCmd.Env = commandEnv(t, nil)
	uninstallOut, uninstallErr, err := runCommand(uninstallCmd)
	if err != nil {
		t.Fatalf("uninstall failed: %v stderr=%s stdout=%s", err, uninstallErr, uninstallOut)
	}
	uninstallResult := decodeInstallerResult(t, uninstallOut)
	if uninstallResult.Operation != "uninstall" {
		t.Fatalf("uninstall result = %+v", uninstallResult)
	}
	if _, err := os.Stat(tool.Path); !os.IsNotExist(err) {
		t.Fatalf("staged tool still exists after uninstall: stat err=%v", err)
	}
}

func TestInstallerStagedInstallDoesNotRestartDaemon(t *testing.T) {
	root := repoRoot(t)
	stage := t.TempDir()
	liveHome := t.TempDir()
	stubBin := t.TempDir()
	pgrepCalled := filepath.Join(t.TempDir(), "pgrep-called")
	writeExecutable(t, filepath.Join(stubBin, "pgrep"), "#!/bin/sh\ntouch \"$AGENTBUS_PGREP_CALLED\"\nexit 1\n")

	cmd := installerCommand(t, root, "--install", "--target", "tools", "--json", "--install-root", stage)
	cmd.Env = offlineInstallerEnv(t, map[string]string{
		"HOME":                  liveHome,
		"PATH":                  stubBin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"AGENTBUS_PGREP_CALLED": pgrepCalled,
	})
	stdout, stderr, err := runCommand(cmd)
	if err != nil {
		t.Fatalf("staged install failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	if _, err := os.Stat(pgrepCalled); !os.IsNotExist(err) {
		t.Fatalf("staged install invoked pgrep: stat err=%v", err)
	}
	if warnings := decodeInstallerResult(t, stdout).Warnings; containsWarningText(warnings, "daemon") {
		t.Fatalf("staged install warnings = %#v, want no daemon restart warning", warnings)
	}
}

func TestInstallerLiveInstallWarnsForMatchingDaemonWithoutStoppingIt(t *testing.T) {
	root := repoRoot(t)
	home := t.TempDir()
	stubBin := t.TempDir()
	daemon := exec.Command("/bin/sh", "-c", "while IFS= read -r ignored; do :; done")
	daemonStdin, err := daemon.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := daemon.Start(); err != nil {
		_ = daemonStdin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = daemonStdin.Close()
		if daemon.Process != nil && daemon.ProcessState == nil {
			_ = daemon.Process.Kill()
			_ = daemon.Wait()
		}
	})
	canonicalHome, err := filepath.EvalSymlinks(home)
	if err != nil {
		t.Fatal(err)
	}
	toolPath := filepath.Join(canonicalHome, ".local", "bin", "agentbus")
	writeExecutable(t, filepath.Join(stubBin, "pgrep"), "#!/bin/sh\nprintf '%s\\n' \"$AGENTBUS_TEST_DAEMON_PID\"\n")
	writeExecutable(t, filepath.Join(stubBin, "ps"), "#!/bin/sh\nprintf '%s\\n' \"$AGENTBUS_TEST_DAEMON_COMMAND\"\n")

	cmd := installerCommand(t, root, "--install", "--target", "tools", "--json")
	cmd.Env = offlineInstallerEnv(t, map[string]string{
		"HOME":                         home,
		"PATH":                         stubBin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"AGENTBUS_TEST_DAEMON_PID":     fmt.Sprintf("%d", daemon.Process.Pid),
		"AGENTBUS_TEST_DAEMON_COMMAND": toolPath + " serve",
	})
	stdout, stderr, err := runCommand(cmd)
	if err != nil {
		t.Fatalf("live install failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	warnings := decodeInstallerResult(t, stdout).Warnings
	if !containsWarningText(warnings, fmt.Sprintf("running agentbus daemon (pid %d) will drain accepted work and exit when its binary becomes stale; the next ordinary client can start the selected binary", daemon.Process.Pid)) {
		t.Fatalf("live install warnings = %#v", warnings)
	}
	if err := daemon.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("daemon is not alive after install: %v", err)
	}
}

func TestInstallerRejectsMalformedFlags(t *testing.T) {
	root := repoRoot(t)
	tests := []struct {
		name           string
		args           []string
		stderrContains string
	}{
		{
			name:           "multiple operations",
			args:           []string{"--plan", "--install", "--target", "tools", "--json"},
			stderrContains: "agentbus installer:",
		},
		{
			name:           "unknown target",
			args:           []string{"--plan", "--target", "bogus", "--json"},
			stderrContains: "agentbus installer:",
		},
		{
			name:           "relative install root",
			args:           []string{"--install", "--target", "tools", "--json", "--install-root", "relative"},
			stderrContains: "agentbus installer:",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cmd := installerCommand(t, root, test.args...)
			cmd.Env = commandEnv(t, nil)
			stdout, stderr, err := runCommand(cmd)
			if err == nil {
				t.Fatalf("command succeeded unexpectedly: stdout=%s stderr=%s", stdout, stderr)
			}
			if strings.TrimSpace(stdout) != "" {
				t.Fatalf("malformed command wrote stdout: %q", stdout)
			}
			if !strings.Contains(stderr, test.stderrContains) {
				t.Fatalf("stderr does not contain %q: %q", test.stderrContains, stderr)
			}
		})
	}
}

func TestReleaseCheckValidatesInstallerJSONAndExactTag(t *testing.T) {
	root := repoRoot(t)
	version := readVersion(t, root)
	tag := "v" + version
	gitBin := fakeGitBin(t)

	cmd := releaseCheckCommand(t, root, tag)
	cmd.Env = releaseCheckEnv(t, gitBin, tag)
	stdout, stderr, err := runCommand(cmd)
	if err != nil {
		t.Fatalf("release-check failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	want := fmt.Sprintf("release-check: ok tag=%s version=%s", tag, version)
	if strings.TrimSpace(stdout) != want {
		t.Fatalf("release-check stdout = %q, want %q", strings.TrimSpace(stdout), want)
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("release-check wrote stderr: %q", stderr)
	}

	wrongTag := "v0.0.0"
	if wrongTag == tag {
		wrongTag = "v9.9.9"
	}
	mismatch := releaseCheckCommand(t, root, tag)
	mismatch.Env = releaseCheckEnv(t, gitBin, wrongTag)
	mismatchOut, mismatchErr, err := runCommand(mismatch)
	if err == nil {
		t.Fatalf("release-check succeeded with mismatched HEAD tag: stdout=%s stderr=%s", mismatchOut, mismatchErr)
	}
	if strings.TrimSpace(mismatchOut) != "" {
		t.Fatalf("tag mismatch wrote stdout: %q", mismatchOut)
	}
	if !strings.Contains(mismatchErr, "not requested tag") {
		t.Fatalf("tag mismatch stderr = %q", mismatchErr)
	}

	if _, err := exec.LookPath("jq"); err == nil {
		t.Run("jq fallback without python3", func(t *testing.T) {
			jqPath := pathWithoutPython3(t, gitBin)
			jqCmd := releaseCheckCommand(t, root, tag)
			jqCmd.Env = releaseCheckEnvWithPath(t, jqPath, tag)
			jqOut, jqErr, err := runCommand(jqCmd)
			if err != nil {
				t.Fatalf("release-check jq fallback failed: %v stderr=%s stdout=%s", err, jqErr, jqOut)
			}
			if strings.TrimSpace(jqOut) != want {
				t.Fatalf("release-check jq fallback stdout = %q, want %q", strings.TrimSpace(jqOut), want)
			}
			if strings.TrimSpace(jqErr) != "" {
				t.Fatalf("release-check jq fallback wrote stderr: %q", jqErr)
			}
		})
	}
}

func installerCommand(t *testing.T, root string, args ...string) *exec.Cmd {
	t.Helper()
	script := filepath.Join(root, "install-skill.sh")
	cmd := exec.Command("/bin/bash", append([]string{script}, args...)...)
	cmd.Dir = root
	return cmd
}

func releaseCheckCommand(t *testing.T, root string, tag string) *exec.Cmd {
	t.Helper()
	script := filepath.Join(root, "scripts", "release-check.sh")
	cmd := exec.Command("/bin/bash", script, tag)
	cmd.Dir = root
	return cmd
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func readVersion(t *testing.T, root string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "VERSION"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(raw))
}

func decodeInstallerResult(t *testing.T, raw string) installerResult {
	t.Helper()
	if !json.Valid([]byte(raw)) {
		t.Fatalf("output is not JSON: %q", raw)
	}
	var result installerResult
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		t.Fatalf("decode installer JSON: %v: %s", err, raw)
	}
	return result
}

func runCommand(cmd *exec.Cmd) (string, string, error) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func offlineGoEnv(t *testing.T) []string {
	t.Helper()
	return commandEnv(t, map[string]string{
		"GOCACHE":               privateTmpDir(t, "agentbus-gocache-*"),
		"GOMODCACHE":            offlineSeededModCache(t),
		"GOPROXY":               "off",
		"GOSUMDB":               "off",
		"AGENTBUS_INSTALL_FROM": "source",
	})
}

func offlineInstallerEnv(t *testing.T, overrides map[string]string) []string {
	t.Helper()
	base := map[string]string{
		"GOCACHE":               privateTmpDir(t, "agentbus-gocache-*"),
		"GOMODCACHE":            offlineSeededModCache(t),
		"GOPROXY":               "off",
		"GOSUMDB":               "off",
		"AGENTBUS_INSTALL_FROM": "source",
	}
	for key, value := range overrides {
		base[key] = value
	}
	return commandEnv(t, base)
}

func releaseCheckEnv(t *testing.T, gitBin string, headTag string) []string {
	t.Helper()
	return releaseCheckEnvWithPath(t, gitBin+string(os.PathListSeparator)+os.Getenv("PATH"), headTag)
}

func releaseCheckEnvWithPath(t *testing.T, pathEnv string, headTag string) []string {
	t.Helper()
	env := map[string]string{
		"FAKE_GIT_TAG":          headTag,
		"GOCACHE":               privateTmpDir(t, "agentbus-gocache-*"),
		"GOMODCACHE":            offlineSeededModCache(t),
		"GOFLAGS":               "-buildvcs=false",
		"GOPROXY":               "off",
		"GOSUMDB":               "off",
		"AGENTBUS_INSTALL_FROM": "source",
		"PATH":                  pathEnv,
	}
	return commandEnv(t, env)
}

func pathWithoutPython3(t *testing.T, gitBin string) string {
	t.Helper()
	binDir := t.TempDir()
	required := []string{"awk", "bash", "cat", "chmod", "cp", "dirname", "go", "jq", "mkdir", "mktemp", "rm", "sed", "tr"}
	for _, tool := range required {
		src, err := exec.LookPath(tool)
		if err != nil {
			t.Fatalf("look up %s: %v", tool, err)
		}
		if err := os.Symlink(src, filepath.Join(binDir, tool)); err != nil {
			t.Fatal(err)
		}
	}
	hasHashTool := false
	for _, tool := range []string{"sha256sum", "shasum"} {
		if src, err := exec.LookPath(tool); err == nil {
			if err := os.Symlink(src, filepath.Join(binDir, tool)); err != nil {
				t.Fatal(err)
			}
			hasHashTool = true
		}
	}
	if !hasHashTool {
		t.Fatal("neither sha256sum nor shasum found on PATH")
	}
	return gitBin + string(os.PathListSeparator) + binDir
}

func offlineSeededModCache(t *testing.T) string {
	t.Helper()
	if cache := os.Getenv("AGENTBUS_OFFLINE_MODCACHE"); cache != "" {
		return cache
	}

	offlineModCacheOnce.Do(func() {
		root := repoRoot(t)
		dir, err := os.MkdirTemp(os.TempDir(), "agentbus-offline-gomodcache-*")
		if err != nil {
			offlineModCacheErr = fmt.Errorf("create offline module cache: %w", err)
			return
		}

		cmd := exec.Command("go", "mod", "download", "all")
		cmd.Dir = root
		cmd.Env = commandEnv(t, map[string]string{
			"GOMODCACHE": dir,
			"GOFLAGS":    "-mod=mod",
		})
		stdout, stderr, err := runCommand(cmd)
		if err != nil {
			_ = os.RemoveAll(dir)
			offlineModCacheErr = fmt.Errorf("go mod download all failed: %w stderr=%s stdout=%s", err, stderr, stdout)
			return
		}
		offlineModCachePath = dir
	})
	if offlineModCacheErr != nil {
		t.Skipf("offline installer build test needs a network-seeded or AGENTBUS_OFFLINE_MODCACHE module cache; skipping: %v", offlineModCacheErr)
	}
	if offlineModCachePath == "" {
		t.Skip("offline installer build test needs a network-seeded or AGENTBUS_OFFLINE_MODCACHE module cache; skipping")
	}
	return offlineModCachePath
}

func commandEnv(t *testing.T, overrides map[string]string) []string {
	t.Helper()
	env := os.Environ()
	if len(overrides) == 0 {
		return env
	}
	filtered := make([]string, 0, len(env)+len(overrides))
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if _, ok := overrides[key]; ok {
			continue
		}
		filtered = append(filtered, entry)
	}
	for key, value := range overrides {
		filtered = append(filtered, fmt.Sprintf("%s=%s", key, value))
	}
	return filtered
}

func privateTmpDir(t *testing.T, pattern string) string {
	t.Helper()
	dir, err := os.MkdirTemp(os.TempDir(), pattern)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

func fakeGitBin(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script := filepath.Join(dir, "git")
	body := `#!/bin/sh
if [ "$1" = "-C" ]; then
  shift 2
fi
if [ "$1" = "describe" ] && [ "$2" = "--tags" ] && [ "$3" = "--exact-match" ]; then
  if [ -n "${FAKE_GIT_TAG:-}" ]; then
    printf '%s\n' "$FAKE_GIT_TAG"
    exit 0
  fi
  exit 1
fi
printf 'unexpected git invocation: %s\n' "$*" >&2
exit 99
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func writeExecutable(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func containsWarningText(warnings []string, want string) bool {
	for _, warning := range warnings {
		if strings.Contains(warning, want) {
			return true
		}
	}
	return false
}

func writeFakeRelease(t *testing.T, version string, binary []byte, checksumOverride string) string {
	t.Helper()
	asset := fmt.Sprintf("agentbus_%s_%s.tar.gz", releaseOS(t), releaseArch(t))
	base := t.TempDir()
	dir := filepath.Join(base, "v"+version)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "agentbus"), binary, 0o755); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(dir, asset)
	if out, err := exec.Command("tar", "-czf", archive, "-C", src, "agentbus").CombinedOutput(); err != nil {
		t.Fatalf("tar: %v: %s", err, out)
	}
	sum := checksumOverride
	if sum == "" {
		sum = fileSHA256(t, archive)
	}
	if err := os.WriteFile(filepath.Join(dir, "checksums.txt"), []byte(sum+"  "+asset+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return "file://" + base
}

func releaseOS(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("uname", "-s").Output()
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}

func releaseArch(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("uname", "-m").Output()
	if err != nil {
		t.Fatal(err)
	}
	switch arch := strings.TrimSpace(string(out)); arch {
	case "aarch64":
		return "arm64"
	case "amd64":
		return "x86_64"
	default:
		return arch
	}
}

func TestInstallerInstallsVerifiedReleaseBinaryWithoutGo(t *testing.T) {
	root := repoRoot(t)
	version := readVersion(t, root)
	binary := []byte("#!/bin/sh\necho release-agentbus\n")
	stage := t.TempDir()

	cmd := installerCommand(t, root, "--install", "--target", "tools", "--json", "--install-root", stage)
	cmd.Env = commandEnv(t, map[string]string{
		"PATH":                      "/usr/bin:/bin",
		"AGENTBUS_RELEASE_BASE_URL": writeFakeRelease(t, version, binary, ""),
	})
	stdout, stderr, err := runCommand(cmd)
	if err != nil {
		t.Fatalf("install failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	result := decodeInstallerResult(t, stdout)
	tool := result.Targets["tools"].Files[0]
	got, err := os.ReadFile(tool.Path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, binary) {
		t.Fatalf("installed binary = %q, want release binary", got)
	}
	if tool.SHA256 != fileSHA256(t, tool.Path) {
		t.Fatalf("reported sha256 %s does not match installed file", tool.SHA256)
	}
	if containsWarningText(result.Warnings, "built from source") {
		t.Fatalf("warnings = %#v, want release install", result.Warnings)
	}
}

func TestInstallerRejectsReleaseChecksumMismatch(t *testing.T) {
	root := repoRoot(t)
	version := readVersion(t, root)
	stage := t.TempDir()

	cmd := installerCommand(t, root, "--install", "--target", "tools", "--json", "--install-root", stage)
	cmd.Env = commandEnv(t, map[string]string{
		"PATH":                      "/usr/bin:/bin",
		"AGENTBUS_RELEASE_BASE_URL": writeFakeRelease(t, version, []byte("binary"), strings.Repeat("0", 64)),
	})
	stdout, stderr, err := runCommand(cmd)
	if err == nil {
		t.Fatalf("install succeeded despite checksum mismatch: stdout=%s", stdout)
	}
	if !strings.Contains(stderr, "checksum mismatch") {
		t.Fatalf("stderr = %q, want checksum mismatch", stderr)
	}
	if _, statErr := os.Stat(filepath.Join(stage, ".local", "bin", "agentbus")); !os.IsNotExist(statErr) {
		t.Fatalf("binary installed despite checksum mismatch: %v", statErr)
	}
}

func TestInstallerFallsBackToSourceWhenReleaseMissing(t *testing.T) {
	root := repoRoot(t)
	stage := t.TempDir()

	cmd := installerCommand(t, root, "--install", "--target", "tools", "--json", "--install-root", stage)
	cmd.Env = offlineInstallerEnv(t, map[string]string{
		"AGENTBUS_INSTALL_FROM":     "auto",
		"AGENTBUS_RELEASE_BASE_URL": "file://" + t.TempDir(),
	})
	stdout, stderr, err := runCommand(cmd)
	if err != nil {
		t.Fatalf("install failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	if warnings := decodeInstallerResult(t, stdout).Warnings; !containsWarningText(warnings, "built from source") {
		t.Fatalf("warnings = %#v, want source fallback warning", warnings)
	}
}

func TestInstallerPlanInstallAndUninstallSkillTargets(t *testing.T) {
	root := repoRoot(t)
	version := readVersion(t, root)
	wantSkillBytes, err := os.ReadFile(filepath.Join(root, "skills", "agentbus", "SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		target  string
		relPath string
	}{
		{target: "claude", relPath: filepath.Join(".claude", "skills", "agentbus", "SKILL.md")},
		{target: "codex", relPath: filepath.Join(".codex", "skills", "agentbus", "SKILL.md")},
		{target: "agy", relPath: filepath.Join(".gemini", "config", "skills", "agentbus", "SKILL.md")},
	}

	for _, tc := range tests {
		t.Run(tc.target, func(t *testing.T) {
			stage := t.TempDir()
			canonicalStage, err := filepath.EvalSymlinks(stage)
			if err != nil {
				t.Fatal(err)
			}
			wantPath := filepath.Join(canonicalStage, tc.relPath)
			ignoredCodexHome := t.TempDir()
			env := commandEnv(t, map[string]string{
				"PATH":       "/usr/bin:/bin",
				"CODEX_HOME": ignoredCodexHome,
			})

			planCmd := installerCommand(t, root, "--plan", "--target", tc.target, "--json", "--install-root", stage)
			planCmd.Env = env
			planOut, planErr, err := runCommand(planCmd)
			if err != nil {
				t.Fatalf("plan failed: %v stderr=%s stdout=%s", err, planErr, planOut)
			}
			planResult := decodeInstallerResult(t, planOut)
			if planResult.Operation != "plan" || planResult.Version != version || len(planResult.Targets) != 1 {
				t.Fatalf("plan result = %+v", planResult)
			}
			planFiles := planResult.Targets[tc.target].Files
			if len(planFiles) != 1 || planFiles[0].Path != wantPath || planFiles[0].SHA256 != "" {
				t.Fatalf("plan files = %+v, want path=%q empty sha256", planFiles, wantPath)
			}
			if _, err := os.Stat(wantPath); !os.IsNotExist(err) {
				t.Fatalf("plan wrote %s: stat err=%v", wantPath, err)
			}

			installCmd := installerCommand(t, root, "--install", "--target", tc.target, "--json", "--install-root", stage)
			installCmd.Env = env
			installOut, installErr, err := runCommand(installCmd)
			if err != nil {
				t.Fatalf("install failed: %v stderr=%s stdout=%s", err, installErr, installOut)
			}
			installResult := decodeInstallerResult(t, installOut)
			if installResult.Operation != "install" || installResult.Version != version || len(installResult.Targets) != 1 {
				t.Fatalf("install result = %+v", installResult)
			}
			installFiles := installResult.Targets[tc.target].Files
			if len(installFiles) != 1 || installFiles[0].Path != wantPath || installFiles[0].SHA256 == "" {
				t.Fatalf("install files = %+v, want path=%q non-empty sha256", installFiles, wantPath)
			}
			assertInstalledSkillFile(t, wantPath, wantSkillBytes, installFiles[0].SHA256)

			uninstallCmd := installerCommand(t, root, "--uninstall", "--target", tc.target, "--json", "--install-root", stage)
			uninstallCmd.Env = env
			uninstallOut, uninstallErr, err := runCommand(uninstallCmd)
			if err != nil {
				t.Fatalf("uninstall failed: %v stderr=%s stdout=%s", err, uninstallErr, uninstallOut)
			}
			uninstallResult := decodeInstallerResult(t, uninstallOut)
			if uninstallResult.Operation != "uninstall" || len(uninstallResult.Targets) != 1 {
				t.Fatalf("uninstall result = %+v", uninstallResult)
			}
			if _, err := os.Stat(filepath.Dir(wantPath)); !os.IsNotExist(err) {
				t.Fatalf("skill dir still exists after uninstall: stat err=%v", err)
			}
		})
	}
}

func TestInstallerCodexTargetRespectsCodexHome(t *testing.T) {
	root := repoRoot(t)
	wantSkillBytes, err := os.ReadFile(filepath.Join(root, "skills", "agentbus", "SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	codexHome := filepath.Join(t.TempDir(), "custom-codex")
	wantPath := filepath.Join(codexHome, "skills", "agentbus", "SKILL.md")
	env := commandEnv(t, map[string]string{
		"HOME":       home,
		"CODEX_HOME": codexHome + "/",
		"PATH":       "/usr/bin:/bin",
	})

	planCmd := installerCommand(t, root, "--plan", "--target", "codex", "--json")
	planCmd.Env = env
	planOut, planErr, err := runCommand(planCmd)
	if err != nil {
		t.Fatalf("plan failed: %v stderr=%s stdout=%s", err, planErr, planOut)
	}
	planFiles := decodeInstallerResult(t, planOut).Targets["codex"].Files
	if len(planFiles) != 1 || planFiles[0].Path != wantPath || planFiles[0].SHA256 != "" {
		t.Fatalf("plan files = %+v, want path=%q empty sha256", planFiles, wantPath)
	}

	installCmd := installerCommand(t, root, "--install", "--target", "codex", "--json")
	installCmd.Env = env
	installOut, installErr, err := runCommand(installCmd)
	if err != nil {
		t.Fatalf("install failed: %v stderr=%s stdout=%s", err, installErr, installOut)
	}
	installFiles := decodeInstallerResult(t, installOut).Targets["codex"].Files
	if len(installFiles) != 1 || installFiles[0].Path != wantPath {
		t.Fatalf("install files = %+v, want path=%q", installFiles, wantPath)
	}
	assertInstalledSkillFile(t, wantPath, wantSkillBytes, installFiles[0].SHA256)
	if _, err := os.Stat(filepath.Join(home, ".codex")); !os.IsNotExist(err) {
		t.Fatalf("install touched default HOME/.codex when CODEX_HOME was set: stat err=%v", err)
	}

	uninstallCmd := installerCommand(t, root, "--uninstall", "--target", "codex", "--json")
	uninstallCmd.Env = env
	if stdout, stderr, err := runCommand(uninstallCmd); err != nil {
		t.Fatalf("uninstall failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	if _, err := os.Stat(filepath.Dir(wantPath)); !os.IsNotExist(err) {
		t.Fatalf("skill dir still exists after uninstall: stat err=%v", err)
	}

	badCmd := installerCommand(t, root, "--plan", "--target", "codex", "--json")
	badCmd.Env = commandEnv(t, map[string]string{
		"HOME":       home,
		"CODEX_HOME": "relative/codex",
		"PATH":       "/usr/bin:/bin",
	})
	badOut, badErr, err := runCommand(badCmd)
	if err == nil {
		t.Fatalf("relative CODEX_HOME succeeded unexpectedly: stdout=%s stderr=%s", badOut, badErr)
	}
	if strings.TrimSpace(badOut) != "" {
		t.Fatalf("relative CODEX_HOME wrote stdout: %q", badOut)
	}
	if !strings.Contains(badErr, "CODEX_HOME must be absolute") {
		t.Fatalf("relative CODEX_HOME stderr = %q", badErr)
	}
}

func TestInstallerPlanInstallAndUninstallStagedAll(t *testing.T) {
	root := repoRoot(t)
	version := readVersion(t, root)
	wantSkillBytes, err := os.ReadFile(filepath.Join(root, "skills", "agentbus", "SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}
	binary := []byte("#!/bin/sh\necho release-agentbus\n")
	stage := t.TempDir()
	canonicalStage, err := filepath.EvalSymlinks(stage)
	if err != nil {
		t.Fatal(err)
	}
	env := commandEnv(t, map[string]string{
		"PATH":                      "/usr/bin:/bin",
		"AGENTBUS_RELEASE_BASE_URL": writeFakeRelease(t, version, binary, ""),
	})
	wantPaths := map[string]string{
		"tools":  filepath.Join(canonicalStage, ".local", "bin", "agentbus"),
		"claude": filepath.Join(canonicalStage, ".claude", "skills", "agentbus", "SKILL.md"),
		"codex":  filepath.Join(canonicalStage, ".codex", "skills", "agentbus", "SKILL.md"),
		"agy":    filepath.Join(canonicalStage, ".gemini", "config", "skills", "agentbus", "SKILL.md"),
	}

	planCmd := installerCommand(t, root, "--plan", "--target", "all", "--json", "--install-root", stage)
	planCmd.Env = env
	planOut, planErr, err := runCommand(planCmd)
	if err != nil {
		t.Fatalf("plan failed: %v stderr=%s stdout=%s", err, planErr, planOut)
	}
	planResult := decodeInstallerResult(t, planOut)
	if len(planResult.Targets) != len(wantPaths) {
		t.Fatalf("plan targets = %+v", planResult.Targets)
	}
	for target, wantPath := range wantPaths {
		files := planResult.Targets[target].Files
		if len(files) != 1 || files[0].Path != wantPath || files[0].SHA256 != "" {
			t.Fatalf("plan %s files = %+v, want path=%q empty sha256", target, files, wantPath)
		}
	}

	installCmd := installerCommand(t, root, "--install", "--target", "all", "--json", "--install-root", stage)
	installCmd.Env = env
	installOut, installErr, err := runCommand(installCmd)
	if err != nil {
		t.Fatalf("install failed: %v stderr=%s stdout=%s", err, installErr, installOut)
	}
	installResult := decodeInstallerResult(t, installOut)
	if len(installResult.Targets) != len(wantPaths) {
		t.Fatalf("install targets = %+v", installResult.Targets)
	}
	for target, wantPath := range wantPaths {
		files := installResult.Targets[target].Files
		if len(files) != 1 || files[0].Path != wantPath || files[0].SHA256 == "" {
			t.Fatalf("install %s files = %+v, want path=%q non-empty sha256", target, files, wantPath)
		}
		if target == "tools" {
			gotBin, err := os.ReadFile(wantPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotBin, binary) {
				t.Fatalf("installed binary = %q, want %q", gotBin, binary)
			}
			if got := fileSHA256(t, wantPath); got != files[0].SHA256 {
				t.Fatalf("tools sha256 = %s, want %s", got, files[0].SHA256)
			}
			continue
		}
		assertInstalledSkillFile(t, wantPath, wantSkillBytes, files[0].SHA256)
	}

	uninstallCmd := installerCommand(t, root, "--uninstall", "--target", "all", "--json", "--install-root", stage)
	uninstallCmd.Env = env
	if stdout, stderr, err := runCommand(uninstallCmd); err != nil {
		t.Fatalf("uninstall failed: %v stderr=%s stdout=%s", err, stderr, stdout)
	}
	if _, err := os.Stat(wantPaths["tools"]); !os.IsNotExist(err) {
		t.Fatalf("tools binary still exists after uninstall: stat err=%v", err)
	}
	for _, target := range []string{"claude", "codex", "agy"} {
		if _, err := os.Stat(filepath.Dir(wantPaths[target])); !os.IsNotExist(err) {
			t.Fatalf("%s skill dir still exists after uninstall: stat err=%v", target, err)
		}
	}
}

func assertInstalledSkillFile(t *testing.T, path string, wantBytes []byte, wantSHA string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if gotMode := info.Mode().Perm(); gotMode != 0o644 {
		t.Fatalf("%s mode = %04o, want 0644", path, gotMode)
	}
	gotBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("%s contents differ from skills/agentbus/SKILL.md", path)
	}
	if gotSHA := fileSHA256(t, path); gotSHA != wantSHA {
		t.Fatalf("%s sha256 = %s, want %s", path, gotSHA, wantSHA)
	}
}
