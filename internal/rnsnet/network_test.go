package rnsnet

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseAddress(t *testing.T) {
	good := "0123456789abcdef0123456789abcdef"
	for _, raw := range []string{good, "rns://" + strings.ToUpper(good)} {
		got, err := ParseAddress(raw)
		if err != nil || got != good {
			t.Fatalf("%q: %s %v", raw, got, err)
		}
	}
	for _, raw := range []string{"", "http://" + good, good + "/", "rns://localhost", good[:30]} {
		if _, err := ParseAddress(raw); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
}

// Separate OS processes are intentional: the upstream embedded stack has
// process-global registries. A real network also catches reverse-Link mistakes.
func TestRNSNativeRoundTrip(t *testing.T) {
	if os.Getenv("RNS_INTEGRATION") != "1" {
		t.Skip("set RNS_INTEGRATION=1 for local TCP integration")
	}
	root := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)
	listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	start := func(role, target string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRNSProcess$")
		cmd.Env = append(os.Environ(), "RNS_HELPER="+role, "RNS_ROOT="+root, "RNS_PORT="+port, "RNS_TARGET="+target)
		return cmd
	}
	server := start("server", "")
	var serverLog bytes.Buffer
	server.Stdout = &serverLog
	server.Stderr = &serverLog
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		server.Process.Kill()
		server.Wait()
		if t.Failed() {
			t.Log(serverLog.String())
		}
	}()
	var addr []byte
	for len(addr) == 0 {
		addr, _ = os.ReadFile(filepath.Join(root, "address"))
		select {
		case <-ctx.Done():
			t.Fatal("server startup timeout")
		case <-time.After(100 * time.Millisecond):
		}
	}
	if out, err := start("client", string(addr)).CombinedOutput(); err != nil {
		t.Fatalf("client: %v\n%s", err, out)
	}
}

func TestRNSProcess(t *testing.T) {
	role := os.Getenv("RNS_HELPER")
	if role == "" {
		t.Skip("subprocess helper")
	}
	dir := filepath.Join(os.Getenv("RNS_ROOT"), role)
	os.MkdirAll(dir, 0700)
	iface := "type = TCPClientInterface\n enabled = Yes\n target_host = 127.0.0.1\n target_port = " + os.Getenv("RNS_PORT")
	if role == "server" {
		iface = "type = TCPServerInterface\n enabled = Yes\n listen_ip = 127.0.0.1\n listen_port = " + os.Getenv("RNS_PORT")
	}
	config := filepath.Join(dir, "config")
	// This fixture verifies RPC and restart, not proof-of-work throughput.
	// Production stamp costs can delay the client's announce beyond the reverse
	// request deadline under -race, leaving the server without a return path.
	stamps := "[stamps]\n destination_cost = 8\n destination_value = 8\n pr_cost = 4\n pr_value = 4\n lr_cost = 4\n"
	if err := os.WriteFile(config, []byte("[reticulum]\n share_instance = No\n enable_transport = No\n"+stamps+"[interfaces]\n [[Test]]\n "+iface+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	n, err := New(config, filepath.Join(dir, "identity"), PeerService)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err := n.Handle("/echo", func(peer string, data []byte) ([]byte, error) {
		if _, err := ParseAddress(peer); err != nil {
			return nil, err
		}
		return data, nil
	}); err != nil {
		t.Fatal(err)
	}
	if role == "server" {
		if err := n.Handle("/notify", func(peer string, data []byte) ([]byte, error) {
			if !n.Notify(peer, []byte("muninn/inbox/v1")) {
				return nil, fmt.Errorf("no existing link")
			}
			return []byte("ok"), nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := n.Handle("/reverse", func(peer string, data []byte) ([]byte, error) {
			return n.Call(context.Background(), peer, "/echo", data)
		}); err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(os.Getenv("RNS_ROOT"), "address"), []byte(n.Address()), 0600)
		<-time.After(140 * time.Second)
		return
	}
	payload := make([]byte, 128<<10)
	rand.Read(payload)
	target := os.Getenv("RNS_TARGET")
	for _, path := range []string{"/echo", "/reverse", "/echo"} {
		var got []byte
		for attempt := 0; attempt < 3; attempt++ {
			got, err = n.Call(context.Background(), target, path, payload)
			if err == nil {
				break
			}
		}
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("%s payload mismatch", path)
		}
	}
	notifications := make(chan string, 1)
	n.OnNotification(func(address string, data []byte) {
		if address == target {
			notifications <- string(data)
		}
	})
	if _, err := n.Call(context.Background(), target, "/notify", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case hint := <-notifications:
		if hint != "muninn/inbox/v1" {
			t.Fatalf("wrong hint: %s", hint)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing push on existing link")
	}
	old := n.Address()
	n.Close()
	restarted, err := New(config, filepath.Join(dir, "identity"), PeerService)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if restarted.Address() != old {
		t.Fatal("identity changed on restart")
	}
	got, err := restarted.Call(context.Background(), target, "/echo", payload)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("RPC after restart: %v, payload bytes=%d", err, len(got))
	}
}

func TestExplicitConfigNeverCreatesState(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "typo", "config")
	identity := filepath.Join(root, "keys", "id")
	for _, test := range []struct {
		path    string
		missing bool
	}{
		{path, true}, {root, false}, {"   ", false},
	} {
		n, err := New(test.path, identity, PeerService)
		if n != nil {
			n.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "RNS") {
			t.Fatalf("invalid path %q: %v", test.path, err)
		}
		if test.missing && (!errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), test.path)) {
			t.Fatal(err)
		}
		if activeInstance.Load() {
			t.Fatal("failed start claimed process instance")
		}
	}
	for _, dir := range []string{"typo", "keys"} {
		if _, err := os.Stat(filepath.Join(root, dir)); !os.IsNotExist(err) {
			t.Fatalf("unexpected %s after failure: %v", dir, err)
		}
	}
}

func TestDefaultConfigOnlyInitializesOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "config")
	if err := InitDefaultConfig(path); err != nil {
		t.Fatal(err)
	}
	cfg, err := readConfig(path)
	if err != nil || hasEnabledInterface(cfg) {
		t.Fatalf("default must be isolated: %v", err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0077 != 0 {
		t.Fatal("configuration is not private", err)
	}
	for _, enabled := range []string{"No", "Yes"} {
		want := "[interfaces]\n [[Local]]\n type = TCPClientInterface\n enabled = " + enabled + "\n target_host = 127.0.0.1\n target_port = 4242\n"
		if err := os.WriteFile(path, []byte(want), 0600); err != nil {
			t.Fatal(err)
		}
		if err := InitDefaultConfig(path); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Fatal("existing file changed", err)
		}
		if cfg, err := readConfig(path); err != nil || hasEnabledInterface(cfg) != (enabled == "Yes") {
			t.Fatalf("enabled=%s: %v", enabled, err)
		}
	}
}

func TestDefaultConfigDoesNotFollowDanglingSymlink(t *testing.T) {
	dir := t.TempDir()
	path, target := filepath.Join(dir, "config"), filepath.Join(dir, "missing")
	if err := os.Symlink(target, path); err != nil {
		t.Skip(err)
	}
	if err := InitDefaultConfig(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatal("created symlink target")
	}
}
