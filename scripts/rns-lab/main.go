// Native end-to-end laboratory. Builds/runs no Python code.
package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"time"
)

type process struct {
	cmd     *exec.Cmd
	in      io.WriteCloser
	replies chan map[string]any
	done    chan error
	name    string
}

var processes []*process
var root string

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func wait(label string, fn func() bool) {
	deadline := time.Now().Add(150 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			fmt.Println("PASS", label)
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	panic("timeout: " + label + "; logs in " + root)
}
func freePort() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	p := fmt.Sprint(l.Addr().(*net.TCPAddr).Port)
	must(l.Close())
	return p
}
func config(name, listen, connect string, transport bool) string {
	dir := filepath.Join(root, name)
	must(os.MkdirAll(dir, 0700))
	cfg := "[reticulum]\n  share_instance = No\n  enable_transport = " + fmt.Sprint(transport) + "\n[interfaces]\n"
	if listen != "" {
		cfg += "  [[Inbound]]\n    type = TCPServerInterface\n    enabled = Yes\n    listen_ip = 127.0.0.1\n    listen_port = " + listen + "\n"
	}
	if connect != "" {
		cfg += "  [[Outbound]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = " + connect + "\n"
	}
	path := filepath.Join(dir, "config")
	must(os.WriteFile(path, []byte(cfg), 0600))
	return path
}
func start(name, binary string, args, env []string, client bool) *process {
	log, err := os.OpenFile(filepath.Join(root, name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	must(err)
	cmd := exec.Command(binary, args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Dir = root
	cmd.Stderr = log
	p := &process{cmd: cmd, name: name, replies: make(chan map[string]any, 64), done: make(chan error, 1)}
	if client {
		out, err := cmd.StdoutPipe()
		must(err)
		p.in, err = cmd.StdinPipe()
		must(err)
		go func() {
			scanner := bufio.NewScanner(out)
			scanner.Buffer(make([]byte, 4096), 8<<20)
			for scanner.Scan() {
				line := scanner.Bytes()
				_, _ = log.Write(append(append([]byte(nil), line...), '\n'))
				var reply map[string]any
				if json.Unmarshal(line, &reply) == nil && reply["id"] != nil {
					p.replies <- reply
				}
			}
		}()
	} else {
		cmd.Stdout = log
	}
	must(cmd.Start())
	processes = append(processes, p)
	go func() { p.done <- cmd.Wait(); _ = log.Close() }()
	return p
}
func (p *process) stop() {
	if p.cmd == nil {
		return
	}
	if p.in != nil {
		_ = p.in.Close()
	} else {
		_ = p.cmd.Process.Signal(os.Interrupt)
	}
	select {
	case <-p.done:
	case <-time.After(40 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
	p.cmd = nil
}
func (p *process) call(op string, values map[string]any) any {
	if values == nil {
		values = map[string]any{}
	}
	id := fmt.Sprint(time.Now().UnixNano())
	values["id"] = id
	values["op"] = op
	must(json.NewEncoder(p.in).Encode(values))
	timer := time.NewTimer(45 * time.Second)
	defer timer.Stop()
	for {
		select {
		case reply := <-p.replies:
			if reply["id"] == id {
				if err, ok := reply["error"]; ok {
					panic(fmt.Sprint(err))
				}
				return reply["result"]
			}
		case err := <-p.done:
			p.cmd = nil
			panic(fmt.Sprintf("%s exited: %v", p.name, err))
		case <-timer.C:
			panic("command timed out: " + p.name + " " + op)
		}
	}
}
func history(p *process, key string) []any {
	result := p.call("history", map[string]any{"to": key})
	if result == nil {
		return nil
	}
	return result.([]any)
}
func contains(p *process, key, text string) bool {
	for _, item := range history(p, key) {
		if item.(map[string]any)["text"] == text {
			return true
		}
	}
	return false
}

func main() {
	var server, core, dir string
	flag.StringVar(&server, "muninn", "", "native Muninn binary")
	flag.StringVar(&core, "core", "", "native Huginn core binary")
	flag.StringVar(&dir, "state", "", "laboratory directory")
	flag.Parse()
	if server == "" || core == "" {
		panic("--muninn and --core binaries required")
	}
	server, _ = filepath.Abs(server)
	core, _ = filepath.Abs(core)
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "huginn-go-rns-lab-")
		must(err)
	}
	root, _ = filepath.Abs(dir)
	must(os.MkdirAll(root, 0700))
	fmt.Println("LAB", root)
	defer func() {
		for i := len(processes) - 1; i >= 0; i-- {
			processes[i].stop()
		}
	}()
	ports := []string{freePort(), freePort(), freePort()}
	cCfg := config("c", ports[2], "", true)
	bCfg := config("b", ports[1], ports[2], true)
	aCfg := config("a", ports[0], ports[1], true)
	startServer := func(name, cfg string) *process {
		return start(name, server, nil, []string{"MUNINN_RNS_CONFIG=" + cfg, "MUNINN_STORE_DSN=" + filepath.Join(root, name, "muninn.db")}, false)
	}
	startServer("c", cCfg)
	startServer("b", bCfg)
	a := startServer("a", aCfg)
	var address string
	wait("Muninn RNS ready", func() bool {
		raw, _ := os.ReadFile(filepath.Join(root, "a.log"))
		address = regexp.MustCompile(`rns://[a-f0-9]{32}`).FindString(string(raw))
		return address != ""
	})
	configs := map[string]string{"alice": config("alice", "", ports[0], false), "bob": config("bob", "", ports[2], false), "carol": config("carol", "", ports[2], false)}
	startClient := func(name string) *process {
		p := start(name, core, []string{"--username", name, "--db", filepath.Join(root, name, "core.db"), "--muninn", address, "--rns-config", configs[name], "--stdio", "--peer-flag", "thick"}, nil, true)
		return p
	}
	alice, bob, carol := startClient("alice"), startClient("bob"), startClient("carol")
	aliceKey := alice.call("info", nil).(map[string]any)["key"].(string)
	bobKey := bob.call("info", nil).(map[string]any)["key"].(string)
	// The contact list is local. Resolve Bob by his shared key only after
	// all participants have registered with the common RNS directory.
	for _, client := range []*process{alice, bob, carol} {
		wait(client.name+" registered over RNS", func() bool {
			return client.call("info", nil).(map[string]any)["connected"] == true
		})
	}
	alice.call("send", map[string]any{"to": bobKey, "text": "native Go online"})
	wait("online message", func() bool { return contains(bob, aliceKey, "native Go online") })
	wait("resolved contact saved locally", func() bool {
		peers, _ := alice.call("peers", map[string]any{"text": bobKey}).([]any)
		return len(peers) == 1
	})
	sample := make([]byte, 128<<10)
	_, err := rand.Read(sample)
	must(err)
	file := filepath.Join(root, "sample.bin")
	must(os.WriteFile(file, sample, 0600))
	alice.call("send", map[string]any{"to": bobKey, "text": "native Go file", "files": []string{file}})
	wait("128 KiB attachment", func() bool {
		for _, msg := range history(bob, aliceKey) {
			m := msg.(map[string]any)
			if m["text"] != "native Go file" {
				continue
			}
			files, _ := m["files"].([]any)
			for _, f := range files {
				path, _ := f.(map[string]any)["file_path"].(string)
				raw, _ := os.ReadFile(path)
				if bytes.Equal(raw, sample) {
					return true
				}
			}
		}
		return false
	})
	// Warm contacts before disconnect; sender and recipient keep the original
	// Go application's identity/history/outbox, not the previous Python schema.
	bob.stop()
	alice.call("send", map[string]any{"to": bobKey, "text": "native Go offline"})
	var offlineID string
	for _, msg := range history(alice, bobKey) {
		m := msg.(map[string]any)
		if m["text"] == "native Go offline" {
			offlineID = m["msg_id"].(string)
		}
	}
	if offlineID == "" {
		panic("accepted offline message missing from sender history")
	}
	wait("storage peer has encrypted chunks", func() bool {
		return carol.call("chunk-count", map[string]any{"group": offlineID}).(float64) > 0
	})
	// Give confirmed placement/metadata a chance to finish before killing sender.
	time.Sleep(3 * time.Second)
	alice.stop()
	bob = startClient("bob")
	wait("offline receipt with sender stopped", func() bool { return contains(bob, aliceKey, "native Go offline") })
	a.stop()
	a = startServer("a", aCfg)
	_ = a
	wait("Muninn recovery", func() bool { return bob.call("info", nil).(map[string]any)["connected"] == true })
	alice = startClient("alice")
	bob.call("send", map[string]any{"to": aliceKey, "text": "native Go after restart"})
	wait("reply after server and client restart", func() bool { return contains(alice, bobKey, "native Go after restart") })
	group := alice.call("group-create", map[string]any{"text": "Go RNS group"}).(map[string]any)
	uid := group["uid"].(string)
	groupKey := uid
	alice.call("group-invite", map[string]any{"group": uid, "to": bobKey})
	wait("group invitation", func() bool {
		groups, _ := bob.call("groups", nil).([]any)
		for _, g := range groups {
			if g.(map[string]any)["uid"] == uid {
				return true
			}
		}
		return false
	})
	alice.call("send", map[string]any{"to": groupKey, "text": "native Go group message"})
	wait("group delivery", func() bool { return contains(bob, groupKey, "native Go group message") })
	_ = carol
	report := map[string]any{"runtime": "Go", "python_required": false, "rns_nodes": 3, "clients": 3, "online": true, "offline_sender_stopped": true, "file_bytes": len(sample), "restart": true, "groups": true}
	raw, _ := json.MarshalIndent(report, "", "  ")
	must(os.WriteFile(filepath.Join(root, "report.json"), raw, 0600))
	fmt.Println(string(raw))
}
