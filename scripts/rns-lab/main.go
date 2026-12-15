// Native end-to-end laboratory. Builds/runs no Python code.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"syscall"
	"time"
)

type runReport struct {
	RunID    string     `json:"run_id"`
	Status   string     `json:"status"`
	Step     string     `json:"step"`
	Error    string     `json:"error,omitempty"`
	Started  time.Time  `json:"started_at"`
	Finished *time.Time `json:"finished_at,omitempty"`
	// Keep the original result fields for existing report readers.
	Runtime        string `json:"runtime"`
	PythonRequired bool   `json:"python_required"`
	RNSNodes       int    `json:"rns_nodes"`
	Clients        int    `json:"clients"`
	Online         bool   `json:"online"`
	Offline        bool   `json:"offline_sender_stopped"`
	FileBytes      int    `json:"file_bytes"`
	Restart        bool   `json:"restart"`
	Groups         bool   `json:"groups"`
}

type laboratory struct {
	ctx         context.Context
	state, root string
	report      runReport
	processes   []*process
	starts      map[string]int
}

type process struct {
	ctx           context.Context
	cmd           *exec.Cmd
	in            io.WriteCloser
	replies       chan map[string]any
	done          chan struct{}
	exit          error
	name, logPath string
	sequence      uint64
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// The latest report is readable even when the process is killed mid-step.
func writeReport(dir string, raw []byte) error {
	f, err := os.CreateTemp(dir, ".report-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), filepath.Join(dir, "report.json"))
}

func (l *laboratory) publish(first bool) error {
	raw, err := json.MarshalIndent(l.report, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if err := writeReport(l.root, raw); err != nil {
		return err
	}

	// Two overlapping runs each own their reports. Only the latest run
	// may replace the state-level pointer to current results.
	lock, err := os.OpenFile(filepath.Join(l.state, ".report.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	if !first {
		current, err := os.ReadFile(filepath.Join(l.state, "report.json"))
		if err != nil {
			return err
		}
		var prior runReport
		if err := json.Unmarshal(current, &prior); err != nil {
			return err
		}
		if prior.RunID != l.report.RunID {
			return nil
		}
	}
	return writeReport(l.state, raw)
}

func newLab(ctx context.Context, state string) (*laboratory, error) {
	var err error
	if state == "" {
		state, err = os.MkdirTemp("", "huginn-go-rns-lab-")
		if err != nil {
			return nil, err
		}
	}
	state, err = filepath.Abs(state)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(state, 0700); err != nil {
		return nil, err
	}
	root, err := os.MkdirTemp(state, "run-")
	if err != nil {
		return nil, err
	}
	l := &laboratory{ctx: ctx, state: state, root: root, starts: make(map[string]int)}
	l.report = runReport{RunID: filepath.Base(root), Status: "running", Step: "initialization", Started: time.Now().UTC(), Runtime: "Go", RNSNodes: 3, Clients: 3}
	return l, l.publish(true)
}

func (l *laboratory) execute(scenario func()) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%v", v)
		}
		for i := len(l.processes) - 1; i >= 0; i-- {
			l.processes[i].stop()
		}
		now := time.Now().UTC()
		l.report.Finished = &now
		switch {
		case l.ctx.Err() != nil:
			err = l.ctx.Err()
			l.report.Status = "interrupted"
		case err != nil:
			l.report.Status = "failed"
		default:
			l.report.Status = "passed"
			l.report.Step = "complete"
		}
		if err != nil {
			l.report.Error = err.Error()
		}
		err = errors.Join(err, l.publish(false))
	}()
	scenario()
	return nil
}

func (l *laboratory) step(label string) {
	must(l.ctx.Err())
	l.report.Step = label
	must(l.publish(false))
}

func (l *laboratory) pause(d time.Duration) {
	select {
	case <-l.ctx.Done():
		panic(l.ctx.Err())
	case <-time.After(d):
	}
}

func (l *laboratory) wait(label string, fn func() bool) {
	l.step(label)
	deadline := time.Now().Add(150 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range l.processes {
			if p.cmd != nil {
				select {
				case <-p.done:
					panic(fmt.Sprintf("%s exited: %v", p.name, p.exit))
				default:
				}
			}
		}
		if fn() {
			fmt.Println("PASS", label)
			return
		}
		l.pause(500 * time.Millisecond)
	}
	panic("timeout waiting for " + label)
}

// Reserve all ports together so the OS cannot return one twice.
func freePorts() []string {
	var ports []string
	for range 3 {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		must(err)
		defer listener.Close()
		ports = append(ports, fmt.Sprint(listener.Addr().(*net.TCPAddr).Port))
	}
	return ports
}

func (l *laboratory) config(name, listen, connect string, transport bool) string {
	dir := filepath.Join(l.root, name)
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

func (l *laboratory) start(name, binary string, args, env []string, client bool) *process {
	l.step("start " + name)
	l.starts[name]++
	logName := name + ".log"
	if n := l.starts[name]; n > 1 {
		logName = fmt.Sprintf("%s-%d.log", name, n)
	}
	logPath := filepath.Join(l.root, logName)
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	must(err)
	defer log.Close()
	cmd := exec.Command(binary, args...)
	// Never inherit a workstation's database driver or alternate directories.
	cmd.Env = append(os.Environ(), "HOME="+filepath.Join(l.root, name), "MUNINN_TRANSPORT=rns", "MUNINN_STORE_DRIVER=sqlite", "MUNINN_PURGE_INTERVAL=1h", "MUNINN_ADDR=", "MUNINN_SERVERS=")
	cmd.Env = append(cmd.Env, env...)
	cmd.Dir = l.root
	cmd.Stderr = log
	p := &process{ctx: l.ctx, cmd: cmd, name: name, logPath: logPath, replies: make(chan map[string]any, 64), done: make(chan struct{})}
	var out io.ReadCloser
	if client {
		out, err = cmd.StdoutPipe()
		must(err)
		p.in, err = cmd.StdinPipe()
		must(err)
	} else {
		cmd.Stdout = log
	}
	must(cmd.Start())
	l.processes = append(l.processes, p)
	go func() {
		if out != nil {
			// Command replies may contain keys or history. Keep them out of the logs.
			scanner := bufio.NewScanner(out)
			scanner.Buffer(make([]byte, 4096), 8<<20)
			for scanner.Scan() {
				var reply map[string]any
				if json.Unmarshal(scanner.Bytes(), &reply) == nil && reply["id"] != nil {
					select {
					case p.replies <- reply:
					case <-p.ctx.Done():
					}
				}
			}
			if scanner.Err() != nil {
				_ = cmd.Process.Kill()
			}
		}
		p.exit = cmd.Wait()
		close(p.done)
	}()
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
	case <-p.ctx.Done():
		_ = p.cmd.Process.Kill()
		<-p.done
	case <-time.After(40 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
	p.cmd = nil
}

func (p *process) call(op string, values map[string]any) any {
	must(p.ctx.Err())
	if values == nil {
		values = map[string]any{}
	}
	p.sequence++
	id := fmt.Sprint(p.sequence)
	values["id"] = id
	values["op"] = op
	must(json.NewEncoder(p.in).Encode(values))
	timer := time.NewTimer(45 * time.Second)
	defer timer.Stop()
	for {
		select {
		case reply := <-p.replies:
			if reply["id"] == id {
				if _, ok := reply["error"]; ok {
					panic(p.name + " " + op + " failed")
				}
				return reply["result"]
			}
		case <-p.ctx.Done():
			panic(p.ctx.Err())
		case <-p.done:
			panic(fmt.Sprintf("%s exited: %v", p.name, p.exit))
		case <-timer.C:
			panic("command timed out: " + p.name + " " + op)
		}
	}
}

func (p *process) history(key string) []any {
	result := p.call("history", map[string]any{"to": key})
	if result == nil {
		return nil
	}
	return result.([]any)
}

func findMessage(history []any, id string) map[string]any {
	if id == "" {
		return nil
	}
	for _, item := range history {
		message, _ := item.(map[string]any)
		if message["msg_id"] == id {
			return message
		}
	}
	return nil
}

func (p *process) send(key, text string, files ...string) string {
	result := p.call("send", map[string]any{"to": key, "text": text, "files": files}).(map[string]any)
	id, _ := result["message_id"].(string)
	if id == "" || result["status"] != "queued" {
		panic("send did not return a queued message ID")
	}
	return id
}

func (p *process) contains(key, id, text string) bool {
	return findMessage(p.history(key), id)["text"] == text
}

var addressPattern = regexp.MustCompile(`Muninn native RNS listening on (rns://[a-f0-9]{32})\b`)

func (l *laboratory) address(p *process) string {
	var address string
	l.wait("Muninn "+p.name+" RNS ready", func() bool {
		raw, err := os.ReadFile(p.logPath)
		must(err)
		match := addressPattern.FindSubmatch(raw)
		if match == nil {
			return false
		}
		address = string(match[1])
		return true
	})
	return address
}

func (l *laboratory) run(server, core string) {
	if server == "" || core == "" {
		panic("--muninn and --core binaries required")
	}
	var err error
	server, err = filepath.Abs(server)
	must(err)
	core, err = filepath.Abs(core)
	must(err)
	l.step("configure isolated RNS network")
	ports := freePorts()
	cCfg := l.config("c", ports[2], "", true)
	bCfg := l.config("b", ports[1], ports[2], true)
	aCfg := l.config("a", ports[0], ports[1], true)
	startServer := func(name, cfg string) *process {
		return l.start(name, server, nil, []string{"MUNINN_RNS_CONFIG=" + cfg, "MUNINN_STORE_DSN=" + filepath.Join(l.root, name, "muninn.db")}, false)
	}
	c := startServer("c", cCfg)
	b := startServer("b", bCfg)
	a := startServer("a", aCfg)
	l.address(c)
	l.address(b)
	address := l.address(a)
	configs := map[string]string{"alice": l.config("alice", "", ports[0], false), "bob": l.config("bob", "", ports[2], false), "carol": l.config("carol", "", ports[2], false)}
	startClient := func(name string) *process {
		return l.start(name, core, []string{"--username", name, "--db", filepath.Join(l.root, name, "core.db"), "--muninn", address, "--rns-config", configs[name], "--stdio", "--peer-flag", "thick"}, nil, true)
	}
	alice, bob, carol := startClient("alice"), startClient("bob"), startClient("carol")
	for _, client := range []*process{alice, bob, carol} {
		l.wait(client.name+" registered over RNS", func() bool { return client.call("info", nil).(map[string]any)["connected"] == true })
	}
	l.step("read account identities")
	aliceKey := alice.call("info", nil).(map[string]any)["key"].(string)
	bobKey := bob.call("info", nil).(map[string]any)["key"].(string)
	l.step("send online message")
	onlineID := alice.send(bobKey, "native Go online")
	l.wait("online message", func() bool { return bob.contains(aliceKey, onlineID, "native Go online") })
	l.report.Online = true
	l.wait("resolved contact saved locally", func() bool {
		peers, _ := alice.call("peers", map[string]any{"text": bobKey}).([]any)
		return len(peers) == 1
	})
	l.step("send attachment")
	sample := make([]byte, 128<<10)
	_, err = rand.Read(sample)
	must(err)
	file := filepath.Join(l.root, "sample.bin")
	must(os.WriteFile(file, sample, 0600))
	fileID := alice.send(bobKey, "native Go file", file)
	l.wait("128 KiB attachment", func() bool {
		msg := findMessage(bob.history(aliceKey), fileID)
		if msg["text"] != "native Go file" {
			return false
		}
		files, _ := msg["files"].([]any)
		for _, f := range files {
			path, _ := f.(map[string]any)["file_path"].(string)
			raw, err := os.ReadFile(path)
			if err == nil && bytes.Equal(raw, sample) {
				return true
			}
		}
		return false
	})
	l.report.FileBytes = len(sample)
	l.step("send with recipient offline")
	bob.stop()
	offlineID := alice.send(bobKey, "native Go offline")
	if !alice.contains(bobKey, offlineID, "native Go offline") {
		panic("accepted offline message missing from sender history")
	}
	l.wait("storage peer has encrypted chunks", func() bool {
		return carol.call("chunk-count", map[string]any{"group": offlineID}).(float64) > 0
	})
	l.step("stop sender after placement")
	l.pause(3 * time.Second)
	alice.stop()
	bob = startClient("bob")
	l.wait("offline receipt with sender stopped", func() bool {
		return bob.contains(aliceKey, offlineID, "native Go offline")
	})
	l.report.Offline = true
	l.step("restart Muninn")
	a.stop()
	a = startServer("a", aCfg)
	if l.address(a) != address {
		panic("Muninn identity changed on restart")
	}
	l.wait("Muninn recovery", func() bool { return bob.call("info", nil).(map[string]any)["connected"] == true })
	alice = startClient("alice")
	l.step("send after restart")
	replyID := bob.send(aliceKey, "native Go after restart")
	l.wait("reply after server and client restart", func() bool { return alice.contains(bobKey, replyID, "native Go after restart") })
	l.report.Restart = true
	l.step("create group")
	group := alice.call("group-create", map[string]any{"text": "Go RNS group"}).(map[string]any)
	uid := group["uid"].(string)
	l.step("invite group member")
	invitation := alice.call("group-invite", map[string]any{"group": uid, "to": bobKey}).(map[string]any)
	inviteID, _ := invitation["message_id"].(string)
	if uid == "" || inviteID == "" || invitation["status"] != "ok" {
		panic("missing group or invitation ID")
	}
	l.wait("group invitation", func() bool {
		groups, _ := bob.call("groups", nil).([]any)
		for _, g := range groups {
			if g.(map[string]any)["uid"] == uid {
				return findMessage(bob.history(aliceKey), inviteID) != nil
			}
		}
		return false
	})
	l.step("send group message")
	groupID := alice.send(uid, "native Go group message")
	l.wait("group delivery", func() bool { return bob.contains(uid, groupID, "native Go group message") })
	l.report.Groups = true
}

func main() {
	var server, core, dir string
	flag.StringVar(&server, "muninn", "", "native Muninn binary")
	flag.StringVar(&core, "core", "", "native Huginn core binary")
	flag.StringVar(&dir, "state", "", "parent directory for independent laboratory runs")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	lab, err := newLab(ctx, dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("LAB", lab.root)
	err = lab.execute(func() { lab.run(server, core) })
	raw, _ := json.MarshalIndent(lab.report, "", "  ")
	fmt.Println(string(raw))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
