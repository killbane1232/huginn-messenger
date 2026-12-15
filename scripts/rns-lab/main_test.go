package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func readReport(t *testing.T, dir string) runReport {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got runReport
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestStateDirectoryIsolatesReruns(t *testing.T) {
	state := t.TempDir()
	legacy := filepath.Join(state, "a", "muninn.db")
	if err := os.MkdirAll(filepath.Dir(legacy), 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{legacy, filepath.Join(state, "a.log")} {
		if err := os.WriteFile(path, []byte("existing"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	first, err := newLab(t.Context(), state)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.execute(func() {
		first.step("sample")
		first.report.Online = true
		first.report.Groups = true
		first.report.FileBytes = 128 << 10
	}); err != nil {
		t.Fatal(err)
	}
	passed := readReport(t, state)
	if passed.Status != "passed" || !passed.Groups || !passed.Online || passed.FileBytes != 128<<10 {
		t.Fatal("missing successful report")
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	second, err := newLab(ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	if second.root == first.root || readReport(t, state).Status != "running" {
		t.Fatal("previous success is visible during a new run")
	}
	err = second.execute(func() {
		second.wait("offline receipt", func() bool { cancel(); return false })
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interruption, got %v", err)
	}
	stopped := readReport(t, state)
	if stopped.Status != "interrupted" || stopped.Step != "offline receipt" || stopped.Error == "" || stopped.Groups || stopped.Online || stopped.RunID == passed.RunID || stopped.Finished == nil {
		t.Fatal("interruption reused an earlier result or lost its failure step")
	}
	if readReport(t, first.root).Status != "passed" || readReport(t, second.root).Status != "interrupted" {
		t.Fatal("per-run report replaced")
	}
	for _, path := range []string{legacy, filepath.Join(state, "a.log")} {
		if raw, err := os.ReadFile(path); err != nil || string(raw) != "existing" {
			t.Fatal("legacy state changed")
		}
	}
}

func TestFailedStartupAndOverlappingRuns(t *testing.T) {
	state := t.TempDir()
	first, err := newLab(t.Context(), state)
	if err != nil {
		t.Fatal(err)
	}
	last, err := newLab(t.Context(), state)
	if err != nil {
		t.Fatal(err)
	}
	err = last.execute(func() { last.start("alice", filepath.Join(state, "missing-binary"), nil, nil, true) })
	if err == nil {
		t.Fatal("missing executable accepted")
	}
	if err := first.execute(func() { first.step("late completion") }); err != nil {
		t.Fatal(err)
	}
	current := readReport(t, state)
	if current.Status != "failed" || current.Step != "start alice" || current.RunID != last.report.RunID || current.Error == "" {
		t.Fatal("older run obscured the failed startup")
	}
	if readReport(t, first.root).Status != "passed" {
		t.Fatal("older run lost its own report")
	}
}

func TestMessageIdentityAndServerLogIsolation(t *testing.T) {
	previous := map[string]any{"msg_id": "old", "text": "native Go online"}
	current := map[string]any{"msg_id": "current", "text": "native Go online"}
	if findMessage([]any{previous}, "current") != nil || findMessage([]any{current}, "") != nil {
		t.Fatal("a previous result matched by text")
	}
	if findMessage([]any{previous, current}, "current")["msg_id"] != "current" {
		t.Fatal("current ID not found")
	}
	l, err := newLab(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const stale = "rns://00000000000000000000000000000000"
	const active = "rns://11111111111111111111111111111111"
	for path, line := range map[string]string{
		"a.log":   "Muninn native RNS listening on " + stale,
		"a-2.log": "unrelated address " + stale + "\nMuninn native RNS listening on " + active,
	} {
		if err := os.WriteFile(filepath.Join(l.root, path), []byte(line), 0600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	l.ctx = ctx
	if got := l.address(&process{name: "a", logPath: filepath.Join(l.root, "a-2.log")}); got != active {
		t.Fatal("read an address from an old log or a different diagnostic")
	}
}
