package messenger

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func attachmentFixture(t *testing.T, m *Messenger, chat, body string) (FileMeta, []store.PendingChunk) {
	t.Helper()
	input := filepath.Join(t.TempDir(), "notes.txt")
	if err := os.WriteFile(input, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	f, cc, err := m.prepareFileChunks(input, time.Now(), 600)
	if err != nil {
		t.Fatal(err)
	}
	f.FilePath = ""
	saveDownloadTestMessage(t, m.store, ChatMessage{AuthorKey: m.Key, From: m.Username, ChatID: chat, MsgID: "m-" + f.FileID, Files: []FileMeta{*f}, Timestamp: time.Now()}, chat)
	return *f, cc
}

func cacheAttachment(t *testing.T, m *Messenger, chunks []store.PendingChunk) {
	t.Helper()
	for _, c := range chunks {
		if err := m.store.StoreChunk(c.FileID, c.ChunkIndex, c.Data, 600); err != nil {
			t.Fatal(err)
		}
	}
}

func checkBody(t *testing.T, path, expected string) {
	t.Helper()
	if data, err := os.ReadFile(path); err != nil || string(data) != expected {
		t.Fatalf("expected %q in %s, got %q (%v)", expected, path, data, err)
	}
}

func TestIndependentDownloadsSurviveRestartAndProtectOriginal(t *testing.T) {
	m := savedTestMessenger(t, "")
	original := filepath.Join(m.DownloadsDir(), "notes.txt")
	if err := os.WriteFile(original, []byte("first"), 0600); err != nil {
		t.Fatal(err)
	}
	bodies := map[string]string{}
	ids := []string{}
	for i, body := range []string{"first", "second", "", "second"} {
		f, cc := attachmentFixture(t, m, "chat", body)
		if i != 0 {
			cacheAttachment(t, m, cc)
		}
		m.queueAttachment(f, m.Key, "")
		m.checkPendingFileDownloads()
		bodies[f.FileID] = body
		ids = append(ids, f.FileID)
	}
	if err := m.store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := store.New(m.appConfig.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	m.store = db
	m.resumeFileDownloads()
	if len(m.pendingFileDownloads) != 0 {
		t.Fatal("requeued completed downloads")
	}
	seen := map[string]bool{original: true}
	for _, message := range m.GetMessages("chat") {
		f := message.Files[0]
		if seen[f.FilePath] || f.Filename != "notes.txt" {
			t.Fatalf("wrong name or reused file: %+v", f)
		}
		checkBody(t, f.FilePath, bodies[f.FileID])
		seen[f.FilePath] = true
	}
	if len(seen) != 5 {
		t.Fatal("lost file on restart")
	}
	if err = m.DeletePersonalDownloads(ids); err != nil {
		t.Fatal(err)
	}
	checkBody(t, original, "first")
}

func TestDownloadReplacementAndForwardedOriginalAreProtected(t *testing.T) {
	for _, op := range []string{"replace", "symlink", "edit", "forward"} {
		t.Run(op, func(t *testing.T) {
			m := savedTestMessenger(t, "")
			f, cc := attachmentFixture(t, m, "chat", "user")
			f.Filename = "../some/path\\notes.txt"
			cacheAttachment(t, m, cc)
			m.processReceivedFile(f, m.Key)
			path := m.DownloadedFilePath(f.FileID)
			if path != filepath.Join(m.DownloadsDir(), "notes.txt") {
				t.Fatalf("bad local name %q", path)
			}
			original := path + ".original"
			if err := os.WriteFile(original, []byte("user"), 0600); err != nil {
				t.Fatal(err)
			}
			var err error
			switch op {
			case "replace":
				err = os.Rename(original, path)
			case "symlink":
				if err = os.Remove(path); err == nil {
					err = os.Symlink(original, path)
				}
			case "edit":
				err = os.WriteFile(path, []byte("edited"), 0600)
			case "forward":
				saveDownloadTestMessage(t, m.store, ChatMessage{MsgID: "forward", ChatID: "other", Timestamp: time.Now(), Files: []FileMeta{{FileID: "new", FilePath: path}}}, "other")
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = m.DeletePersonalDownloads([]string{f.FileID}); err == nil {
				t.Fatal("allowed unsafe deletion")
			}
			if _, err = os.Lstat(path); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLastChatCancelsPendingAndRetainsFinishedCopies(t *testing.T) {
	m := savedTestMessenger(t, "")
	f, cc := attachmentFixture(t, m, "one", "finished")
	cacheAttachment(t, m, cc)
	m.processReceivedFile(f, m.Key)
	path := m.DownloadedFilePath(f.FileID)
	partial, _ := attachmentFixture(t, m, "one", "pending")
	if _, err := m.store.TrackFileDownload(partial.FileID, partial.Filename, 1, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	ctx, _, err := m.beginFileDownload(partial.FileID)
	if err != nil {
		t.Fatal(err)
	}
	saveDownloadTestMessage(t, m.store, ChatMessage{MsgID: "shared", ChatID: "two", Timestamp: time.Now(), Files: []FileMeta{f, partial}}, "two")
	if err = m.DeleteChat("one"); err != nil || ctx.Err() != nil {
		t.Fatal("cancelled a shared file", err)
	}
	if err = m.DeleteChat("two"); err != nil || ctx.Err() == nil {
		t.Fatal("last chat did not cancel", err)
	}
	checkBody(t, path, "finished")
	files, err := m.GetPersonalFileStorage()
	if err != nil || len(files) != 1 || !files[0].CanDelete || files[0].CanRetry {
		t.Fatalf("detached files: %+v, %v", files, err)
	}
	if err = m.RetryFileDownload(partial.FileID); err == nil {
		t.Fatal("started orphaned download")
	}
	if err = m.DeletePersonalDownloads([]string{f.FileID}); err != nil {
		t.Fatal(err)
	}
	if err = m.ClearPersonalFileChunks([]string{f.FileID}); err != nil {
		t.Fatal(err)
	}
	if files, err = m.GetPersonalFileStorage(); err != nil || len(files) != 0 {
		t.Fatalf("retained orphan after cleanup: %+v, %v", files, err)
	}
}

func TestRetrySavedDownloadAfterCancellationOrDeletion(t *testing.T) {
	m := savedTestMessenger(t, "")
	path := filepath.Join(t.TempDir(), "saved.txt")
	if err := os.WriteFile(path, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := m.SendMessageSync(SavedMessagesChatID, "file", []string{path}, 1); err != nil {
		t.Fatal(err)
	}
	f := m.GetMessages(SavedMessagesChatID)[0].Files[0]
	if _, err := m.store.TrackFileDownload(f.FileID, f.Filename, f.TotalChunks, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := m.CancelFileDownload(f.FileID); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"cancelled", "deleted"} {
		for len(m.async.jobs) > 0 {
			(<-m.async.jobs)()
		}
		m.resumeFileDownloads()
		if len(m.pendingFileDownloads) != 0 {
			t.Fatal("automatically resumed a stopped download")
		}
		items, err := m.GetPersonalFileStorage()
		if err != nil || len(items) != 1 || items[0].Status != want || !items[0].CanRetry {
			t.Fatalf("%s: %+v, %v", want, items, err)
		}
		if err = m.RetryFileDownload(f.FileID); err != nil {
			t.Fatal(err)
		}
		m.checkPendingFileDownloads()
		checkBody(t, m.DownloadedFilePath(f.FileID), "private")
		if err = m.RetryFileDownload(f.FileID); err == nil {
			t.Fatal("retried an existing download")
		}
		if err = m.DeletePersonalDownloads([]string{f.FileID}); err != nil {
			t.Fatal(err)
		}
	}
	checkBody(t, path, "private")
}

func TestCorruptDownloadAndWriteFailureHaveBoundedRetries(t *testing.T) {
	for _, reason := range []string{"corrupt", "write", "expired"} {
		t.Run(reason, func(t *testing.T) {
			m := savedTestMessenger(t, "")
			f, cc := attachmentFixture(t, m, "chat", "contents")
			dir := m.downloadsDir
			switch reason {
			case "corrupt":
				for i := 1; i <= 3; i++ {
					if err := m.store.StoreChunk(f.FileID, 0, []byte("corrupt"), 600); err != nil {
						t.Fatal(err)
					}
					m.processReceivedFile(f, m.Key)
					if m.store.HasFileChunks(f.FileID, 1) {
						t.Fatal("kept corrupt chunk")
					}
					active, err := m.GetFileDownloads()
					if err != nil || (len(active) > 0) != (i < 3) {
						t.Fatalf("pass %d: %+v, %v", i, active, err)
					}
				}
			case "write":
				m.downloadsDir = m.appConfig.DBPath // deterministic ENOTDIR, including when tests run as root
				cacheAttachment(t, m, cc)
				m.processReceivedFile(f, m.Key)
				if !m.store.HasFileChunks(f.FileID, 1) {
					t.Fatal("discarded valid data on write failure")
				}
				m.downloadsDir = dir
			case "expired":
				if _, err := m.store.TrackFileDownload(f.FileID, f.Filename, 1, time.Now().Add(-time.Hour), time.Second); err != nil {
					t.Fatal(err)
				}
				m.processReceivedFile(f, m.Key)
			}
			files, err := m.GetPersonalFileStorage()
			if err != nil || len(files) != 1 || !files[0].CanRetry || files[0].LocalPath != "" {
				t.Fatalf("files: %+v, %v", files, err)
			}
			if reason != "expired" && (files[0].Status != "failed" || files[0].Failure != reason) {
				t.Fatalf("failure: %+v", files[0])
			}
			if err = m.RetryFileDownload(f.FileID); err != nil {
				t.Fatal(err)
			}
			state, err := m.store.GetFileDownload(f.FileID)
			if err != nil || !state.ExpiresAt.After(time.Now()) || state.StoppedAt != nil {
				t.Fatal("deadline not reset", err)
			}
			if reason != "write" {
				cacheAttachment(t, m, cc)
			}
			m.checkPendingFileDownloads()
			checkBody(t, m.DownloadedFilePath(f.FileID), "contents")
		})
	}
}

func TestSameLoginAttachmentAndCallbackUseAuthorKey(t *testing.T) {
	a, b := savedTestMessenger(t, ""), savedTestMessenger(t, "")
	rememberKeyboardPeer(t, a, b)
	rememberKeyboardPeer(t, b, a)
	msg, err := a.SendMessageResult(b.Key, "Go", nil, 300, keyboardFixture())
	if err != nil {
		t.Fatal(err)
	}
	deliverKeyboardChunks(t, a, b, msg.MsgID)
	if err = b.SendCallback(msg.MsgID, 0, 0, 300); err != nil {
		t.Fatal(err)
	}
	f, cc := attachmentFixture(t, a, b.Key, "peer")
	saveDownloadTestMessage(t, b.store, ChatMessage{From: a.Username, AuthorKey: a.Key, ChatID: a.Key, MsgID: "file", Timestamp: time.Now(), Files: []FileMeta{f}}, a.Key)
	cacheAttachment(t, b, cc)
	b.resumeFileDownloads()
	b.checkPendingFileDownloads()
	checkBody(t, b.DownloadedFilePath(f.FileID), "peer")
}

func TestFailedInviteAndAttachmentDoNotAlertSender(t *testing.T) {
	m := savedTestMessenger(t, "")
	group, err := m.CreateGroupChat("Friends")
	if err != nil {
		t.Fatal(err)
	}
	id, err := m.InviteToGroupChatResult(group.UID, "unknown")
	if err == nil || id == "" {
		t.Fatal("missing failed invite id or error")
	}
	msg, err := m.SendMessageResult("unknown", "file", []string{"input"}, 60, nil)
	if err != nil || msg.SendError == "" {
		t.Fatal("missing send failure", err)
	}
	for _, failed := range []string{id, msg.MsgID} {
		if _, err = m.RetryMessage(failed); err == nil {
			t.Fatal("retry to missing peer succeeded")
		}
		if alerts, err := m.PendingNotifications(); err != nil || len(alerts) != 0 {
			t.Fatalf("alerts: %d %v", len(alerts), err)
		}
		if err = m.DeleteFailedMessage(failed); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.GetMessages("unknown")) != 0 {
		t.Fatal("orphaned failed message")
	}
}
