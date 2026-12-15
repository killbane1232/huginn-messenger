package messenger

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

type fileDownloadContext struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func (m *Messenger) GetFileDownloads() ([]store.FileDownloadProgress, error) {
	return m.store.ListActiveFileDownloads(time.Now())
}

func (m *Messenger) CancelFileDownload(fileID string) error {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	if err := m.store.CancelFileDownload(fileID, time.Now()); err != nil {
		return err
	}
	m.cancelDownloadLocked(fileID)
	return nil
}

func (m *Messenger) cancelDownloadLocked(fileID string) {
	if download, ok := m.downloadContexts[fileID]; ok {
		download.cancel()
		delete(m.downloadContexts, fileID)
	}
	m.removePendingFileDownload(fileID)
}

func (m *Messenger) beginFileDownload(fileID string) (context.Context, bool, error) {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	state, err := m.store.GetFileDownload(fileID)
	if err != nil {
		return nil, false, err
	}
	if state.CancelledAt != nil || state.StoppedAt != nil || state.CompletedAt != nil {
		return nil, false, store.ErrDownloadNotActive
	}
	if download, ok := m.downloadContexts[fileID]; ok {
		return download.ctx, false, nil
	}
	parent := m.ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	if m.downloadContexts == nil {
		m.downloadContexts = make(map[string]fileDownloadContext)
	}
	m.downloadContexts[fileID] = fileDownloadContext{ctx: ctx, cancel: cancel}
	return ctx, true, nil
}

func (m *Messenger) endFileDownload(fileID string) {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	if download, ok := m.downloadContexts[fileID]; ok {
		download.cancel()
		delete(m.downloadContexts, fileID)
	}
}

// File names are display metadata supplied by another device. Only their
// last component can be used locally, and never as an absolute destination.
func downloadName(name string) string {
	name = filepath.Base(strings.ReplaceAll(name, "\\", "/"))
	name = strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == ':' || r == '/' {
			return '_'
		}
		return r
	}, name))
	if name == "" || name == "." || name == ".." {
		return "attachment"
	}
	for len(name) > 210 {
		_, n := utf8.DecodeLastRuneInString(name)
		name = name[:len(name)-n]
	}
	return name
}

func (m *Messenger) publishDownload(ctx context.Context, id, filename string, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir, err := filepath.Abs(m.DownloadsDir())
	if err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, ".huginn-download-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, writeErr := tmp.Write(data)
	published, statErr := tmp.Stat()
	closeErr := tmp.Close()
	if statErr != nil {
		return "", statErr
	}
	if writeErr != nil {
		return "", writeErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	digest := sha256.Sum256(data)
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	state, err := m.store.GetFileDownload(id)
	if err != nil {
		return "", err
	}
	if state.CancelledAt != nil || state.CompletedAt != nil {
		return "", store.ErrDownloadNotActive
	}

	// Publish without replacing a pre-existing file (or following a symlink).
	name := downloadName(filename)
	ext := filepath.Ext(name)
	if ext == name || len(ext) > 32 {
		ext = ""
	}
	path := filepath.Join(dir, name)
	for i := 1; ; i++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		err = os.Link(tmp.Name(), path)
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrExist) {
			// Some mobile/external volumes don't support hard links. Reserve the
			// final name exclusively and announce it only after the write succeeds.
			out, createErr := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if createErr == nil {
				_, writeErr = out.Write(data)
				published, statErr = out.Stat()
				closeErr = out.Close()
				if writeErr != nil || statErr != nil || closeErr != nil {
					removeIfSameFile(path, published)
					return "", errors.Join(writeErr, statErr, closeErr)
				}
				break
			}
			if !errors.Is(createErr, os.ErrExist) {
				return "", createErr
			}
		}
		path = filepath.Join(dir, fmt.Sprintf("%s (%d)%s", strings.TrimSuffix(name, ext), i, ext))
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !os.SameFile(info, published) || !info.Mode().IsRegular() {
		return "", errors.New("download was replaced during publication")
	}
	if err = m.store.CompleteDownload(id, path, time.Now(), fileIdentity(info), base64.StdEncoding.EncodeToString(digest[:])); err != nil {
		removeIfSameFile(path, published)
		return "", err
	}
	return path, nil
}

func removeIfSameFile(path string, written os.FileInfo) {
	if current, err := os.Lstat(path); err == nil && written != nil && os.SameFile(written, current) {
		_ = os.Remove(path)
	}
}

func fileMatchesMeta(path, expected string) bool {
	if path == "" || expected == "" {
		return false
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return false
	}
	digest := sha256.New()
	if _, err = io.Copy(digest, f); err != nil {
		return false
	}
	return base64.StdEncoding.EncodeToString(digest.Sum(nil)) == expected
}

// Retry only a referenced, locally received attachment. The metadata and
// author always come from history, never from a caller-supplied path.
func (m *Messenger) RetryFileDownload(id string) error {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	record, err := m.store.AttachmentMessage(id)
	if err != nil {
		return fmt.Errorf("no downloadable attachment: %w", err)
	}
	var msg ChatMessage
	if err = json.Unmarshal(record.Data, &msg); err != nil {
		return err
	}
	state, err := m.store.GetFileDownload(id)
	if err == nil && state.CompletedAt != nil && m.DownloadedFilePath(id) != "" {
		return fmt.Errorf("file is already available")
	}
	if _, ok := m.downloadContexts[id]; ok {
		return fmt.Errorf("download already active")
	}
	account := m.account()
	for _, file := range msg.Files {
		if file.FileID != id || file.TotalChunks < 1 || file.FilePath != "" {
			continue
		}
		if err = m.store.RestartFileDownload(id, time.Now(), fileDownloadTTL); err != nil {
			return err
		}
		m.queueAttachment(file, attachmentAuthor(msg, record.Login, account.Key, account.Username), "")
		return nil
	}
	return fmt.Errorf("no downloadable attachment")
}

func downloadMatches(path string, info os.FileInfo, fingerprint, digest string) bool {
	if !info.Mode().IsRegular() {
		return false
	}
	if fingerprint != "" {
		return fingerprint == fileIdentity(info)
	}
	// A pre-upgrade path shared by several IDs may now contain just one of them.
	return digest == "" || fileMatchesMeta(path, digest)
}

func (m *Messenger) DownloadedFilePath(id string) string {
	state, err := m.store.GetFileDownload(id)
	if err != nil || state.CompletedAt == nil || state.LocalPath == "" {
		return ""
	}
	if info, err := os.Lstat(state.LocalPath); err == nil && downloadMatches(state.LocalPath, info, state.Fingerprint, state.Digest) {
		return state.LocalPath
	}
	return ""
}
