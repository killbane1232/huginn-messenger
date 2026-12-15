package messenger

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func (m *Messenger) GetPersonalFileStorage() ([]store.FileStorage, error) {
	items, err := m.store.ListPersonalFileStorage()
	if err != nil {
		return nil, err
	}
	// A forwarded download may itself be the source for a later send
	// or retry. Protect that source just like any other outgoing original.
	originals := make(map[string]bool)
	for _, item := range items {
		if item.OriginalPath != "" {
			if info, e := os.Stat(item.OriginalPath); e == nil {
				originals[fileIdentity(info)] = true
			}
		}
	}
	for i := range items {
		item := &items[i]
		switch {
		case item.LocalPath != "":
			info, err := os.Lstat(item.LocalPath)
			if err != nil || !downloadMatches(item.LocalPath, info, item.Fingerprint, item.Digest) {
				item.LocalPath = ""
				item.Status = "unavailable"
			} else {
				item.DownloadBytes = info.Size()
				item.CanDelete = item.Fingerprint != "" && item.Digest != "" && !originals[item.Fingerprint]
				if !item.CanDelete {
					item.Status = "original"
				}
			}
		case item.OriginalPath != "":
			if info, err := os.Stat(item.OriginalPath); err == nil && info.Mode().IsRegular() {
				item.Status = "original"
			} else {
				item.Status = "unavailable"
			}
		}
		item.CanRetry = item.Referenced && item.OriginalPath == "" && item.TotalChunks > 0 &&
			item.Status != "ready" && item.Status != "original" && item.Status != "downloading" && item.Status != "verifying"
	}
	return items, nil
}

func (m *Messenger) ClearPersonalFileChunks(ids []string) error {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	if err := m.store.ClearPersonalFileChunks(ids); err != nil {
		return err
	}
	for _, id := range ids {
		if download, ok := m.downloadContexts[id]; ok {
			download.cancel()
			delete(m.downloadContexts, id)
		}
		m.removePendingFileDownload(id)
	}
	return nil
}

// Delete only completed downloads recorded by the core. Original files used
// for outgoing messages and unrelated files in the download directory stay put.
func (m *Messenger) DeletePersonalDownloads(ids []string) error {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	items, err := m.GetPersonalFileStorage()
	if err != nil {
		return err
	}
	allowed := make(map[string]store.FileStorage)
	for _, item := range items {
		if item.CanDelete {
			allowed[item.FileID] = item
		}
	}
	if len(ids) == 0 {
		return fmt.Errorf("select at least one file")
	}
	// Check all proofs before deleting any file in a mixed selection.
	selected := make(map[string]store.FileStorage)
	for _, id := range ids {
		item, ok := allowed[id]
		if !ok || !filepath.IsAbs(item.LocalPath) || !fileMatchesMeta(item.LocalPath, item.Digest) {
			return fmt.Errorf("file is not an unchanged download")
		}
		selected[id] = item
	}
	for id, item := range selected {
		info, err := os.Lstat(item.LocalPath)
		if err != nil || !info.Mode().IsRegular() || fileIdentity(info) != item.Fingerprint {
			return fmt.Errorf("download was replaced")
		}
		if err = os.Remove(item.LocalPath); err != nil {
			return err
		}
		if err = m.store.ForgetDownloadedFile(id); err != nil {
			return err
		}
	}
	return nil
}
