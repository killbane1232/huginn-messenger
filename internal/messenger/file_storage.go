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
	for i := range items {
		item := &items[i]
		if item.LocalPath == "" {
			continue
		}
		info, err := os.Lstat(item.LocalPath)
		if os.IsNotExist(err) {
			item.LocalPath = ""
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			item.LocalPath = ""
			continue
		}
		item.DownloadBytes = info.Size()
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
	items, err := m.store.ListPersonalFileStorage()
	if err != nil {
		return err
	}
	allowed := make(map[string]string)
	for _, item := range items {
		if item.LocalPath != "" {
			allowed[item.FileID] = item.LocalPath
		}
	}
	if len(ids) == 0 {
		return fmt.Errorf("select at least one file")
	}
	for _, id := range ids {
		if path := allowed[id]; path == "" || !filepath.IsAbs(path) {
			return fmt.Errorf("file is not a downloaded attachment")
		}
	}
	for _, id := range ids {
		path := allowed[id]
		info, err := os.Lstat(path)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil {
			if !info.Mode().IsRegular() {
				return fmt.Errorf("download is not a regular file")
			}
			if err := os.Remove(path); err != nil {
				return err
			}
		}
		// Multiple attachments may refer to the same downloaded path.
		for other, otherPath := range allowed {
			if otherPath == path {
				if err := m.store.ForgetDownloadedFile(other); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
