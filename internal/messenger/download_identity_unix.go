//go:build unix

package messenger

import (
	"fmt"
	"os"
	"syscall"
)

// A replacement with the same bytes and name is not the file we published.
func fileIdentity(info os.FileInfo) string {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return fmt.Sprintf("%d:%d:%d:%d", st.Dev, st.Ino, info.Size(), info.ModTime().UnixNano())
	}
	return ""
}
