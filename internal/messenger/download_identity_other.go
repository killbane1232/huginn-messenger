//go:build !unix

package messenger

import "os"

// No stable filesystem identity available: do not authorize deletion.
func fileIdentity(info os.FileInfo) string { return "" }
