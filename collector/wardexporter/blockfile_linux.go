package wardexporter

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// memFile puts b in a memory file (memfd) and answers with the path it opens
// by, under /proc/self/fd. It answers false where that cannot be done -- no
// memfd_create, or no /proc -- for the caller to fall back to a file on disk.
func memFile(b []byte) (string, func(), bool) {
	fd, err := unix.MemfdCreate("ward.yaml", unix.MFD_CLOEXEC)
	if err != nil {
		return "", nil, false
	}
	f := os.NewFile(uintptr(fd), "ward.yaml")
	if _, err := f.Write(b); err != nil {
		f.Close()
		return "", nil, false
	}
	path := fmt.Sprintf("/proc/self/fd/%d", fd)
	if _, err := os.Stat(path); err != nil {
		f.Close()
		return "", nil, false
	}
	return path, func() { f.Close() }, true
}
