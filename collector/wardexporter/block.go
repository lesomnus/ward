package wardexporter

import (
	"os"
)

// blockFile answers with a path that reads as b -- the ward block, which
// Ward's loader reads from a file, as `ward serve` reads its own -- and a func
// that lets the file go.
//
// Where the system has memory files (blockfile_linux.go), the path is one of
// those, so that loading the block writes nowhere: a Collector image built
// FROM scratch has no /tmp, nor any other directory its user can write.
// Elsewhere it is a temporary file.
func blockFile(b []byte) (string, func(), error) {
	if path, release, ok := memFile(b); ok {
		return path, release, nil
	}
	return tempFile(b)
}

func tempFile(b []byte) (string, func(), error) {
	f, err := os.CreateTemp("", "ward-*.yaml")
	if err != nil {
		return "", nil, err
	}
	release := func() { os.Remove(f.Name()) }
	if _, err := f.Write(b); err != nil {
		f.Close()
		release()
		return "", nil, err
	}
	if err := f.Close(); err != nil {
		release()
		return "", nil, err
	}
	return f.Name(), release, nil
}
