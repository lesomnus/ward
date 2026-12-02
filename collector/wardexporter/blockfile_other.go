//go:build !linux

package wardexporter

// memFile has no memory file to offer here; the block goes to a temporary
// file (block.go).
func memFile([]byte) (string, func(), bool) { return "", nil, false }
