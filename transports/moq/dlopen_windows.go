//go:build windows

package moq

import "syscall"

func openSharedLib(path string) (uintptr, error) {
	h, err := syscall.LoadLibrary(path)
	return uintptr(h), err
}
