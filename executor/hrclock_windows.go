//go:build windows

package executor

import (
	"syscall"
	"unsafe"
)

// Go's clock on Windows advances in steps of about 0.5 ms (measured on the
// development machine), far too coarse to time one scheduling decision
// (well under a microsecond). The performance counter has sub-microsecond
// resolution, so it is used for the scheduler-overhead measurement only.
var (
	kernel32    = syscall.NewLazyDLL("kernel32.dll")
	procQPC     = kernel32.NewProc("QueryPerformanceCounter")
	procQPF     = kernel32.NewProc("QueryPerformanceFrequency")
	qpcFreq     int64
	qpcFreqRead bool
)

func init() {
	r, _, _ := procQPF.Call(uintptr(unsafe.Pointer(&qpcFreq)))
	qpcFreqRead = r != 0 && qpcFreq > 0
}

// hrNanos returns a high-resolution monotonic reading in nanoseconds.
func hrNanos() int64 {
	if !qpcFreqRead {
		return monoNanos()
	}
	var c int64
	procQPC.Call(uintptr(unsafe.Pointer(&c)))
	// split to avoid overflow of c * 1e9
	return (c/qpcFreq)*1e9 + (c%qpcFreq)*1e9/qpcFreq
}
