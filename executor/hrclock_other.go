//go:build !windows

package executor

// hrNanos: Go's monotonic clock already has nanosecond resolution on Linux
// and macOS.
func hrNanos() int64 { return monoNanos() }
