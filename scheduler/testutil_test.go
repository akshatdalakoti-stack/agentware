package scheduler

import "time"

// base is the fixed start time shared by the scheduler tests, so every test
// runs on a fake clock and never depends on wall-clock time.
var base = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
