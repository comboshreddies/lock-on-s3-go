package main

import "errors"

var (
	ErrMaxRetriesExceeded      = errors.New("exceeded max retries")
	ErrLockIntrusion           = errors.New("lock intrusion detected")
	ErrMaxDurationExceeded     = errors.New("lock exceeded max duration")
	ErrWaitQueueFresherFound   = errors.New("found a fresher wait file in queue")
	ErrProcessTerminatedBySignal = errors.New("process terminated by signal")
	ErrKeepAliveFailed         = errors.New("keep-alive failed")
	ErrCommandStartFailed      = errors.New("failed to start protected command")
)
