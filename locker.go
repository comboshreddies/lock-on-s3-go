package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
)

// S3API defines the subset of S3 client methods used by the Locker.
// This allows for mocking in tests.
type S3API interface {
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// Locker manages the process of acquiring and holding an S3-based lock.
type Locker struct {
	S3Client S3API
	Config   *Config
	TaskName string
	Suffix   string
	Command  []string

	lockPath      string
	waitPath      string
	hostname      string
	pid           string
	mainStartTime time.Time
	mainStartNano int64

	// For clock-skew insensitive mode
	prevLastMod          time.Time
	relativeLastModSecTS int64
}

// NewLocker creates a new Locker instance.
func NewLocker(s3Client S3API, cfg *Config, taskName, suffix string, command []string) (*Locker, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("could not get hostname: %w", err)
	}

	pid := strconv.Itoa(os.Getpid())
	mainStartTime := time.Now().UTC()

	return &Locker{
		S3Client:      s3Client,
		Config:        cfg,
		TaskName:      taskName,
		Suffix:        suffix,
		Command:       command,
		lockPath:      cfg.S3LockPath + suffix,
		waitPath:      fmt.Sprintf("%s%s_%s_%s", cfg.S3WaitPath, suffix, pid, taskName),
		hostname:      hostname,
		pid:           pid,
		mainStartTime: mainStartTime,
		mainStartNano: mainStartTime.UnixNano(),
	}, nil
}

// logf is a helper for formatted logging.
func (l *Locker) logf(format string, v ...interface{}) {
	log.Printf(fmt.Sprintf("%s : %s : %s : %s", l.pid, l.TaskName, l.Suffix, format), v...)
}

// Run orchestrates the entire lock-and-execute process.
func (l *Locker) Run(ctx context.Context) error {
	mainCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Set up signal handling
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigChan
		l.logf("received signal %s, initiating shutdown", sig)
		l.deleteWaitFile(context.Background())
		cancel()
	}()

	// 1. Acquire the lock
	l.logf("starting lock acquisition process")
	lockData, err := l.getLock(mainCtx)
	if err != nil {
		return fmt.Errorf("failed to acquire lock: %w", err)
	}
	l.logf("lock acquired with ETag: %s", *lockData.ETag)
	lockStartTime := time.Now().UTC()
	defer l.deleteLock(context.Background(), lockData.ETag) // Ensure lock is deleted on exit

	// 2. Start Keep-Alive goroutine
	keepAliveCtx, keepAliveCancel := context.WithCancel(mainCtx)
	defer keepAliveCancel()
	var wg sync.WaitGroup
	wg.Add(1)
	keepAliveErrChan := make(chan error, 1)
	go func() {
		defer wg.Done()
		l.logf("starting keep-alive goroutine")
		keepAliveErrChan <- l.keepAlive(keepAliveCtx, lockData.ETag, lockStartTime)
	}()

	// 3. Execute the protected command
	cmdCtx, cmdCancel := context.WithCancel(mainCtx)
	defer cmdCancel()
	cmd := exec.CommandContext(cmdCtx, l.Command[0], l.Command[1:]...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	l.logf("starting protected command: %v", l.Command)
	cmdErr := cmd.Start()
	if cmdErr != nil {
		return fmt.Errorf("failed to start protected command: %w", cmdErr)
	}

	cmdDoneChan := make(chan error, 1)
	go func() {
		cmdDoneChan <- cmd.Wait()
	}()

	// 4. Wait for command completion or keep-alive failure
	select {
	case err := <-cmdDoneChan:
		if err != nil {
			l.logf("protected command exited with error: %v", err)
		} else {
			l.logf("protected command completed successfully")
		}
		// Command finished, so we can stop the keep-alive.
		keepAliveCancel()

	case err := <-keepAliveErrChan:
		// Keep-alive failed, we must terminate the command.
		l.logf("keep-alive failed: %v. terminating protected command", err)
		cmdCancel() // This will send SIGKILL to the command process
		<-cmdDoneChan // Wait for command to exit
		return err // Propagate the specific error

	case <-mainCtx.Done():
		// Shutdown was triggered by a signal.
		l.logf("context cancelled, terminating processes")
		keepAliveCancel()
		cmdCancel()
		<-cmdDoneChan
		return ErrProcessTerminatedBySignal
	}

	return nil
}

// getLock is the main loop for acquiring the S3 lock.
func (l *Locker) getLock(ctx context.Context) (*s3.PutObjectOutput, error) {
	for i := 0; i < l.Config.MaxRetries; i++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		l.logf("lock attempt %d/%d", i+1, l.Config.MaxRetries)

		// Check if lock object exists
		head, err := l.S3Client.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: &l.Config.Bucket,
			Key:    &l.lockPath,
		})

		if err != nil {
			var apiErr smithy.APIError
			if As(err, &apiErr) && apiErr.ErrorCode() == "NotFound" {
				// Lock doesn't exist, try to create it
				l.logf("lock not found, attempting to create")
				putData, err := l.tryCreateLock(ctx)
				if err != nil {
					l.logf("failed to create lock: %v", err)
					l.sleepWithBackoff(i)
					continue
				}
				// Successfully created lock
				return putData, nil
			}
			// Unhandled S3 error
			return nil, fmt.Errorf("unhandled S3 error on HeadObject: %w", err)
		}

		// Lock exists, check if it's stale
		isStale, err := l.isLockStale(head.LastModified)
		if err != nil {
			return nil, fmt.Errorf("could not check if lock is stale: %w", err)
		}

		if isStale {
			l.logf("lock is stale (last modified: %s), attempting to delete", head.LastModified.Format(time.RFC3339))
			_, err := l.S3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
				Bucket:  &l.Config.Bucket,
				Key:     &l.lockPath,
				IfMatch: head.ETag,
			})
			if err != nil {
				l.logf("failed to delete stale lock (it may have been deleted by another process): %v", err)
			} else {
				l.logf("stale lock deleted successfully")
			}
			// Loop immediately to try and acquire the lock
			continue
		}

		// Lock exists and is not stale
		l.logf("lock is held by another process (last modified: %s)", head.LastModified.Format(time.RFC3339))

		if err := l.appendToWaitQueue(ctx); err != nil {
			return nil, err
		}

		l.sleepWithBackoff(i)
	}

	return nil, ErrMaxRetriesExceeded
}

// tryCreateLock attempts to create the lock object atomically.
func (l *Locker) tryCreateLock(ctx context.Context) (*s3.PutObjectOutput, error) {
	content := fmt.Sprintf("%s : %s", time.Now().UTC().Format(time.RFC3339), l.pid)
	putInput := &s3.PutObjectInput{
		Bucket:      &l.Config.Bucket,
		Key:         &l.lockPath,
		Body:        bytes.NewReader([]byte(content)),
		IfNoneMatch: aws.String("*"),
		Metadata: map[string]string{
			"pid":      l.pid,
			"hostname": l.hostname,
			"task":     l.TaskName,
		},
	}
	putData, err := l.S3Client.PutObject(ctx, putInput)
	if err != nil {
		return nil, err
	}
	l.deleteWaitFile(ctx)

	// Unconditionally verify lock stability, similar to lock_on_s3-go
	l.logf("sleeping for %s to verify lock stability", l.Config.LockVerifyDelay)
	time.Sleep(l.Config.LockVerifyDelay)

	// Re-verify the lock after the delay
	verifyOutput, err := l.S3Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: &l.Config.Bucket,
		Key:    &l.lockPath,
	})
	if err != nil {
		return nil, fmt.Errorf("error verifying lock ownership after delay: %w", err)
	}

	putETag := strings.Trim(*putData.ETag, "\"")
	verifyETag := strings.Trim(*verifyOutput.ETag, "\"")

	if putETag == "" || verifyETag == "" || putETag != verifyETag {
		return nil, fmt.Errorf("%w: initial %s, verified %s", ErrLockIntrusion, putETag, verifyETag)
	}
	l.logf("lock verified after delay, ETag: %s", putETag)

	// Create the persistent "lock achieved" object for the audit trail
	if l.Config.S3LockAchievedPath != "" {
		achievedKey := fmt.Sprintf("%s%s_%s_%s", l.Config.S3LockAchievedPath, l.Suffix, l.pid, l.TaskName)
		achievedContent := fmt.Sprintf("%s %s %s %s\n",
			time.Now().UTC().Format(time.RFC3339), l.pid, l.TaskName, strings.Join(l.Command, " "))
		l.logf("creating lock achieved file for audit trail: %s", achievedKey)
		_, err := l.S3Client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: &l.Config.Bucket,
			Key:    &achievedKey,
			Body:   bytes.NewReader([]byte(achievedContent)),
			Metadata: map[string]string{
				"ts":       strconv.FormatInt(time.Now().UTC().Unix(), 10),
				"pid":      l.pid,
				"hostname": l.hostname,
			},
		})
		if err != nil {
			// Log this error but don't fail the lock acquisition, as it's for auditing
			l.logf("warning: failed to create lock achieved file: %v", err)
		}
	}

	return putData, nil
}

// isLockStale checks if the lock is stale based on the configured mode.
func (l *Locker) isLockStale(lastModified *time.Time) (bool, error) {
	if l.Config.ClientsTimeInSync {
		// Clock-sensitive mode
		staleTime := time.Now().UTC().Add(-l.Config.LockStale)
		return lastModified.Before(staleTime), nil
	}

	// Clock-insensitive mode
	if l.prevLastMod.IsZero() || !l.prevLastMod.Equal(*lastModified) {
		l.relativeLastModSecTS = time.Now().UTC().Unix()
		l.prevLastMod = *lastModified
		l.logf("lock timestamp changed to %s, resetting relative timer", l.prevLastMod.Format(time.RFC3339))
		return false, nil // Not stale, as it just changed
	}

	// Timestamp has not changed, check how long it's been on our local clock
	elapsed := time.Now().UTC().Unix() - l.relativeLastModSecTS
	isStale := elapsed > int64(l.Config.LockStale.Seconds())
	if isStale {
		l.logf("lock timestamp %s has not changed in %d seconds (stale after %d)",
			l.prevLastMod.Format(time.RFC3339), elapsed, int64(l.Config.LockStale.Seconds()))
	}
	return isStale, nil
}

// keepAlive periodically updates the lock object's metadata to prevent it from becoming stale.
func (l *Locker) keepAlive(ctx context.Context, etag *string, lockStartTime time.Time) error {
	ticker := time.NewTicker(l.Config.KeepaliveLoopSleep)
	defer ticker.Stop()

	const keepAliveMaxRetry = 3
	keepAliveRetry := 0

	for {
		select {
		case <-ctx.Done():
			l.logf("stopping keep-alive")
			return nil
		case <-ticker.C:
			// Check for max lock duration
			lockAge := time.Since(lockStartTime)
			if lockAge > l.Config.MaxLockDuration {
				return fmt.Errorf("%w: %s > %s", ErrMaxDurationExceeded, lockAge, l.Config.MaxLockDuration)
			}

			l.logf("refreshing lock")
			content := fmt.Sprintf("%s : %s", time.Now().UTC().Format(time.RFC3339), l.pid)
			input := &s3.PutObjectInput{
				Bucket:  &l.Config.Bucket,
				Key:     &l.lockPath,
				Body:    bytes.NewReader([]byte(content)),
				IfMatch: etag, // Ensure we are refreshing the lock we think we have
				Metadata: map[string]string{
					"pid":      l.pid,
					"hostname": l.hostname,
					"task":     l.TaskName,
				},
			}
			result, err := l.S3Client.PutObject(ctx, input)
			if err != nil {
				l.logf("failed to refresh lock: %v", err)
				var ae smithy.APIError
				if errors.As(err, &ae) && ae.ErrorCode() == "PreconditionFailed" {
					return ErrLockIntrusion
				}
				keepAliveRetry++
				if keepAliveRetry >= keepAliveMaxRetry {
					return fmt.Errorf("failed to refresh lock after %d retries: %w", keepAliveMaxRetry, ErrKeepAliveFailed)
				}
				continue // Allow the ticker to try again on the next cycle
			}
			keepAliveRetry = 0 // Reset retry counter on success
			etag = result.ETag // Update etag for the next refresh
			l.logf("lock refreshed, new ETag: %s", *etag)
		}
	}
}

// deleteLock removes the S3 lock object.
func (l *Locker) deleteLock(ctx context.Context, etag *string) {
	l.logf("deleting lock file")
	_, err := l.S3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket:  &l.Config.Bucket,
		Key:     &l.lockPath,
		IfMatch: etag,
	})
	if err != nil {
		l.logf("failed to delete lock file (it may have been stolen or already deleted): %v", err)
	} else {
		l.logf("lock file deleted successfully")
	}
}

func (l *Locker) sleepWithBackoff(attempt int) {
	sleepDuration := l.Config.LockLoopSleep.Seconds() * math.Pow(l.Config.ExpBackoffCoef, float64(attempt))
	l.logf("sleeping for %.2f seconds", sleepDuration)
	time.Sleep(time.Duration(sleepDuration * float64(time.Second)))
}

func (l *Locker) appendToWaitQueue(ctx context.Context) error {
	l.logf("leaving trace of waiting")
	content := fmt.Sprintf("%d %s %s %s %s\n",
		l.mainStartNano, l.pid, l.mainStartTime.Format(time.RFC3339),
		l.hostname, time.Now().UTC().Format(time.RFC3339))
	_, err := l.S3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &l.Config.Bucket,
		Key:    &l.waitPath,
		Body:   bytes.NewReader([]byte(content)),
		Metadata: map[string]string{
			"ts":  strconv.FormatInt(time.Now().UTC().Unix(), 10),
			"pid": l.pid,
		},
	})
	if err != nil {
		return fmt.Errorf("failed to write to wait queue: %w", err)
	}

	if l.Config.WaitStaleTime > 0 {
		return l.checkWaitQueue(ctx)
	}
	return nil
}

func (l *Locker) checkWaitQueue(ctx context.Context) error {
	l.logf("checking wait queue")
	waitDir := filepath.Dir(l.Config.S3WaitPath) + "/"
	waitFilePrefix := filepath.Base(l.Config.S3WaitPath + l.Suffix)

	listOutput, err := l.S3Client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket: &l.Config.Bucket,
		Prefix: &waitDir,
	})
	if err != nil {
		l.logf("list objects for wait queue failed, will retry: %v", err)
		return nil // Non-decisive
	}

	waitLookupTime := time.Now().UTC().Add(-l.Config.WaitStaleTime)
	pattern := regexp.MustCompile(fmt.Sprintf("^%s_[0-9]+_%s$", regexp.QuoteMeta(waitFilePrefix), regexp.QuoteMeta(l.TaskName)))

	var matchingObjects []types.Object
	for _, obj := range listOutput.Contents {
		// Match pattern against the base name of the key, not the full path
		keyBase := filepath.Base(*obj.Key)
		if obj.LastModified != nil && obj.LastModified.After(waitLookupTime) && pattern.MatchString(keyBase) {
			matchingObjects = append(matchingObjects, obj)
		}
	}

	sort.Slice(matchingObjects, func(i, j int) bool {
		return matchingObjects[i].LastModified.Before(*matchingObjects[j].LastModified)
	})

	// Take only the last 5 (most fresh) items
	if len(matchingObjects) > 5 {
		matchingObjects = matchingObjects[len(matchingObjects)-5:]
	}

	for _, obj := range matchingObjects {
		if *obj.Key == l.waitPath {
			continue // Skip our own wait file
		}

		getOutput, err := l.S3Client.GetObject(ctx, &s3.GetObjectInput{
			Bucket: &l.Config.Bucket,
			Key:    obj.Key,
		})
		if err != nil {
			l.logf("failed to get object from wait queue %s: %v", *obj.Key, err)
			continue
		}
		body, err := io.ReadAll(getOutput.Body)
		getOutput.Body.Close()
		if err != nil {
			l.logf("failed to read object from wait queue %s: %v", *obj.Key, err)
			continue
		}

		fields := strings.Fields(string(body))
		if len(fields) < 2 {
			continue
		}
		utcNano, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			continue
		}
		pid, _ := strconv.Atoi(fields[1])

		// Implement configurable wait queue strategy
		if l.Config.WaitQueueStrategy == "LIFO" {
			// Last-In, First-Out: exit if a more recent item is found
			if utcNano > l.mainStartNano {
				return fmt.Errorf("%w: found more recent item in LIFO queue from pid %d (our start: %d, their start: %d)", ErrWaitQueueFresherFound, pid, l.mainStartNano, utcNano)
			}
		} else {
			// Default to FIFO (First-In, First-Out): exit if an older item is found
			if utcNano < l.mainStartNano {
				return fmt.Errorf("%w: found older item in FIFO queue from pid %d (our start: %d, their start: %d)", ErrWaitQueueFresherFound, pid, l.mainStartNano, utcNano)
			}
		}
	}

	return nil
}

func (l *Locker) deleteWaitFile(ctx context.Context) {
	l.logf("deleting wait file")
	_, err := l.S3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &l.Config.Bucket,
		Key:    &l.waitPath,
	})
	if err != nil {
		l.logf("failed to delete wait file: %v", err)
	}
}

// As is a helper function to check for a specific error type in the error chain.
// This is useful for checking for specific AWS SDK error types.
func As[T error](err error, target *T) bool {
	var errAs T
	if errors.As(err, &errAs) {
		*target = errAs
		return true
	}
	return false
}

// RemoveLock forcibly removes the S3 lock object.
func (l *Locker) RemoveLock(ctx context.Context) error {
	l.logf("NOTE: you should not be doing this, you might break lock isolation")
	l.logf("on bucket %s, removing %s", l.Config.Bucket, l.lockPath)
	_, err := l.S3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &l.Config.Bucket,
		Key:    &l.lockPath,
	})
	return err
}
