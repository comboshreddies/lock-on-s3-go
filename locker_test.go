package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
)

// --- Mock S3 Client ---

type s3Object struct {
	content      []byte
	etag         string
	lastModified time.Time
	metadata     map[string]string
}

type mockS3Client struct {
	mu      sync.Mutex
	objects map[string]s3Object
}

func newMockS3Client() *mockS3Client {
	return &mockS3Client{
		objects: make(map[string]s3Object),
	}
}

func (m *mockS3Client) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := aws.ToString(params.Key)
	obj, exists := m.objects[key]
	if !exists {
		return nil, &smithy.GenericAPIError{Code: "NotFound"}
	}

	return &s3.HeadObjectOutput{
		ETag:         aws.String(obj.etag),
		LastModified: aws.Time(obj.lastModified),
		Metadata:     obj.metadata,
	}, nil
}

func (m *mockS3Client) PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := aws.ToString(params.Key)

	if ifNoneMatch := aws.ToString(params.IfNoneMatch); ifNoneMatch == "*" {
		if _, exists := m.objects[key]; exists {
			return nil, &smithy.GenericAPIError{Code: "PreconditionFailed", Message: "IfNoneMatch condition failed"}
		}
	}

	if ifMatch := aws.ToString(params.IfMatch); ifMatch != "" {
		obj, exists := m.objects[key]
		if !exists || obj.etag != ifMatch {
			return nil, &smithy.GenericAPIError{Code: "PreconditionFailed", Message: "IfMatch condition failed"}
		}
	}

	body, err := io.ReadAll(params.Body)
	if err != nil {
		return nil, err
	}

	newEtag := fmt.Sprintf(`"%d"`, time.Now().UnixNano())
	m.objects[key] = s3Object{
		content:      body,
		etag:         newEtag,
		lastModified: time.Now().UTC(),
		metadata:     params.Metadata,
	}

	return &s3.PutObjectOutput{
		ETag: aws.String(newEtag),
	}, nil
}

func (m *mockS3Client) DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := aws.ToString(params.Key)
	delete(m.objects, key)
	return &s3.DeleteObjectOutput{}, nil
}

func (m *mockS3Client) ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var contents []types.Object
	for key, obj := range m.objects {
		if strings.HasPrefix(key, aws.ToString(params.Prefix)) {
			contents = append(contents, types.Object{
				Key:          aws.String(key),
				LastModified: aws.Time(obj.lastModified),
				ETag:         aws.String(obj.etag),
			})
		}
	}

	return &s3.ListObjectsV2Output{
		Contents: contents,
	}, nil
}

func (m *mockS3Client) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := aws.ToString(params.Key)
	obj, exists := m.objects[key]
	if !exists {
		return nil, &smithy.GenericAPIError{Code: "NotFound"}
	}

	return &s3.GetObjectOutput{
		Body:     io.NopCloser(bytes.NewReader(obj.content)),
		ETag:     aws.String(obj.etag),
		Metadata: obj.metadata,
	}, nil
}

// --- Test Cases ---

func getDefaultConfig() *Config {
	return &Config{
		Bucket:             "test-bucket",
		S3LockPath:         "locks/deploy",
		S3WaitPath:         "wait/deploy", // Use a more realistic path
		S3LockAchievedPath: "achieved/",
		MaxLockDuration:    1 * time.Hour,
		LockStale:          5 * time.Minute,
		LockLoopSleep:      1 * time.Millisecond, // Use small sleeps for tests
		LockVerifyDelay:    1 * time.Millisecond,
		KeepaliveLoopSleep: 5 * time.Millisecond,
		MaxRetries:         3,
		WaitStaleTime:      1 * time.Minute,
		WaitQueueStrategy:  "FIFO",
		ClientsTimeInSync:  true, // Use simpler time logic for tests
	}
}

func TestGetLock_SuccessFirstTry(t *testing.T) {
	mockS3 := newMockS3Client()
	cfg := getDefaultConfig()
	locker, _ := NewLocker(mockS3, cfg, "test-task", "", []string{"do-stuff"})

	_, err := locker.getLock(context.Background())
	if err != nil {
		t.Fatalf("getLock failed unexpectedly: %v", err)
	}

	// Verify lock object was created
	if _, exists := mockS3.objects[locker.lockPath]; !exists {
		t.Error("lock object was not created in mock S3")
	}
}

func TestGetLock_StaleLock(t *testing.T) {
	mockS3 := newMockS3Client()
	cfg := getDefaultConfig()
	locker, _ := NewLocker(mockS3, cfg, "test-task", "", []string{"do-stuff"})

	// Pre-create a stale lock
	staleTime := time.Now().UTC().Add(-10 * time.Minute)
	mockS3.objects[locker.lockPath] = s3Object{
		etag:         `"stale-etag"`,
		lastModified: staleTime,
	}

	_, err := locker.getLock(context.Background())
	if err != nil {
		t.Fatalf("getLock failed for stale lock: %v", err)
	}

	// Verify the new lock is not the stale one
	obj := mockS3.objects[locker.lockPath]
	if obj.etag == `"stale-etag"` {
		t.Error("Stale lock was not replaced")
	}
}

func TestGetLock_WaitQueue_FIFO_ShouldFail(t *testing.T) {
	mockS3 := newMockS3Client()
	cfg := getDefaultConfig() // FIFO is default
	cfg.MaxRetries = 1        // Don't wait forever

	// Our locker
	ourLocker, _ := NewLocker(mockS3, cfg, "test-task", "", []string{"do-stuff"})

	// Pre-create a lock held by someone else
	mockS3.objects[ourLocker.lockPath] = s3Object{
		etag:         `"other-lock"`,
		lastModified: time.Now().UTC(),
	}

	// Pre-create a wait file from an older process (fresher in FIFO terms)
	olderNano := ourLocker.mainStartNano - 1000
	olderPid := "123"
	// Construct the key correctly based on the logic in checkWaitQueue
	waitFilePrefix := filepath.Base(cfg.S3WaitPath + "")
	olderWaitKey := fmt.Sprintf("%s/%s_%s_%s", filepath.Dir(cfg.S3WaitPath), waitFilePrefix, olderPid, "test-task")
	olderContent := fmt.Sprintf("%d %s", olderNano, olderPid)
	mockS3.objects[olderWaitKey] = s3Object{
		content:      []byte(olderContent),
		lastModified: time.Now().UTC(),
	}

	_, err := ourLocker.getLock(context.Background())
	if !errors.Is(err, ErrWaitQueueFresherFound) {
		t.Errorf("Expected ErrWaitQueueFresherFound, but got: %v", err)
	}
}

func TestGetLock_WaitQueue_LIFO_ShouldFail(t *testing.T) {
	mockS3 := newMockS3Client()
	cfg := getDefaultConfig()
	cfg.WaitQueueStrategy = "LIFO"
	cfg.MaxRetries = 1

	// Our locker
	ourLocker, _ := NewLocker(mockS3, cfg, "test-task", "", []string{"do-stuff"})

	// Pre-create a lock held by someone else
	mockS3.objects[ourLocker.lockPath] = s3Object{
		etag:         `"other-lock"`,
		lastModified: time.Now().UTC(),
	}

	// Pre-create a wait file from a newer process (fresher in LIFO terms)
	newerNano := ourLocker.mainStartNano + 1000
	newerPid := "999"
	waitFilePrefix := filepath.Base(cfg.S3WaitPath + "")
	newerWaitKey := fmt.Sprintf("%s/%s_%s_%s", filepath.Dir(cfg.S3WaitPath), waitFilePrefix, newerPid, "test-task")
	newerContent := fmt.Sprintf("%d %s", newerNano, newerPid)
	mockS3.objects[newerWaitKey] = s3Object{
		content:      []byte(newerContent),
		lastModified: time.Now().UTC(),
	}

	_, err := ourLocker.getLock(context.Background())
	if !errors.Is(err, ErrWaitQueueFresherFound) {
		t.Errorf("Expected ErrWaitQueueFresherFound, but got: %v", err)
	}
}

func TestKeepAlive_Intrusion(t *testing.T) {
	mockS3 := newMockS3Client()
	cfg := getDefaultConfig()
	locker, _ := NewLocker(mockS3, cfg, "test-task", "", []string{"do-stuff"})

	// Manually create the lock
	initialEtag := `"initial-etag"`
	mockS3.objects[locker.lockPath] = s3Object{etag: initialEtag, lastModified: time.Now().UTC()}

	// Simulate another process stealing the lock
	go func() {
		time.Sleep(2 * time.Millisecond)
		mockS3.mu.Lock()
		mockS3.objects[locker.lockPath] = s3Object{etag: `"stolen-etag"`, lastModified: time.Now().UTC()}
		mockS3.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := locker.keepAlive(ctx, &initialEtag, time.Now().UTC())

	if !errors.Is(err, ErrLockIntrusion) {
		t.Errorf("Expected ErrLockIntrusion, but got: %v", err)
	}
}

func TestKeepAlive_MaxDuration(t *testing.T) {
	mockS3 := newMockS3Client()
	cfg := getDefaultConfig()
	cfg.MaxLockDuration = 10 * time.Millisecond // Set a short max duration
	locker, _ := NewLocker(mockS3, cfg, "test-task", "", []string{"do-stuff"})

	initialEtag := `"initial-etag"`
	mockS3.objects[locker.lockPath] = s3Object{etag: initialEtag, lastModified: time.Now().UTC()}

	// Lock was "acquired" 15ms ago
	startTime := time.Now().UTC().Add(-15 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := locker.keepAlive(ctx, &initialEtag, startTime)

	if !errors.Is(err, ErrMaxDurationExceeded) {
		t.Errorf("Expected ErrMaxDurationExceeded, but got: %v", err)
	}
}
