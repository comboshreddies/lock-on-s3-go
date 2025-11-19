package main

import (
	"os"
	"testing"
	"time"
)

func createTestConfigFile(content string) (string, error) {
	file, err := os.CreateTemp("", "config_*.conf")
	if err != nil {
		return "", err
	}
	defer file.Close()

	_, err = file.WriteString(content)
	if err != nil {
		return "", err
	}

	return file.Name(), nil
}

func TestLoadConfig_Success(t *testing.T) {
	content := `
BUCKET=test-bucket
S3_LOCK_PATH=test/lock
MAX_LOCK_DURATION_SEC=3600
WAIT_QUEUE_STRATEGY=LIFO
`
	path, err := createTestConfigFile(content)
	if err != nil {
		t.Fatalf("Failed to create test config file: %v", err)
	}
	defer os.Remove(path)

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.Bucket != "test-bucket" {
		t.Errorf("Expected Bucket to be 'test-bucket', got '%s'", cfg.Bucket)
	}
	if cfg.S3LockPath != "test/lock" {
		t.Errorf("Expected S3LockPath to be 'test/lock', got '%s'", cfg.S3LockPath)
	}
	if cfg.MaxLockDuration != 3600*time.Second {
		t.Errorf("Expected MaxLockDuration to be 3600s, got '%s'", cfg.MaxLockDuration)
	}
	if cfg.WaitQueueStrategy != "LIFO" {
		t.Errorf("Expected WaitQueueStrategy to be 'LIFO', got '%s'", cfg.WaitQueueStrategy)
	}
}

func TestLoadConfig_DefaultStrategy(t *testing.T) {
	content := `
BUCKET=test-bucket
S3_LOCK_PATH=test/lock
MAX_LOCK_DURATION_SEC=3600
`
	path, err := createTestConfigFile(content)
	if err != nil {
		t.Fatalf("Failed to create test config file: %v", err)
	}
	defer os.Remove(path)

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.WaitQueueStrategy != "FIFO" {
		t.Errorf("Expected default WaitQueueStrategy to be 'FIFO', got '%s'", cfg.WaitQueueStrategy)
	}
}

func TestLoadConfig_MissingRequired(t *testing.T) {
	content := `
S3_LOCK_PATH=test/lock
MAX_LOCK_DURATION_SEC=3600
`
	path, err := createTestConfigFile(content)
	if err != nil {
		t.Fatalf("Failed to create test config file: %v", err)
	}
	defer os.Remove(path)

	_, err = LoadConfig(path)
	if err == nil {
		t.Error("Expected error for missing BUCKET, but got nil")
	}
}

func TestLoadConfig_InvalidStrategy(t *testing.T) {
	content := `
BUCKET=test-bucket
S3_LOCK_PATH=test/lock
MAX_LOCK_DURATION_SEC=3600
WAIT_QUEUE_STRATEGY=INVALID
`
	path, err := createTestConfigFile(content)
	if err != nil {
		t.Fatalf("Failed to create test config file: %v", err)
	}
	defer os.Remove(path)

	_, err = LoadConfig(path)
	if err == nil {
		t.Error("Expected error for invalid WAIT_QUEUE_STRATEGY, but got nil")
	}
}

func TestLoadConfig_MissingMaxDuration(t *testing.T) {
	content := `
BUCKET=test-bucket
S3_LOCK_PATH=test/lock
`
	path, err := createTestConfigFile(content)
	if err != nil {
		t.Fatalf("Failed to create test config file: %v", err)
	}
	defer os.Remove(path)

	_, err = LoadConfig(path)
	if err == nil {
		t.Error("Expected error for missing MAX_LOCK_DURATION_SEC, but got nil")
	}
}
