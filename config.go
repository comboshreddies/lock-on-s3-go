package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all configuration parameters for the application.
type Config struct {
	Bucket                     string
	S3LockPath                 string
	S3WaitPath                 string
	S3LockAchievedPath         string
	MaxLockDuration            time.Duration
	LockStale                  time.Duration
	LockLoopSleep              time.Duration
	LockVerifyDelay            time.Duration
	KeepaliveLoopSleep         time.Duration
	MaxRetries                 int
	GracefulShutdownTimeout    time.Duration
	ExpBackoffCoef             float64
	WaitStaleTime              time.Duration
	ClientsTimeInSync          bool
	AWSRegion                  string
	AWSProfile                 string
	WaitQueueStrategy          string
}

// LoadConfig reads and parses the configuration file at the given path.
func LoadConfig(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("failed to open config file: %w", err)
	}
	defer file.Close()

	// Default values
	cfg := &Config{
		WaitQueueStrategy: "FIFO", // Default to fair, first-in-first-out
	}

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}

		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])

		switch key {
		case "BUCKET":
			cfg.Bucket = value
		case "S3_LOCK_PATH":
			cfg.S3LockPath = value
		case "S3_WAIT_PATH":
			cfg.S3WaitPath = value
		case "S3_LOCK_ACHIEVED_PATH":
			cfg.S3LockAchievedPath = value
		case "MAX_LOCK_DURATION_SEC":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.MaxLockDuration = time.Duration(i) * time.Second
			}
		case "LOCK_STALE_SEC":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.LockStale = time.Duration(i) * time.Second
			}
		case "LOCK_LOOP_SLEEP_SEC":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.LockLoopSleep = time.Duration(i) * time.Second
			}
		case "LOCK_VERIFY_DELAY_SEC":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.LockVerifyDelay = time.Duration(i) * time.Second
			}
		case "KEEPALIVE_LOOP_SLEEP_SEC":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.KeepaliveLoopSleep = time.Duration(i) * time.Second
			}
		case "MAX_RETRIES":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.MaxRetries = i
			}
		case "GRACEFUL_SHUTDOWN_TIMEOUT_SEC":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.GracefulShutdownTimeout = time.Duration(i) * time.Second
			}
		case "EXP_BACKOFF_COEF":
			if f, err := strconv.ParseFloat(value, 64); err == nil {
				cfg.ExpBackoffCoef = f
			}
		case "WAIT_STALE_TIME_SEC":
			if i, err := strconv.Atoi(value); err == nil {
				cfg.WaitStaleTime = time.Duration(i) * time.Second
			}
		case "CLIENTS_TIME_IN_SYNC":
			cfg.ClientsTimeInSync = (value == "1")
		case "AWS_REGION":
			cfg.AWSRegion = value
		case "AWS_PROFILE":
			cfg.AWSProfile = value
		case "WAIT_QUEUE_STRATEGY":
			cfg.WaitQueueStrategy = value
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading config file: %w", err)
	}

	// Basic validation
	if cfg.Bucket == "" || cfg.S3LockPath == "" {
		return nil, fmt.Errorf("BUCKET and S3_LOCK_PATH must be set in config file")
	}
	if cfg.MaxLockDuration <= 0 {
		return nil, fmt.Errorf("MAX_LOCK_DURATION_SEC must be set to a positive integer in config file")
	}
	if cfg.WaitQueueStrategy != "FIFO" && cfg.WaitQueueStrategy != "LIFO" {
		return nil, fmt.Errorf("WAIT_QUEUE_STRATEGY must be either 'FIFO' or 'LIFO'")
	}

	return cfg, nil
}
