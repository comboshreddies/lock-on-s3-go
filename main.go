package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	ExitSuccess               = 0
	ExitGeneralError          = 1
	ExitInvalidArgs           = 2
	ExitConfigError           = 3
	ExitAWSConfigError        = 4
	ExitLockerInitError       = 5
	ExitLockAcquisitionFailure = 10
	ExitMaxRetriesExceeded    = 11
	ExitLockIntrusion         = 12
	ExitMaxDurationExceeded   = 13
	ExitKeepAliveFailure      = 14
	ExitWaitQueueFresherFound = 15
	ExitCommandStartFailure   = 20
	ExitSignal                = 99
)

func main() {
	// Set up logging
	log.SetOutput(os.Stdout)
	log.SetFlags(0) // We will format the timestamp ourselves

	// 1. Parse command-line arguments
	if len(os.Args) < 3 {
		fmt.Println("Usage: lock-on-s3 <config-file> <task-name> (<command> [args...]|unlock)")
		os.Exit(ExitInvalidArgs)
	}

	configFile := os.Args[1]
	taskName := os.Args[2]
	command := os.Args[3:]
	suffix := flag.String("suffix", "", "Optional suffix for the lock path")
	flag.Parse()

	// 2. Load configuration
	cfg, err := LoadConfig(configFile)
	if err != nil {
		log.Printf("Error loading config: %v", err)
		os.Exit(ExitConfigError)
	}

	// 3. Initialize AWS S3 client
	awsOpts := []func(*awsconfig.LoadOptions) error{}
	if cfg.AWSRegion != "" {
		awsOpts = append(awsOpts, awsconfig.WithRegion(cfg.AWSRegion))
	}
	if cfg.AWSProfile != "" {
		awsOpts = append(awsOpts, awsconfig.WithSharedConfigProfile(cfg.AWSProfile))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(), awsOpts...)
	if err != nil {
		log.Printf("Unable to load AWS SDK config, %v", err)
		os.Exit(ExitAWSConfigError)
	}
	s3Client := s3.NewFromConfig(awsCfg)

	// 4. Create the locker
	locker, err := NewLocker(s3Client, cfg, taskName, *suffix, command)
	if err != nil {
		log.Printf("Failed to initialize locker: %v", err)
		os.Exit(ExitLockerInitError)
	}

	// 5. Execute command or unlock
	if len(command) > 0 && command[0] == "unlock" {
		if err := locker.RemoveLock(context.Background()); err != nil {
			handleError(err)
		}
		log.Printf("Lock removed successfully.")
		os.Exit(ExitSuccess)
	}

	if len(command) == 0 {
		fmt.Println("Usage: lock-on-s3 <config-file> <task-name> (<command> [args...]|unlock)")
		os.Exit(ExitInvalidArgs)
	}

	if err := locker.Run(context.Background()); err != nil {
		handleError(err)
	}

	log.Printf("Process completed successfully.")
}

func handleError(err error) {
	log.Printf("Application exited with error: %v", err)
	if errors.Is(err, ErrMaxRetriesExceeded) || errors.Is(err, ErrWaitQueueFresherFound) {
		os.Exit(ExitLockAcquisitionFailure)
	}
	if errors.Is(err, ErrLockIntrusion) {
		os.Exit(ExitLockIntrusion)
	}
	if errors.Is(err, ErrMaxDurationExceeded) {
		os.Exit(ExitMaxDurationExceeded)
	}
	if errors.Is(err, ErrKeepAliveFailed) {
		os.Exit(ExitKeepAliveFailure)
	}
	if errors.Is(err, ErrProcessTerminatedBySignal) {
		os.Exit(ExitSignal)
	}
	if errors.Is(err, ErrCommandStartFailed) {
		os.Exit(ExitCommandStartFailure)
	}
	os.Exit(ExitGeneralError)
}
