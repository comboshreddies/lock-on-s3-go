# S3 Distributed Lock (`lock-on-s3-go`)

A robust command-line tool written in Go to acquire a distributed lock using an object in an AWS S3 bucket. It executes a protected command only after the lock is acquired and ensures the lock is released once the command finishes.

This tool is designed for scenarios like CI/CD pipelines where you need to ensure that only one process (e.g., a deployment) runs at a time for a given environment.

## Features

*   **Distributed Locking:** Safely acquire a lock using an S3 object, preventing multiple processes from running simultaneously.
*   **Stale Lock Detection:** Automatically detects and removes "stale" locks that were not properly released.
*   **Keep-Alive Mechanism:** Actively refreshes the lock to signify that the process is still alive, with configurable retry logic.
*   **Max Duration Enforcement:** Automatically releases the lock after a configurable maximum duration to prevent indefinite locks.
*   **Configurable Wait Queue:** When multiple jobs are waiting for a lock, the behavior is configurable:
    *   **FIFO (First-In, First-Out):** A fair queue where the job that has been waiting the longest gets priority (default).
    *   **LIFO (Last-In, First-Out):** The most recent job gets priority, and older jobs in the queue will terminate. Ideal for deployment pipelines where only the newest code should be deployed.
*   **Robust Verification:** Includes multiple layers of verification to ensure lock stability and detect potential race conditions or lock intrusion.
*   **Audit Trail:** Creates a persistent object in S3 upon every successful lock acquisition for a complete audit history.
*   **Fine-Grained Exit Codes:** Returns specific exit codes for different success and failure modes, making it easy to debug in automated scripts.
*   **Unlock Command:** Provides a command to forcibly remove a lock if manual intervention is needed.

## Configuration

The tool is configured via a `.conf` file. An example file with detailed explanations for each parameter is provided in `lock_on_s3.conf.example`.

Key parameters include:
*   `BUCKET`: The S3 bucket to use.
*   `S3_LOCK_PATH`: The path prefix for the lock object.
*   `MAX_LOCK_DURATION_SEC`: The maximum time a lock can be held.
*   `WAIT_QUEUE_STRATEGY`: The wait queue behavior (`FIFO` or `LIFO`).

## Usage

### Locking a Command

To run a command under a lock, provide the configuration file, a task name, and the command to execute.

```sh
# Syntax:
# ./lock-on-s3-go <config-file> <task-name> <command> [args...]

# Example: Run a deployment script
./lock-on-s3-go deploy.conf my-app-deploy ./scripts/deploy.sh --production
```

You can also use a suffix for multi-stage locking:
```sh
# The suffix "build" will be appended to the S3_LOCK_PATH
./lock-on-s3-go deploy.conf my-app-deploy -suffix="_build" ./scripts/build.sh
```

### Forcibly Unlocking

To manually remove a lock, use the `unlock` command. **Warning:** This is a dangerous operation that can break lock isolation and should only be used to clean up a stuck lock.

```sh
# Syntax:
# ./lock-on-s3-go <config-file> <task-name> unlock

# Example:
./lock-on-s3-go deploy.conf my-app-deploy unlock
```

## Building from Source

You can build the binary from the source code using the Go toolchain.

```sh
go build .
```
This will create a `lock-on-s3-go` executable in the current directory.
