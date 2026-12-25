# rigmesh-jobs

Allowlisted local and remote job execution runner, dispatcher, cross-OS process supervisor, and durable job queue for **rigmesh** (PHP 8.6 + ReactPHP).

## Overview

`rigmesh-jobs` turns rigmesh's durable job queue (`JobManager`) into a complete execution pipeline:

- **`JobManager`**: Durable JSON-persisted job queue with bounded sanitized log ring buffers, heartbeats, timeout sweeps, cancellation callbacks, artifact metadata attachment, `onSubmit()` listeners, `nextQueued()` FIFO scheduling, `target_peer` routing, `recordRemoteDispatch()`, and `syncFromRemote()`.
- **`CommandSpec` & `JobManifestLoader`**: Strict allowlisted executable definitions loaded from `rigmesh.jobs.manifest.v1` JSON files (no arbitrary shell commands, no unknown flags, no path traversal, symlink-safe).
- **`AllowlistedProcessRunner`**: Cross-OS non-blocking child process runner using array-form `proc_open(..., ['bypass_shell' => true])` with isolated temp-file stdout/stderr tailing on a ReactPHP periodic timer (safe on both Windows and POSIX — no `pcntl`, no non-blocking anonymous pipes). Kills entire process trees on cancel/timeout (`taskkill /T /F` on Windows, `SIGTERM`/`proc_terminate` on POSIX).
- **`RunnerRegistry`**: Maps workload IDs to local `JobRunnerInterface` implementations or `CommandSpec` entries.
- **`TcpRemoteJobForwarder`**: Dispatches jobs to paired trusted peers over encrypted RM01 TCP (`job.submit`), polls `job.status` + `job.logs` to mirror progress/logs locally, attaches `job.artifacts`, and propagates `job.cancel`.
- **`JobDispatcher`**: Coordinates bounded-concurrency local execution, remote peer forwarding, timeout sweeping, and clean shutdown.

## Security Model

- Default-deny: only explicitly registered workloads execute.
- No shell interpolation: `proc_open` always receives an argv array with `bypass_shell => true`.
- Strict parameter validation: rejects NUL/`\r`/`\n`, `..`, leading `-` values, and unknown parameter keys when `strictParams` is true.
- Privacy sanitization: all logs, errors, parameters, and artifact metadata pass through `PrivacySanitizer`.
- Symlink refusal on job state storage, manifests, and working directories.

## Usage

```php
use React\EventLoop\Loop;
use Valgorithms\Rigmesh\Jobs\CommandSpec;
use Valgorithms\Rigmesh\Jobs\JobDispatcher;
use Valgorithms\Rigmesh\Jobs\JobManager;
use Valgorithms\Rigmesh\Jobs\RunnerRegistry;

$loop = Loop::get();
$jobs = new JobManager('/path/to/jobs.json');
$registry = new RunnerRegistry();
$registry->registerCommand(new CommandSpec(
    workloadId: 'byond.check',
    argv: [PHP_BINARY, '-v'],
    maxTimeoutSeconds: 60,
), $loop);

$dispatcher = new JobDispatcher($jobs, $registry, $loop, maxConcurrency: 2);
$dispatcher->start();

$jobs->submit('byond.check');
$loop->run();
```

## Verification

```bash
composer install
composer test
```

## License

MIT — see [LICENSE](LICENSE).
