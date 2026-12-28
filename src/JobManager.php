<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use InvalidArgumentException;
use JsonException;
use RuntimeException;
use Throwable;
use Valgorithms\Rigmesh\Protocol\Enum\Provenance;
use Valgorithms\Rigmesh\Protocol\Privacy\PrivacySanitizer;

/**
 * Self-contained async durable job queue with bounded sanitized log ring buffers,
 * heartbeats, timeout sweeps, cancellation callbacks, submit listeners, remote peer
 * dispatch tracking, artifact metadata attachment, and optional symlink-safe flock +
 * atomic temp+rename JSON persistence.
 */
final class JobManager
{
    public const string SCHEMA = 'rigmesh.job.v1';
    public const string STORE_SCHEMA = 'rigmesh.job.store.v1';

    public const string STATE_QUEUED = 'queued';
    public const string STATE_RUNNING = 'running';
    public const string STATE_SUCCEEDED = 'succeeded';
    public const string STATE_FAILED = 'failed';
    public const string STATE_CANCELED = 'canceled';
    public const string STATE_TIMED_OUT = 'timed_out';

    /** @var list<string> */
    public const array ALL_STATES = [
        self::STATE_QUEUED,
        self::STATE_RUNNING,
        self::STATE_SUCCEEDED,
        self::STATE_FAILED,
        self::STATE_CANCELED,
        self::STATE_TIMED_OUT,
    ];

    /** @var list<string> */
    public const array TERMINAL_STATES = [
        self::STATE_SUCCEEDED,
        self::STATE_FAILED,
        self::STATE_CANCELED,
        self::STATE_TIMED_OUT,
    ];

    public const int DEFAULT_MAX_LOG_LINES = 200;
    public const int DEFAULT_TIMEOUT_SECONDS = 300;
    public const int DEFAULT_MAX_JOBS = 1_000;
    private const int MAX_LOG_LINE_BYTES = 1_024;
    private const string JOB_ID_PATTERN = '/^[A-Za-z0-9._-]{1,64}$/D';
    private const string WORKLOAD_ID_PATTERN = '/^[A-Za-z0-9._:-]{1,128}$/D';
    private const string TARGET_PEER_PATTERN = '/^[A-Za-z0-9._:-]{1,128}$/D';

    /** @var array<string, array<string, mixed>> */
    private array $jobs = [];

    /**
     * Unsanitized in-memory execution params for queued/running local jobs.
     * Never persisted to disk and never exposed in job summaries.
     *
     * @var array<string, array<string, mixed>>
     */
    private array $executionParams = [];

    /** @var array<string, list<callable(array<string, mixed>): void>> */
    private array $cancelCallbacks = [];

    /** @var list<callable(array<string, mixed>): void> */
    private array $submitListeners = [];

    private readonly ?string $stateFile;

    public function __construct(
        ?string $stateFile = null,
        private readonly int $maxLogLines = self::DEFAULT_MAX_LOG_LINES,
        private readonly int $defaultTimeoutSeconds = self::DEFAULT_TIMEOUT_SECONDS,
        private readonly int $maxJobs = self::DEFAULT_MAX_JOBS,
    ) {
        if ($this->maxLogLines <= 0) {
            throw new InvalidArgumentException('maxLogLines must be positive.');
        }
        if ($this->defaultTimeoutSeconds < 0 || $this->defaultTimeoutSeconds > 86_400) {
            throw new InvalidArgumentException('defaultTimeoutSeconds must be between 0 and 86400.');
        }
        if ($this->maxJobs <= 0) {
            throw new InvalidArgumentException('maxJobs must be positive.');
        }

        if ($stateFile !== null && $stateFile !== '') {
            self::assertNotSymlinkPath($stateFile);
            if (is_dir($stateFile)) {
                throw new InvalidArgumentException('Job state file path must not be a directory.');
            }
            $this->stateFile = $stateFile;
            $this->loadFromDisk();
        } else {
            $this->stateFile = null;
        }
    }

    /**
     * Reload persisted jobs from disk (no-op in memory-only mode).
     */
    public function reload(): void
    {
        if ($this->stateFile !== null) {
            $this->loadFromDisk();
        }
    }

    public function isPersistent(): bool
    {
        return $this->stateFile !== null;
    }

    /**
     * Register a listener invoked after a new job is submitted and persisted.
     *
     * @param callable(array<string, mixed>): void $listener
     */
    public function onSubmit(callable $listener): void
    {
        $this->submitListeners[] = $listener;
    }

    /**
     * Return the oldest queued job summary, skipping any job IDs in $excludeJobIds.
     *
     * @param list<string> $excludeJobIds
     * @return array<string, mixed>|null
     */
    public function nextQueued(array $excludeJobIds = []): ?array
    {
        $excluded = $excludeJobIds === [] ? [] : array_fill_keys($excludeJobIds, true);
        foreach ($this->jobs as $id => $job) {
            if (isset($excluded[$id])) {
                continue;
            }
            if (($job['state'] ?? null) === self::STATE_QUEUED) {
                return $this->summary($job);
            }
        }

        return null;
    }

    /**
     * Submit a new queued job.
     *
     * @param array<string, mixed> $params
     * @return array<string, mixed>
     */
    public function submit(
        string $workloadId,
        array $params = [],
        ?string $jobId = null,
        ?int $timeoutSeconds = null,
        ?int $heartbeatTimeoutSeconds = null,
        ?string $submittedByPeer = null,
        ?string $initialLog = null,
        ?string $provenance = null,
        ?int $nowUnix = null,
        ?string $targetPeer = null,
    ): array {
        $wid = trim($workloadId);
        if (preg_match(self::WORKLOAD_ID_PATTERN, $wid) !== 1) {
            throw new InvalidArgumentException('Invalid workload_id.');
        }

        $id = $jobId !== null && $jobId !== ''
            ? self::validateJobId($jobId)
            : 'job_' . bin2hex(random_bytes(8));

        if (isset($this->jobs[$id])) {
            throw new InvalidArgumentException("Job '{$id}' already exists.");
        }

        $timeout = $timeoutSeconds ?? $this->defaultTimeoutSeconds;
        if ($timeout < 0 || $timeout > 86_400) {
            throw new InvalidArgumentException('timeout_seconds must be between 0 and 86400.');
        }
        $hbTimeout = $heartbeatTimeoutSeconds ?? 0;
        if ($hbTimeout < 0 || $hbTimeout > 86_400) {
            throw new InvalidArgumentException('heartbeat_timeout_seconds must be between 0 and 86400.');
        }

        $resolvedTarget = null;
        if ($targetPeer !== null && trim($targetPeer) !== '') {
            $trimmedTarget = trim($targetPeer);
            if ($trimmedTarget === '.' || $trimmedTarget === '..' || str_contains($trimmedTarget, '..') || preg_match(self::TARGET_PEER_PATTERN, $trimmedTarget) !== 1) {
                throw new InvalidArgumentException('Invalid target_peer.');
            }
            $resolvedTarget = $trimmedTarget;
        }

        $resolvedProv = self::validateProvenance($provenance ?? Provenance::Measured->value);
        $now = $nowUnix ?? time();

        $sanitizedParams = self::sanitizeMetadata($params);
        $sanitizedPeer = $submittedByPeer !== null && $submittedByPeer !== ''
            ? PrivacySanitizer::sanitizeString(substr($submittedByPeer, 0, 128))
            : 'local-ipc';

        $job = [
            'schema' => self::SCHEMA,
            'job_id' => $id,
            'workload_id' => $wid,
            'state' => self::STATE_QUEUED,
            'params' => $sanitizedParams,
            'submitted_by_peer' => $sanitizedPeer,
            'target_peer' => $resolvedTarget,
            'executed_peer_id' => null,
            'remote_job_id' => null,
            'submitted_at_unix' => $now,
            'started_at_unix' => null,
            'heartbeat_at_unix' => null,
            'finished_at_unix' => null,
            'updated_at_unix' => $now,
            'timeout_seconds' => $timeout,
            'heartbeat_timeout_seconds' => $hbTimeout,
            'status_message' => null,
            'error' => null,
            'cancel_reason' => null,
            'result_summary' => null,
            'logs' => [],
            'logs_dropped' => 0,
            'artifacts' => [],
            'provenance' => $resolvedProv,
        ];

        if ($initialLog !== null && trim($initialLog) !== '') {
            $this->pushLogEntry($job, $initialLog, 'info', $now);
        }

        $this->jobs[$id] = $job;
        $this->executionParams[$id] = $params;
        $this->pruneIfNeeded();
        $this->persist();

        $summary = $this->summary($this->jobs[$id]);
        $this->invokeSubmitListeners($summary);

        return $summary;
    }

    /**
     * Transition a queued job to running.
     *
     * @return array<string, mixed>
     */
    public function start(string $jobId, ?string $executedPeerId = null, ?int $nowUnix = null): array
    {
        $job = &$this->requireJob($jobId);
        if ($job['state'] !== self::STATE_QUEUED) {
            throw new RuntimeException("Cannot start job '{$jobId}' from state '{$job['state']}'.");
        }
        $now = $nowUnix ?? time();
        $job['state'] = self::STATE_RUNNING;
        $job['started_at_unix'] = $now;
        $job['heartbeat_at_unix'] = $now;
        $job['updated_at_unix'] = $now;
        if ($executedPeerId !== null && $executedPeerId !== '') {
            $job['executed_peer_id'] = PrivacySanitizer::sanitizeString(substr($executedPeerId, 0, 128));
        }

        $summary = $this->summary($job);
        $this->persist();

        return $summary;
    }

    /**
     * Record the remote peer and remote job ID handling a dispatched job.
     *
     * @return array<string, mixed>
     */
    public function recordRemoteDispatch(
        string $jobId,
        string $executedPeerId,
        string $remoteJobId,
        ?int $nowUnix = null,
    ): array {
        $job = &$this->requireJob($jobId);
        $validatedRemoteId = self::validateJobId($remoteJobId);
        $now = $nowUnix ?? time();
        $job['executed_peer_id'] = PrivacySanitizer::sanitizeString(substr($executedPeerId, 0, 128));
        $job['remote_job_id'] = $validatedRemoteId;
        $job['updated_at_unix'] = $now;

        $summary = $this->summary($job);
        $this->persist();

        return $summary;
    }

    /**
     * Reconcile a local job record from a remote peer's job summary idempotently.
     *
     * @param array<string, mixed> $remoteSummary
     * @return array<string, mixed>
     */
    public function syncFromRemote(string $jobId, array $remoteSummary, ?int $nowUnix = null): array
    {
        $job = &$this->requireJob($jobId);
        $now = $nowUnix ?? time();

        if (is_string($remoteSummary['executed_peer_id'] ?? null) && $remoteSummary['executed_peer_id'] !== '') {
            $job['executed_peer_id'] = PrivacySanitizer::sanitizeString(substr($remoteSummary['executed_peer_id'], 0, 128));
        }
        if (is_string($remoteSummary['job_id'] ?? null) && $remoteSummary['job_id'] !== '') {
            try {
                $job['remote_job_id'] = self::validateJobId($remoteSummary['job_id']);
            } catch (InvalidArgumentException) {
                // Ignore invalid remote job_id rather than corrupting local state.
            }
        }
        if (is_string($remoteSummary['status_message'] ?? null)) {
            $job['status_message'] = self::sanitizeLine($remoteSummary['status_message']);
        }
        if (is_int($remoteSummary['heartbeat_at_unix'] ?? null)) {
            $job['heartbeat_at_unix'] = max((int) ($job['heartbeat_at_unix'] ?? 0), $remoteSummary['heartbeat_at_unix']);
        } else {
            $job['heartbeat_at_unix'] = $now;
        }

        $remoteState = is_string($remoteSummary['state'] ?? null) ? $remoteSummary['state'] : null;
        $localState = (string) $job['state'];
        $fireCancel = false;

        if (!self::isTerminalState($localState) && $remoteState !== null && in_array($remoteState, self::ALL_STATES, true)) {
            if ($remoteState === self::STATE_RUNNING && $localState === self::STATE_QUEUED) {
                $job['state'] = self::STATE_RUNNING;
                $job['started_at_unix'] ??= $now;
            } elseif (self::isTerminalState($remoteState)) {
                $job['state'] = $remoteState;
                $job['finished_at_unix'] = is_int($remoteSummary['finished_at_unix'] ?? null)
                    ? $remoteSummary['finished_at_unix']
                    : $now;
                if ($remoteState === self::STATE_SUCCEEDED && is_array($remoteSummary['result_summary'] ?? null)) {
                    $job['result_summary'] = self::sanitizeMetadata($remoteSummary['result_summary']);
                } elseif ($remoteState === self::STATE_FAILED || $remoteState === self::STATE_TIMED_OUT) {
                    $err = is_string($remoteSummary['error'] ?? null) && $remoteSummary['error'] !== ''
                        ? $remoteSummary['error']
                        : ($remoteState === self::STATE_TIMED_OUT ? 'Remote job timed out.' : 'Remote job failed.');
                    $job['error'] = self::sanitizeLine($err);
                } elseif ($remoteState === self::STATE_CANCELED) {
                    $reason = is_string($remoteSummary['cancel_reason'] ?? null) && $remoteSummary['cancel_reason'] !== ''
                        ? $remoteSummary['cancel_reason']
                        : 'canceled remotely';
                    $job['cancel_reason'] = self::sanitizeLine($reason);
                    $fireCancel = true;
                }
            }
        }

        $job['updated_at_unix'] = $now;
        $summary = $this->summary($job);
        $this->persist();

        if ($fireCancel) {
            unset($this->executionParams[$jobId]);
            $this->invokeCancelCallbacks($jobId, $summary);
        } elseif (self::isTerminalState((string) $job['state'])) {
            unset($this->cancelCallbacks[$jobId], $this->executionParams[$jobId]);
        }

        return $summary;
    }

    /**
     * Update the heartbeat timestamp for a running (or queued) job.
     *
     * @return array<string, mixed>
     */
    public function heartbeat(string $jobId, ?int $nowUnix = null, ?string $statusMessage = null): array
    {
        $job = &$this->requireJob($jobId);
        if (self::isTerminalState((string) $job['state'])) {
            throw new RuntimeException("Cannot heartbeat terminal job '{$jobId}' in state '{$job['state']}'.");
        }
        $now = $nowUnix ?? time();
        $job['heartbeat_at_unix'] = $now;
        $job['updated_at_unix'] = $now;
        if ($statusMessage !== null) {
            $job['status_message'] = self::sanitizeLine($statusMessage);
        }

        $summary = $this->summary($job);
        $this->persist();

        return $summary;
    }

    /**
     * Transition a queued/running job to succeeded.
     *
     * @param array<string, mixed> $resultSummary
     * @return array<string, mixed>
     */
    public function complete(string $jobId, array $resultSummary = [], ?int $nowUnix = null): array
    {
        $job = &$this->requireJob($jobId);
        if (self::isTerminalState((string) $job['state'])) {
            throw new RuntimeException("Cannot complete terminal job '{$jobId}' in state '{$job['state']}'.");
        }
        $now = $nowUnix ?? time();
        $job['state'] = self::STATE_SUCCEEDED;
        $job['finished_at_unix'] = $now;
        $job['updated_at_unix'] = $now;
        $job['result_summary'] = self::sanitizeMetadata($resultSummary);
        unset($this->cancelCallbacks[$jobId], $this->executionParams[$jobId]);

        $summary = $this->summary($job);
        $this->persist();

        return $summary;
    }

    /**
     * Transition a queued/running job to failed.
     *
     * @return array<string, mixed>
     */
    public function fail(string $jobId, string $error, ?int $nowUnix = null): array
    {
        $job = &$this->requireJob($jobId);
        if (self::isTerminalState((string) $job['state'])) {
            throw new RuntimeException("Cannot fail terminal job '{$jobId}' in state '{$job['state']}'.");
        }
        $now = $nowUnix ?? time();
        $job['state'] = self::STATE_FAILED;
        $job['finished_at_unix'] = $now;
        $job['updated_at_unix'] = $now;
        $job['error'] = self::sanitizeLine($error !== '' ? $error : 'Job failed.');
        unset($this->cancelCallbacks[$jobId], $this->executionParams[$jobId]);

        $summary = $this->summary($job);
        $this->persist();

        return $summary;
    }

    /**
     * Register a callback invoked when a job is canceled or times out.
     *
     * @param callable(array<string, mixed>): void $callback
     */
    public function onCancel(string $jobId, callable $callback): void
    {
        $job = $this->requireJob($jobId);
        if ($job['state'] === self::STATE_CANCELED || $job['state'] === self::STATE_TIMED_OUT) {
            try {
                $callback($this->summary($job));
            } catch (Throwable) {
                // Keep cancellation callback isolation consistent.
            }

            return;
        }
        $this->cancelCallbacks[$jobId][] = $callback;
    }

    /**
     * Cancel a non-terminal job and invoke all registered cancellation callbacks.
     * Calling cancel on an already-terminal job returns its current summary with `already_terminal: true`.
     *
     * @return array<string, mixed>
     */
    public function cancel(string $jobId, string $reason = 'canceled', ?int $nowUnix = null): array
    {
        $job = &$this->requireJob($jobId);
        if (self::isTerminalState((string) $job['state'])) {
            return [...$this->summary($job), 'already_terminal' => true];
        }

        $now = $nowUnix ?? time();
        $sanitizedReason = self::sanitizeLine($reason !== '' ? $reason : 'canceled');
        $job['state'] = self::STATE_CANCELED;
        $job['cancel_reason'] = $sanitizedReason;
        $job['finished_at_unix'] = $now;
        $job['updated_at_unix'] = $now;
        $this->pushLogEntry($job, "Canceled: {$sanitizedReason}", 'warn', $now);

        $summary = $this->summary($job);
        unset($this->executionParams[$jobId]);
        $this->persist();
        $this->invokeCancelCallbacks($jobId, $summary);

        return [...$summary, 'already_terminal' => false];
    }

    /**
     * Mark overdue queued/running jobs (wall-clock or heartbeat timeout) as timed_out
     * and fire their cancellation callbacks.
     *
     * @return list<array<string, mixed>>
     */
    public function sweepTimeouts(?int $nowUnix = null): array
    {
        $now = $nowUnix ?? time();
        $timedOutIds = [];
        $summaries = [];

        foreach ($this->jobs as $id => &$job) {
            if (self::isTerminalState((string) $job['state'])) {
                continue;
            }
            $timeoutSec = (int) ($job['timeout_seconds'] ?? 0);
            $hbTimeoutSec = (int) ($job['heartbeat_timeout_seconds'] ?? 0);
            $startedOrSubmitted = (int) ($job['started_at_unix'] ?? $job['submitted_at_unix']);
            $lastBeat = (int) ($job['heartbeat_at_unix'] ?? $startedOrSubmitted);

            $error = null;
            if ($timeoutSec > 0 && ($now - $startedOrSubmitted) >= $timeoutSec) {
                $error = 'Job timed out.';
            } elseif ($job['state'] === self::STATE_RUNNING && $hbTimeoutSec > 0 && ($now - $lastBeat) >= $hbTimeoutSec) {
                $error = 'Job heartbeat timed out.';
            }

            if ($error === null) {
                continue;
            }

            $job['state'] = self::STATE_TIMED_OUT;
            $job['finished_at_unix'] = $now;
            $job['updated_at_unix'] = $now;
            $job['error'] = $error;
            $this->pushLogEntry($job, $error, 'error', $now);
            $timedOutIds[] = $id;
            unset($this->executionParams[$id]);
            $summaries[$id] = $this->summary($job);
        }
        unset($job);

        if ($timedOutIds === []) {
            return [];
        }

        $this->persist();
        $result = [];
        foreach ($timedOutIds as $id) {
            $summary = $summaries[$id];
            $this->invokeCancelCallbacks($id, $summary);
            $result[] = $summary;
        }

        return $result;
    }

    /**
     * Append a sanitized line to a job's bounded log ring buffer.
     *
     * @return array{ok: true, job_id: string, total_retained: int, dropped_count: int}
     */
    public function appendLog(string $jobId, string $line, string $level = 'info', ?int $nowUnix = null): array
    {
        $job = &$this->requireJob($jobId);
        $now = $nowUnix ?? time();
        $this->pushLogEntry($job, $line, $level, $now);
        $job['updated_at_unix'] = $now;
        $total = count($job['logs']);
        $dropped = (int) $job['logs_dropped'];
        $this->persist();

        return [
            'ok' => true,
            'job_id' => $jobId,
            'total_retained' => $total,
            'dropped_count' => $dropped,
        ];
    }

    /**
     * Read bounded sanitized log entries for a job.
     *
     * @return array<string, mixed>
     */
    public function logs(string $jobId, int $limit = self::DEFAULT_MAX_LOG_LINES, int $offset = 0): array
    {
        $job = $this->requireJob($jobId);
        $clampedLimit = max(1, min($this->maxLogLines, $limit));
        $clampedOffset = max(0, $offset);
        /** @var list<array<string, mixed>> $all */
        $all = is_array($job['logs'] ?? null) ? $job['logs'] : [];
        $slice = array_slice($all, $clampedOffset, $clampedLimit);

        return [
            'ok' => true,
            'job_id' => $jobId,
            'state' => $job['state'],
            'lines' => $slice,
            'total_retained' => count($all),
            'dropped_count' => (int) ($job['logs_dropped'] ?? 0),
            'provenance' => $job['provenance'],
        ];
    }

    /**
     * Attach sanitized artifact metadata (compatible with CheckpointSyncService::commitCheckpoint output).
     *
     * @param array<string, mixed> $artifactMeta
     * @return array<string, mixed>
     */
    public function attachArtifacts(string $jobId, array $artifactMeta, ?int $nowUnix = null): array
    {
        $job = &$this->requireJob($jobId);
        $now = $nowUnix ?? time();
        $clean = self::sanitizeMetadata($artifactMeta);

        $record = [
            'attached_at_unix' => $now,
            ...$clean,
        ];
        if (!isset($record['provenance']) || !is_string($record['provenance'])) {
            $record['provenance'] = $job['provenance'];
        } else {
            $record['provenance'] = self::validateProvenance($record['provenance']);
        }
        if (isset($artifactMeta['checkpoint_id']) && is_string($artifactMeta['checkpoint_id']) && !isset($record['kind'])) {
            $record['kind'] = 'checkpoint';
        }

        $job['artifacts'][] = $record;
        $job['updated_at_unix'] = $now;
        $this->persist();

        return $record;
    }

    /**
     * Return sanitized artifact metadata attached to a job.
     *
     * @return array<string, mixed>
     */
    public function artifacts(string $jobId): array
    {
        $job = $this->requireJob($jobId);
        /** @var list<array<string, mixed>> $artifacts */
        $artifacts = is_array($job['artifacts'] ?? null) ? $job['artifacts'] : [];

        return [
            'ok' => true,
            'job_id' => $jobId,
            'state' => $job['state'],
            'artifacts' => $artifacts,
            'count' => count($artifacts),
            'provenance' => $job['provenance'],
        ];
    }

    /**
     * Return a compact summary for a job ID, or null if not found.
     *
     * @return array<string, mixed>|null
     */
    public function status(string $jobId): ?array
    {
        if (!isset($this->jobs[$jobId])) {
            return null;
        }

        return $this->summary($this->jobs[$jobId]);
    }

    /**
     * Return raw (unsanitized) in-memory execution params for a queued/running local job,
     * falling back to the sanitized persisted params once terminal or after a disk reload.
     *
     * @return array<string, mixed>
     */
    public function executionParams(string $jobId): array
    {
        $id = self::validateJobId($jobId);
        if (!isset($this->jobs[$id])) {
            throw new RuntimeException("Job '{$id}' not found.");
        }
        if (array_key_exists($id, $this->executionParams)) {
            return $this->executionParams[$id];
        }

        return is_array($this->jobs[$id]['params'] ?? null) ? $this->jobs[$id]['params'] : [];
    }

    /**
     * @return array<string, mixed>|null
     */
    public function get(string $jobId): ?array
    {
        return $this->status($jobId);
    }

    /**
     * List compact job summaries ordered newest-first, optionally filtered by state.
     *
     * @return list<array<string, mixed>>
     */
    public function list(?string $state = null, int $limit = 100): array
    {
        if ($state !== null && $state !== '' && !in_array($state, self::ALL_STATES, true)) {
            throw new InvalidArgumentException("Invalid job state filter: '{$state}'.");
        }
        $clampedLimit = max(1, min(1_000, $limit));
        $items = [];
        foreach (array_reverse($this->jobs, true) as $job) {
            if ($state !== null && $state !== '' && $job['state'] !== $state) {
                continue;
            }
            $items[] = $this->summary($job);
            if (count($items) >= $clampedLimit) {
                break;
            }
        }

        return $items;
    }

    public static function validateJobId(string $jobId): string
    {
        $trimmed = trim($jobId);
        if ($trimmed === '.' || $trimmed === '..' || preg_match(self::JOB_ID_PATTERN, $trimmed) !== 1) {
            throw new InvalidArgumentException('Invalid job_id.');
        }

        return $trimmed;
    }

    public static function isTerminalState(string $state): bool
    {
        return in_array($state, self::TERMINAL_STATES, true);
    }

    /**
     * @return array<string, mixed>
     */
    private function &requireJob(string $jobId): array
    {
        $id = self::validateJobId($jobId);
        if (!isset($this->jobs[$id])) {
            throw new RuntimeException("Job '{$id}' not found.");
        }

        return $this->jobs[$id];
    }

    /**
     * @param array<string, mixed> $job
     */
    private function pushLogEntry(array &$job, string $line, string $level, int $nowUnix): void
    {
        $safeLevel = in_array(strtolower($level), ['debug', 'info', 'warn', 'error'], true)
            ? strtolower($level)
            : 'info';
        $entry = [
            'ts_unix' => $nowUnix,
            'level' => $safeLevel,
            'message' => self::sanitizeLine($line),
        ];
        if (!isset($job['logs']) || !is_array($job['logs'])) {
            $job['logs'] = [];
        }
        $job['logs'][] = $entry;
        while (count($job['logs']) > $this->maxLogLines) {
            array_shift($job['logs']);
            $job['logs_dropped'] = (int) ($job['logs_dropped'] ?? 0) + 1;
        }
    }

    /**
     * @param array<string, mixed> $job
     * @return array<string, mixed>
     */
    private function summary(array $job): array
    {
        $logs = is_array($job['logs'] ?? null) ? $job['logs'] : [];
        $artifacts = is_array($job['artifacts'] ?? null) ? $job['artifacts'] : [];

        return [
            'schema' => self::SCHEMA,
            'job_id' => $job['job_id'],
            'workload_id' => $job['workload_id'],
            'state' => $job['state'],
            'params' => $job['params'],
            'submitted_by_peer' => $job['submitted_by_peer'],
            'target_peer' => $job['target_peer'] ?? null,
            'executed_peer_id' => $job['executed_peer_id'],
            'remote_job_id' => $job['remote_job_id'] ?? null,
            'submitted_at_unix' => $job['submitted_at_unix'],
            'started_at_unix' => $job['started_at_unix'],
            'heartbeat_at_unix' => $job['heartbeat_at_unix'],
            'finished_at_unix' => $job['finished_at_unix'],
            'updated_at_unix' => $job['updated_at_unix'],
            'timeout_seconds' => $job['timeout_seconds'],
            'heartbeat_timeout_seconds' => $job['heartbeat_timeout_seconds'],
            'status_message' => $job['status_message'],
            'error' => $job['error'],
            'cancel_reason' => $job['cancel_reason'],
            'result_summary' => $job['result_summary'],
            'log_count' => count($logs),
            'logs_dropped' => (int) ($job['logs_dropped'] ?? 0),
            'artifact_count' => count($artifacts),
            'provenance' => $job['provenance'],
        ];
    }

    /**
     * @param array<string, mixed> $summary
     */
    private function invokeSubmitListeners(array $summary): void
    {
        foreach ($this->submitListeners as $listener) {
            try {
                $listener($summary);
            } catch (Throwable) {
                // Listener failures must not break job submission.
            }
        }
    }

    /**
     * @param array<string, mixed> $summary
     */
    private function invokeCancelCallbacks(string $jobId, array $summary): void
    {
        $callbacks = $this->cancelCallbacks[$jobId] ?? [];
        unset($this->cancelCallbacks[$jobId]);
        foreach ($callbacks as $cb) {
            try {
                $cb($summary);
            } catch (Throwable) {
                // One callback failure must not block remaining cancellation hooks.
            }
        }
    }

    private function pruneIfNeeded(): void
    {
        while (count($this->jobs) > $this->maxJobs) {
            $dropId = null;
            foreach ($this->jobs as $id => $job) {
                if (self::isTerminalState((string) $job['state'])) {
                    $dropId = $id;
                    break;
                }
            }
            if ($dropId === null) {
                break;
            }
            unset($this->jobs[$dropId], $this->cancelCallbacks[$dropId], $this->executionParams[$dropId]);
        }
    }

    private function loadFromDisk(): void
    {
        if ($this->stateFile === null) {
            return;
        }
        self::assertNotSymlinkPath($this->stateFile);
        if (!file_exists($this->stateFile)) {
            $this->jobs = [];

            return;
        }

        $lockPath = $this->lockFilePath();
        self::assertNotSymlinkPath($lockPath);
        $lockFh = null;
        if (file_exists($lockPath)) {
            $lockFh = @fopen($lockPath, 'rb');
            if (is_resource($lockFh)) {
                @flock($lockFh, LOCK_SH);
            }
        }

        try {
            $raw = @file_get_contents($this->stateFile);
            if ($raw === false || trim($raw) === '') {
                $this->jobs = [];

                return;
            }
            $data = json_decode($raw, true, 32, JSON_THROW_ON_ERROR);
            if (!is_array($data) || ($data['schema'] ?? null) !== self::STORE_SCHEMA || !is_array($data['jobs'] ?? null)) {
                throw new RuntimeException('Corrupt or unsupported job state file.');
            }
            $loaded = [];
            foreach ($data['jobs'] as $id => $job) {
                if (!is_string($id) || !is_array($job)) {
                    continue;
                }
                if (preg_match(self::JOB_ID_PATTERN, $id) !== 1 || $id === '.' || $id === '..') {
                    continue;
                }
                if (!in_array($job['state'] ?? null, self::ALL_STATES, true)) {
                    continue;
                }
                $loaded[$id] = $job;
            }
            $this->jobs = $loaded;
            foreach (array_keys($this->executionParams) as $id) {
                if (!isset($loaded[$id]) || self::isTerminalState((string) $loaded[$id]['state'])) {
                    unset($this->executionParams[$id]);
                }
            }
        } catch (JsonException $e) {
            throw new RuntimeException('Failed to parse job state file.', 0, $e);
        } finally {
            if (is_resource($lockFh)) {
                @flock($lockFh, LOCK_UN);
                fclose($lockFh);
            }
        }
    }

    private function persist(): void
    {
        if ($this->stateFile === null) {
            return;
        }

        $dir = dirname($this->stateFile);
        if (!is_dir($dir)) {
            if (is_link($dir)) {
                throw new RuntimeException('Job state directory must not be a symlink.');
            }
            if (!@mkdir($dir, 0700, true) && !is_dir($dir)) {
                throw new RuntimeException('Unable to create job state directory.');
            }
            if (PHP_OS_FAMILY !== 'Windows') {
                @chmod($dir, 0700);
            }
        }
        self::assertNotSymlinkPath($this->stateFile);

        $lockPath = $this->lockFilePath();
        self::assertNotSymlinkPath($lockPath);
        $lockFh = @fopen($lockPath, 'c+b');
        if (!is_resource($lockFh)) {
            throw new RuntimeException('Unable to open job state lock file.');
        }

        $posix = PHP_OS_FAMILY !== 'Windows';
        if ($posix) {
            @chmod($lockPath, 0600);
        }

        if (!@flock($lockFh, LOCK_EX)) {
            fclose($lockFh);

            throw new RuntimeException('Unable to lock job state file.');
        }

        $tmp = $this->stateFile . '.' . bin2hex(random_bytes(6)) . '.tmp';
        $oldUmask = $posix ? umask(0077) : null;
        try {
            $payload = json_encode([
                'schema' => self::STORE_SCHEMA,
                'updated_at_unix' => time(),
                'jobs' => $this->jobs,
            ], JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR) . "\n";

            if (@file_put_contents($tmp, $payload) !== strlen($payload)) {
                @unlink($tmp);

                throw new RuntimeException('Unable to write temporary job state file.');
            }
            if ($posix) {
                @chmod($tmp, 0600);
            }
            self::assertNotSymlinkPath($this->stateFile);
            if (!@rename($tmp, $this->stateFile)) {
                @unlink($tmp);

                throw new RuntimeException('Unable to replace job state file.');
            }
        } finally {
            if ($oldUmask !== null) {
                umask($oldUmask);
            }
            @flock($lockFh, LOCK_UN);
            fclose($lockFh);
        }
    }

    private function lockFilePath(): string
    {
        return (string) $this->stateFile . '.lock';
    }

    private static function assertNotSymlinkPath(string $path): void
    {
        $trimmed = rtrim($path, "\\/");
        if ($trimmed === '') {
            throw new InvalidArgumentException('Job state path must not be empty.');
        }
        if (is_link($trimmed)) {
            throw new RuntimeException('Refusing symlink path for job state storage.');
        }
        $parent = dirname($trimmed);
        if ($parent !== '' && $parent !== $trimmed && is_link($parent)) {
            throw new RuntimeException('Refusing symlink parent directory for job state storage.');
        }
    }

    private static function sanitizeLine(string $line): string
    {
        $single = trim((string) str_replace(["\r", "\n"], ' ', $line));
        $sanitized = PrivacySanitizer::sanitizeString($single);
        if (strlen($sanitized) > self::MAX_LOG_LINE_BYTES) {
            return substr($sanitized, 0, self::MAX_LOG_LINE_BYTES);
        }

        return $sanitized;
    }

    /**
     * @param array<array-key, mixed> $meta
     * @return array<array-key, mixed>
     */
    private static function sanitizeMetadata(array $meta): array
    {
        $sanitized = PrivacySanitizer::sanitizeArray($meta);
        foreach ($sanitized as $k => $v) {
            if (!is_string($k)) {
                continue;
            }
            $lower = strtolower(trim($k));
            if (in_array($lower, ['local_path', 'host_path', 'root_path', 'absolute_path', 'file_path', 'state_file'], true)) {
                $sanitized[$k] = PrivacySanitizer::REDACTED;
                continue;
            }
            if (is_array($v)) {
                $sanitized[$k] = self::sanitizeMetadata($v);
            }
        }

        return $sanitized;
    }

    private static function validateProvenance(string $value): string
    {
        $parsed = Provenance::tryFrom(strtolower(trim($value)));
        if ($parsed === null) {
            throw new InvalidArgumentException("Invalid provenance value: '{$value}'.");
        }

        return $parsed->value;
    }
}
