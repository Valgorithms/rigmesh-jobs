<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use InvalidArgumentException;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use Throwable;

/**
 * Coordinates bounded-concurrency execution of queued JobManager jobs across local
 * registered runners and an optional RemoteJobForwarderInterface, with periodic
 * timeout sweeping and graceful shutdown cancellation.
 */
final class JobDispatcher
{
    /** @var array<string, true> */
    private array $running = [];
    private ?TimerInterface $sweepTimer = null;
    private bool $started = false;

    public function __construct(
        private readonly JobManager $jobs,
        private readonly RunnerRegistry $registry,
        private readonly LoopInterface $loop,
        private readonly ?RemoteJobForwarderInterface $remoteForwarder = null,
        private readonly string $localPeerId = 'local',
        private readonly int $maxConcurrency = 2,
        private readonly float $timeoutSweepIntervalSeconds = 1.0,
        private readonly bool $failUnroutable = true,
    ) {
        if ($this->maxConcurrency < 1) {
            throw new InvalidArgumentException('maxConcurrency must be at least 1.');
        }
        if (!is_finite($this->timeoutSweepIntervalSeconds) || $this->timeoutSweepIntervalSeconds <= 0.0) {
            throw new InvalidArgumentException('timeoutSweepIntervalSeconds must be positive.');
        }
    }

    public function jobManager(): JobManager
    {
        return $this->jobs;
    }

    public function registry(): RunnerRegistry
    {
        return $this->registry;
    }

    public function isRunning(): bool
    {
        return $this->started;
    }

    /**
     * @return list<string>
     */
    public function registeredWorkloads(): array
    {
        return $this->registry->workloads();
    }

    public function start(): void
    {
        if ($this->started) {
            return;
        }
        $this->started = true;

        $this->jobs->onSubmit(function (): void {
            if ($this->started) {
                $this->loop->futureTick(fn () => $this->pump());
            }
        });

        $this->sweepTimer = $this->loop->addPeriodicTimer($this->timeoutSweepIntervalSeconds, function (): void {
            $this->jobs->sweepTimeouts();
            if ($this->started) {
                $this->pump();
            }
        });

        $this->pump();
    }

    public function stop(string $reason = 'dispatcher stopped'): void
    {
        if (!$this->started) {
            return;
        }
        $this->started = false;

        if ($this->sweepTimer !== null) {
            $this->loop->cancelTimer($this->sweepTimer);
            $this->sweepTimer = null;
        }

        foreach (array_keys($this->running) as $jobId) {
            try {
                $this->jobs->cancel($jobId, $reason);
            } catch (Throwable) {
                // Continue canceling remaining active jobs.
            }
        }
    }

    public function pump(): void
    {
        if (!$this->started) {
            return;
        }

        while (count($this->running) < $this->maxConcurrency) {
            $job = $this->jobs->nextQueued(array_keys($this->running));
            if ($job === null) {
                break;
            }

            $jobId = (string) $job['job_id'];
            $workloadId = (string) $job['workload_id'];
            $targetPeer = is_string($job['target_peer'] ?? null) && $job['target_peer'] !== ''
                ? $job['target_peer']
                : null;

            // 1. Explicit remote target_peer routing.
            if ($targetPeer !== null && $targetPeer !== $this->localPeerId) {
                if ($this->remoteForwarder === null) {
                    $this->jobs->fail($jobId, "No remote job forwarder configured for target peer '{$targetPeer}'.");
                    continue;
                }
                $resolvedPeer = $this->remoteForwarder->canDispatch($workloadId, $targetPeer);
                if ($resolvedPeer === null) {
                    $this->jobs->fail($jobId, "Target peer '{$targetPeer}' is not trusted or has no configured endpoint.");
                    continue;
                }
                $this->dispatchRemote($job, $resolvedPeer);
                continue;
            }

            // 2. Local registered runner.
            $runner = $this->registry->get($workloadId);
            if ($runner !== null) {
                $this->dispatchLocal($job, $runner);
                continue;
            }

            // 3. Fallback to remote forwarder if available.
            if ($this->remoteForwarder !== null) {
                $resolvedPeer = $this->remoteForwarder->canDispatch($workloadId, null);
                if ($resolvedPeer !== null) {
                    $this->dispatchRemote($job, $resolvedPeer);
                    continue;
                }
            }

            // 4. Unroutable workload.
            if ($this->failUnroutable) {
                $this->jobs->fail($jobId, "No runner registered for workload: {$workloadId}");
            } else {
                break;
            }
        }
    }

    /**
     * @return array<string, mixed>
     */
    public function stats(): array
    {
        return [
            'started' => $this->started,
            'local_peer_id' => $this->localPeerId,
            'running_count' => count($this->running),
            'max_concurrency' => $this->maxConcurrency,
            'registered_workloads' => $this->registry->workloads(),
        ];
    }

    /**
     * @param array<string, mixed> $job
     */
    private function dispatchLocal(array $job, JobRunnerInterface $runner): void
    {
        $jobId = (string) $job['job_id'];
        $this->running[$jobId] = true;
        $this->jobs->start($jobId, $this->localPeerId);

        $context = $this->buildContext($job, $this->jobs->executionParams($jobId));

        try {
            $promise = $runner->execute($context);
        } catch (Throwable $e) {
            $this->finishFailure($jobId, $e);

            return;
        }

        $promise->then(
            function (mixed $result) use ($jobId): void {
                $summary = is_array($result) ? $result : [];
                $this->finishSuccess($jobId, $summary);
            },
            function (Throwable $e) use ($jobId): void {
                $this->finishFailure($jobId, $e);
            },
        );
    }

    /**
     * @param array<string, mixed> $job
     */
    private function dispatchRemote(array $job, string $peerId): void
    {
        $jobId = (string) $job['job_id'];
        $this->running[$jobId] = true;
        $this->jobs->start($jobId, $peerId);

        $context = $this->buildContext($job);

        try {
            /** @var RemoteJobForwarderInterface $forwarder */
            $forwarder = $this->remoteForwarder;
            $promise = $forwarder->dispatch($peerId, $context);
        } catch (Throwable $e) {
            $this->finishFailure($jobId, $e);

            return;
        }

        $promise->then(
            function (mixed $result) use ($jobId): void {
                $summary = is_array($result) ? $result : [];
                $this->finishSuccess($jobId, $summary);
            },
            function (Throwable $e) use ($jobId): void {
                $this->finishFailure($jobId, $e);
            },
        );
    }

    /**
     * @param array<string, mixed> $job
     * @param array<string, mixed>|null $paramsOverride
     */
    private function buildContext(array $job, ?array $paramsOverride = null): JobExecutionContext
    {
        return new JobExecutionContext(
            jobId: (string) $job['job_id'],
            workloadId: (string) $job['workload_id'],
            params: $paramsOverride ?? (is_array($job['params'] ?? null) ? $job['params'] : []),
            timeoutSeconds: (int) ($job['timeout_seconds'] ?? JobManager::DEFAULT_TIMEOUT_SECONDS),
            heartbeatTimeoutSeconds: (int) ($job['heartbeat_timeout_seconds'] ?? 0),
            submittedByPeer: (string) ($job['submitted_by_peer'] ?? 'local-ipc'),
            jobs: $this->jobs,
        );
    }

    /**
     * @param array<string, mixed> $summary
     */
    private function finishSuccess(string $jobId, array $summary): void
    {
        unset($this->running[$jobId]);
        $current = $this->jobs->status($jobId);
        if ($current !== null && !JobManager::isTerminalState((string) $current['state'])) {
            $this->jobs->complete($jobId, $summary);
        }
        if ($this->started) {
            $this->loop->futureTick(fn () => $this->pump());
        }
    }

    private function finishFailure(string $jobId, Throwable $e): void
    {
        unset($this->running[$jobId]);
        $current = $this->jobs->status($jobId);
        if ($current !== null && !JobManager::isTerminalState((string) $current['state'])) {
            $this->jobs->fail($jobId, $e->getMessage());
        }
        if ($this->started) {
            $this->loop->futureTick(fn () => $this->pump());
        }
    }
}
