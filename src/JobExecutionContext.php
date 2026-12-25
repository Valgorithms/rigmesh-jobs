<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

/**
 * Execution handle passed to local job runners and remote job forwarders.
 */
final class JobExecutionContext
{
    private bool $canceled = false;

    /**
     * @param array<string, mixed> $params
     */
    public function __construct(
        public readonly string $jobId,
        public readonly string $workloadId,
        public readonly array $params,
        public readonly int $timeoutSeconds,
        public readonly int $heartbeatTimeoutSeconds,
        public readonly string $submittedByPeer,
        private readonly JobManager $jobs,
    ) {
    }

    public function log(string $line, string $level = 'info'): void
    {
        if (trim($line) === '') {
            return;
        }
        $this->jobs->appendLog($this->jobId, $line, $level);
    }

    public function heartbeat(?string $statusMessage = null): void
    {
        $current = $this->jobs->status($this->jobId);
        if ($current === null || JobManager::isTerminalState((string) $current['state'])) {
            return;
        }
        $this->jobs->heartbeat($this->jobId, statusMessage: $statusMessage);
    }

    /**
     * @param array<string, mixed> $artifactMeta
     * @return array<string, mixed>
     */
    public function attachArtifact(array $artifactMeta): array
    {
        return $this->jobs->attachArtifacts($this->jobId, $artifactMeta);
    }

    /**
     * @return array<string, mixed>
     */
    public function recordRemoteDispatch(string $executedPeerId, string $remoteJobId): array
    {
        return $this->jobs->recordRemoteDispatch($this->jobId, $executedPeerId, $remoteJobId);
    }

    /**
     * @param array<string, mixed> $remoteSummary
     * @return array<string, mixed>
     */
    public function syncFromRemote(array $remoteSummary): array
    {
        return $this->jobs->syncFromRemote($this->jobId, $remoteSummary);
    }

    /**
     * @param callable(array<string, mixed>): void $callback
     */
    public function onCancel(callable $callback): void
    {
        $this->jobs->onCancel($this->jobId, function (array $summary) use ($callback): void {
            $this->canceled = true;
            $callback($summary);
        });
    }

    public function isCanceled(): bool
    {
        if ($this->canceled) {
            return true;
        }
        $current = $this->jobs->status($this->jobId);
        if ($current === null) {
            return true;
        }
        if ($current['state'] === JobManager::STATE_CANCELED || $current['state'] === JobManager::STATE_TIMED_OUT) {
            $this->canceled = true;
        }

        return $this->canceled;
    }
}
