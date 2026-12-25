<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use React\Promise\PromiseInterface;

/**
 * Contract for dispatching queued jobs to remote trusted Rigmesh peers.
 */
interface RemoteJobForwarderInterface
{
    /**
     * Return the resolved target peer ID if this forwarder can dispatch the workload, or null.
     */
    public function canDispatch(string $workloadId, ?string $targetPeer = null): ?string;

    /**
     * Submit the job remotely, mirror logs/heartbeats/artifacts into $context,
     * propagate cancellations, and resolve to the remote result summary.
     *
     * @return PromiseInterface<array<string, mixed>>
     */
    public function dispatch(string $targetPeerId, JobExecutionContext $context): PromiseInterface;
}
