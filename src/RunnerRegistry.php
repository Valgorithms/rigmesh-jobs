<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use InvalidArgumentException;
use React\EventLoop\LoopInterface;

/**
 * Maps allowlisted workload IDs to local JobRunnerInterface implementations.
 */
final class RunnerRegistry
{
    private const string WORKLOAD_ID_PATTERN = '/^[A-Za-z0-9._:-]{1,128}$/D';

    /** @var array<string, JobRunnerInterface> */
    private array $runners = [];

    public function register(string $workloadId, JobRunnerInterface $runner): void
    {
        $id = trim($workloadId);
        if (preg_match(self::WORKLOAD_ID_PATTERN, $id) !== 1) {
            throw new InvalidArgumentException("Invalid workload_id: '{$workloadId}'.");
        }
        $this->runners[$id] = $runner;
    }

    public function registerCommand(
        CommandSpec $spec,
        LoopInterface $loop,
        float $pollIntervalSeconds = 0.05,
        float $heartbeatIntervalSeconds = 5.0,
    ): void {
        $this->register(
            $spec->workloadId,
            new AllowlistedProcessRunner($spec, $loop, $pollIntervalSeconds, $heartbeatIntervalSeconds),
        );
    }

    /**
     * @param array<string, CommandSpec> $specs
     */
    public function registerManifest(
        array $specs,
        LoopInterface $loop,
        float $pollIntervalSeconds = 0.05,
        float $heartbeatIntervalSeconds = 5.0,
    ): void {
        foreach ($specs as $spec) {
            $this->registerCommand($spec, $loop, $pollIntervalSeconds, $heartbeatIntervalSeconds);
        }
    }

    public function get(string $workloadId): ?JobRunnerInterface
    {
        return $this->runners[$workloadId] ?? null;
    }

    public function has(string $workloadId): bool
    {
        return isset($this->runners[$workloadId]);
    }

    /**
     * @return list<string>
     */
    public function workloads(): array
    {
        $ids = array_keys($this->runners);
        sort($ids);

        return $ids;
    }
}
