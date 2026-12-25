<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use React\Promise\PromiseInterface;

/**
 * Executes a registered workload inside a JobExecutionContext.
 */
interface JobRunnerInterface
{
    /**
     * Execute the workload and resolve to a sanitized result summary array.
     *
     * @return PromiseInterface<array<string, mixed>>
     */
    public function execute(JobExecutionContext $context): PromiseInterface;
}
