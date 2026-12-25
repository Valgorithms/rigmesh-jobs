<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use React\Promise\PromiseInterface;
use Throwable;

use function React\Promise\reject;
use function React\Promise\resolve;

/**
 * Convenience JobRunnerInterface wrapper for synchronous or promise-returning callables.
 */
final class CallableJobRunner implements JobRunnerInterface
{
    /** @var callable(JobExecutionContext): (array<string, mixed>|PromiseInterface<array<string, mixed>>) */
    private $handler;

    /**
     * @param callable(JobExecutionContext): (array<string, mixed>|PromiseInterface<array<string, mixed>>) $handler
     */
    public function __construct(callable $handler)
    {
        $this->handler = $handler;
    }

    public function execute(JobExecutionContext $context): PromiseInterface
    {
        try {
            $result = ($this->handler)($context);
        } catch (Throwable $e) {
            return reject($e);
        }

        if ($result instanceof PromiseInterface) {
            return $result;
        }

        return resolve($result);
    }
}
