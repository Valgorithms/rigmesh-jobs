<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs\Tests;

use PHPUnit\Framework\TestCase;
use React\EventLoop\StreamSelectLoop;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use RuntimeException;
use Valgorithms\Rigmesh\Jobs\CallableJobRunner;
use Valgorithms\Rigmesh\Jobs\JobDispatcher;
use Valgorithms\Rigmesh\Jobs\JobExecutionContext;
use Valgorithms\Rigmesh\Jobs\JobManager;
use Valgorithms\Rigmesh\Jobs\RemoteJobForwarderInterface;
use Valgorithms\Rigmesh\Jobs\RunnerRegistry;

final class JobDispatcherTest extends TestCase
{
    public function testConcurrencyLimitRunsFifoSequentially(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $registry = new RunnerRegistry();

        $active = 0;
        $maxObserved = 0;
        $order = [];

        $registry->register('seq.task', new CallableJobRunner(static function (JobExecutionContext $ctx) use ($loop, &$active, &$maxObserved, &$order): PromiseInterface {
            $active++;
            $maxObserved = max($maxObserved, $active);
            $order[] = $ctx->jobId;
            $deferred = new Deferred();
            $loop->addTimer(0.03, static function () use ($deferred, $ctx, &$active): void {
                $active--;
                $ctx->log('finished ' . $ctx->jobId);
                $deferred->resolve(['done' => $ctx->jobId]);
            });

            return $deferred->promise();
        }));

        $dispatcher = new JobDispatcher($jobs, $registry, $loop, localPeerId: 'node-a', maxConcurrency: 1, timeoutSweepIntervalSeconds: 0.2);
        $dispatcher->start();

        $jobs->submit('seq.task', jobId: 'job_1');
        $jobs->submit('seq.task', jobId: 'job_2');
        $jobs->submit('seq.task', jobId: 'job_3');

        $loop->addTimer(0.4, static fn () => $loop->stop());
        $loop->run();

        self::assertSame(1, $maxObserved);
        self::assertSame(['job_1', 'job_2', 'job_3'], $order);
        self::assertSame(JobManager::STATE_SUCCEEDED, $jobs->status('job_1')['state'] ?? null);
        self::assertSame(JobManager::STATE_SUCCEEDED, $jobs->status('job_2')['state'] ?? null);
        self::assertSame(JobManager::STATE_SUCCEEDED, $jobs->status('job_3')['state'] ?? null);
        $dispatcher->stop();
    }

    public function testUnroutableWorkloadFailsCleanly(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $registry = new RunnerRegistry();
        $dispatcher = new JobDispatcher($jobs, $registry, $loop, maxConcurrency: 2, failUnroutable: true);
        $dispatcher->start();

        $jobs->submit('unknown.workload', jobId: 'job_missing');
        $loop->addTimer(0.05, static fn () => $loop->stop());
        $loop->run();

        $status = $jobs->status('job_missing');
        self::assertNotNull($status);
        self::assertSame(JobManager::STATE_FAILED, $status['state']);
        self::assertStringContainsString('No runner registered', (string) $status['error']);
        $dispatcher->stop();
    }

    public function testRemoteForwarderRoutingAndCancelPropagation(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $registry = new RunnerRegistry();
        $canceledRemotely = [];

        $forwarder = new class ($loop, $canceledRemotely) implements RemoteJobForwarderInterface {
            /** @param list<string> $canceled */
            public function __construct(
                private readonly StreamSelectLoop $loop,
                private array &$canceled,
            ) {
            }

            public function canDispatch(string $workloadId, ?string $targetPeer = null): ?string
            {
                if ($targetPeer === 'peer_worker') {
                    return 'peer_worker';
                }

                return $workloadId === 'remote.only' ? 'peer_worker' : null;
            }

            public function dispatch(string $targetPeerId, JobExecutionContext $context): PromiseInterface
            {
                $context->recordRemoteDispatch($targetPeerId, 'r_' . $context->jobId);
                $deferred = new Deferred();

                if ($context->workloadId === 'remote.hang') {
                    $context->onCancel(function (array $summary) use ($deferred, $context): void {
                        $this->canceled[] = $context->jobId;
                        $deferred->reject(new RuntimeException('remote canceled'));
                    });

                    return $deferred->promise();
                }

                $this->loop->addTimer(0.02, static function () use ($deferred, $context): void {
                    $context->log('ran on remote peer');
                    $context->attachArtifact(['checkpoint_id' => 'remote-ckpt-1', 'provenance' => 'simulated']);
                    $deferred->resolve(['remote_ok' => true]);
                });

                return $deferred->promise();
            }
        };

        $dispatcher = new JobDispatcher($jobs, $registry, $loop, $forwarder, localPeerId: 'peer_local', maxConcurrency: 2);
        $dispatcher->start();

        $jobs->submit('remote.only', jobId: 'job_rem_ok');
        $jobs->submit('remote.hang', jobId: 'job_rem_cancel', targetPeer: 'peer_worker');

        $loop->addTimer(0.06, static function () use ($jobs): void {
            $jobs->cancel('job_rem_cancel', 'stop remote');
        });
        $loop->addTimer(0.2, static fn () => $loop->stop());
        $loop->run();

        $ok = $jobs->status('job_rem_ok');
        self::assertSame(JobManager::STATE_SUCCEEDED, $ok['state'] ?? null);
        self::assertSame('peer_worker', $ok['executed_peer_id'] ?? null);
        self::assertSame('r_job_rem_ok', $ok['remote_job_id'] ?? null);
        self::assertSame(1, $ok['artifact_count'] ?? 0);

        self::assertSame(['job_rem_cancel'], $canceledRemotely);
        self::assertSame(JobManager::STATE_CANCELED, $jobs->status('job_rem_cancel')['state'] ?? null);

        $dispatcher->stop();
    }

    public function testStopCancelsActiveJobs(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $registry = new RunnerRegistry();
        $cancelFired = false;

        $registry->register('long.task', new CallableJobRunner(static function (JobExecutionContext $ctx) use (&$cancelFired): PromiseInterface {
            $deferred = new Deferred();
            $ctx->onCancel(static function () use (&$cancelFired, $deferred): void {
                $cancelFired = true;
                $deferred->reject(new RuntimeException('stopped'));
            });

            return $deferred->promise();
        }));

        $dispatcher = new JobDispatcher($jobs, $registry, $loop, maxConcurrency: 1);
        $dispatcher->start();
        $jobs->submit('long.task', jobId: 'job_stop_me');

        $loop->addTimer(0.05, static function () use ($dispatcher, $loop): void {
            $dispatcher->stop('shutdown');
            $loop->stop();
        });
        $loop->run();

        self::assertTrue($cancelFired);
        self::assertSame(JobManager::STATE_CANCELED, $jobs->status('job_stop_me')['state'] ?? null);
    }

    public function testLocalRunnerReceivesUnsanitizedExecutionParamsWhileRemoteGetsSanitized(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $registry = new RunnerRegistry();
        $seenLocal = null;
        $seenRemote = null;

        $registry->register('local.build', new CallableJobRunner(static function (JobExecutionContext $ctx) use (&$seenLocal): PromiseInterface {
            $seenLocal = $ctx->params;
            $deferred = new Deferred();
            $deferred->resolve(['ok' => true]);

            return $deferred->promise();
        }));

        $forwarder = new class ($seenRemote) implements RemoteJobForwarderInterface {
            /** @param array<string, mixed>|null $seenRemote */
            public function __construct(private ?array &$seenRemote)
            {
            }

            public function canDispatch(string $workloadId, ?string $targetPeer = null): ?string
            {
                return $workloadId === 'remote.build' ? 'peer_worker' : null;
            }

            public function dispatch(string $targetPeerId, JobExecutionContext $context): PromiseInterface
            {
                $this->seenRemote = $context->params;
                $deferred = new Deferred();
                $deferred->resolve(['ok' => true]);

                return $deferred->promise();
            }
        };

        $dispatcher = new JobDispatcher($jobs, $registry, $loop, $forwarder, localPeerId: 'peer_local', maxConcurrency: 2);
        $dispatcher->start();

        $params = [
            'command' => ['/home/alice/.local/php86/bin/php', '-v'],
            'api_key' => 'secret-123',
        ];
        $jobs->submit('local.build', params: $params, jobId: 'job_local_raw');
        $jobs->submit('remote.build', params: $params, jobId: 'job_remote_sanitized');

        $loop->addTimer(0.1, static fn () => $loop->stop());
        $loop->run();
        $dispatcher->stop();

        self::assertSame('/home/alice/.local/php86/bin/php', $seenLocal['command'][0] ?? null);
        self::assertSame('/home/[REDACTED_USER]/.local/php86/bin/php', $jobs->status('job_local_raw')['params']['command'][0] ?? null);
        self::assertSame('/home/[REDACTED_USER]/.local/php86/bin/php', $seenRemote['command'][0] ?? null);
        self::assertSame('[REDACTED]', $seenRemote['api_key'] ?? null);
    }
}
