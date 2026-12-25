<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs\Tests;

use PHPUnit\Framework\TestCase;
use React\EventLoop\StreamSelectLoop;
use Throwable;
use Valgorithms\Rigmesh\Jobs\AllowlistedProcessRunner;
use Valgorithms\Rigmesh\Jobs\CommandSpec;
use Valgorithms\Rigmesh\Jobs\JobExecutionContext;
use Valgorithms\Rigmesh\Jobs\JobManager;

final class AllowlistedProcessRunnerTest extends TestCase
{
    public function testStreamsStdoutAndStderrAndCompletes(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $submitted = $jobs->submit('test.echo', jobId: 'job_echo_1');
        $jobs->start('job_echo_1', 'local');

        $spec = new CommandSpec(
            workloadId: 'test.echo',
            argv: [
                PHP_BINARY,
                '-r',
                'echo "hello stdout\n"; fwrite(STDERR, "hello stderr\n"); echo "second line\n";',
            ],
        );

        $runner = new AllowlistedProcessRunner($spec, $loop, pollIntervalSeconds: 0.02);
        $ctx = new JobExecutionContext(
            jobId: 'job_echo_1',
            workloadId: 'test.echo',
            params: $submitted['params'],
            timeoutSeconds: 30,
            heartbeatTimeoutSeconds: 0,
            submittedByPeer: 'local-ipc',
            jobs: $jobs,
        );

        $result = null;
        $error = null;
        $runner->execute($ctx)->then(
            static function (array $res) use (&$result, $loop): void {
                $result = $res;
                $loop->stop();
            },
            static function (Throwable $e) use (&$error, $loop): void {
                $error = $e;
                $loop->stop();
            },
        );

        $safety = $loop->addTimer(10.0, static fn () => $loop->stop());
        $loop->run();
        $loop->cancelTimer($safety);

        self::assertNull($error, $error?->getMessage() ?? '');
        self::assertIsArray($result);
        self::assertSame(0, $result['exit_code']);
        self::assertSame('measured', $result['provenance']);

        $logs = $jobs->logs('job_echo_1');
        $messages = array_column($logs['lines'], 'message');
        self::assertContains('hello stdout', $messages);
        self::assertContains('second line', $messages);
        self::assertContains('hello stderr', $messages);
    }

    public function testNonZeroExitRejectsPromise(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $jobs->submit('test.fail', jobId: 'job_fail_1');
        $jobs->start('job_fail_1', 'local');

        $spec = new CommandSpec(
            workloadId: 'test.fail',
            argv: [PHP_BINARY, '-r', 'fwrite(STDERR, "boom\n"); exit(7);'],
        );

        $runner = new AllowlistedProcessRunner($spec, $loop, pollIntervalSeconds: 0.02);
        $ctx = new JobExecutionContext('job_fail_1', 'test.fail', [], 30, 0, 'local-ipc', $jobs);

        $error = null;
        $runner->execute($ctx)->then(
            static fn () => $loop->stop(),
            static function (Throwable $e) use (&$error, $loop): void {
                $error = $e;
                $loop->stop();
            },
        );

        $safety = $loop->addTimer(10.0, static fn () => $loop->stop());
        $loop->run();
        $loop->cancelTimer($safety);

        self::assertNotNull($error);
        self::assertSame(7, $error->getCode());
        self::assertStringContainsString('code 7', $error->getMessage());
    }

    public function testCancelTerminatesRunningProcessPromptly(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $jobs->submit('test.sleep', jobId: 'job_cancel_proc');
        $jobs->start('job_cancel_proc', 'local');

        $spec = new CommandSpec(
            workloadId: 'test.sleep',
            argv: [PHP_BINARY, '-r', 'echo "started\n"; flush(); sleep(30);'],
        );

        $runner = new AllowlistedProcessRunner($spec, $loop, pollIntervalSeconds: 0.02);
        $ctx = new JobExecutionContext('job_cancel_proc', 'test.sleep', [], 60, 0, 'local-ipc', $jobs);

        $error = null;
        $start = microtime(true);
        $runner->execute($ctx)->then(
            static fn () => $loop->stop(),
            static function (Throwable $e) use (&$error, $loop): void {
                $error = $e;
                $loop->stop();
            },
        );

        $loop->addTimer(0.15, static function () use ($jobs): void {
            $jobs->cancel('job_cancel_proc', 'operator stop');
        });
        $safety = $loop->addTimer(10.0, static fn () => $loop->stop());
        $loop->run();
        $loop->cancelTimer($safety);

        $elapsed = microtime(true) - $start;
        self::assertNotNull($error);
        self::assertStringContainsString('operator stop', $error->getMessage());
        self::assertLessThan(8.0, $elapsed, 'Canceled process must terminate well before 30s sleep.');
    }

    public function testWallClockTimeoutSweepTerminatesRunningProcess(): void
    {
        $loop = new StreamSelectLoop();
        $jobs = new JobManager();
        $jobs->submit('test.timeout', jobId: 'job_timeout_proc', timeoutSeconds: 1);
        $jobs->start('job_timeout_proc', 'local');

        $spec = new CommandSpec(
            workloadId: 'test.timeout',
            argv: [PHP_BINARY, '-r', 'sleep(30);'],
        );

        $runner = new AllowlistedProcessRunner($spec, $loop, pollIntervalSeconds: 0.02);
        $ctx = new JobExecutionContext('job_timeout_proc', 'test.timeout', [], 1, 0, 'local-ipc', $jobs);

        $error = null;
        $runner->execute($ctx)->then(
            static fn () => $loop->stop(),
            static function (Throwable $e) use (&$error, $loop): void {
                $error = $e;
                $loop->stop();
            },
        );

        $loop->addPeriodicTimer(0.2, static function () use ($jobs): void {
            $jobs->sweepTimeouts();
        });
        $safety = $loop->addTimer(10.0, static fn () => $loop->stop());
        $loop->run();
        $loop->cancelTimer($safety);

        self::assertNotNull($error);
        self::assertSame(JobManager::STATE_TIMED_OUT, $jobs->status('job_timeout_proc')['state'] ?? null);
    }
}
