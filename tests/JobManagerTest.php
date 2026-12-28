<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs\Tests;

use InvalidArgumentException;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Valgorithms\Rigmesh\Jobs\JobManager;

final class JobManagerTest extends TestCase
{
    /** @var list<string> */
    private array $tempDirs = [];

    protected function tearDown(): void
    {
        foreach ($this->tempDirs as $dir) {
            if (!is_dir($dir)) {
                continue;
            }
            foreach (glob($dir . DIRECTORY_SEPARATOR . '*') ?: [] as $f) {
                @unlink($f);
            }
            @rmdir($dir);
        }
        $this->tempDirs = [];
    }

    public function testLifecyclePersistenceReloadAndRemoteSync(): void
    {
        $dir = $this->makeTempDir();
        $stateFile = $dir . DIRECTORY_SEPARATOR . 'jobs.json';

        $mgr = new JobManager($stateFile, maxLogLines: 5, defaultTimeoutSeconds: 120);
        self::assertTrue($mgr->isPersistent());

        $submittedEvents = [];
        $mgr->onSubmit(static function (array $job) use (&$submittedEvents): void {
            $submittedEvents[] = $job['job_id'];
        });

        $submitted = $mgr->submit(
            workloadId: 'render.scene',
            params: ['frames' => 24, 'api_key' => 'super-secret-value', 'local_path' => '/home/alice/project'],
            jobId: 'job_life_1',
            initialLog: 'queued at ' . implode('.', [192, 0, 2, 10]),
            nowUnix: 1_000,
            targetPeer: 'peer_remote_1',
        );
        self::assertSame(JobManager::STATE_QUEUED, $submitted['state']);
        self::assertSame('peer_remote_1', $submitted['target_peer']);
        self::assertSame('[REDACTED]', $submitted['params']['api_key']);
        self::assertSame('[REDACTED]', $submitted['params']['local_path']);
        self::assertSame(['job_life_1'], $submittedEvents);

        self::assertSame('job_life_1', $mgr->nextQueued()['job_id'] ?? null);
        self::assertNull($mgr->nextQueued(['job_life_1']));

        $started = $mgr->start('job_life_1', 'peer_worker_1', nowUnix: 1_005);
        self::assertSame(JobManager::STATE_RUNNING, $started['state']);
        self::assertSame('peer_worker_1', $started['executed_peer_id']);
        self::assertNull($mgr->nextQueued());

        $dispatched = $mgr->recordRemoteDispatch('job_life_1', 'peer_remote_1', 'remote_job_9', nowUnix: 1_006);
        self::assertSame('remote_job_9', $dispatched['remote_job_id']);
        self::assertSame('peer_remote_1', $dispatched['executed_peer_id']);

        $hb = $mgr->heartbeat('job_life_1', nowUnix: 1_020, statusMessage: 'frame 12/24 /home/bob/out.bin');
        self::assertSame(1_020, $hb['heartbeat_at_unix']);
        self::assertStringNotContainsString('bob', (string) $hb['status_message']);

        $art = $mgr->attachArtifacts('job_life_1', [
            'ok' => true,
            'committed' => true,
            'checkpoint_id' => 'ckpt-001',
            'marker_present' => true,
            'files_count' => 3,
            'total_bytes' => 4096,
            'provenance' => 'measured',
            'secret_token' => 'should-redact',
            'host_path' => '/home/alice/ckpt',
        ], nowUnix: 1_025);
        self::assertSame('checkpoint', $art['kind']);
        self::assertSame('[REDACTED]', $art['secret_token']);
        self::assertSame('[REDACTED]', $art['host_path']);

        $synced = $mgr->syncFromRemote('job_life_1', [
            'job_id' => 'remote_job_9',
            'state' => JobManager::STATE_SUCCEEDED,
            'finished_at_unix' => 1_030,
            'result_summary' => ['frames_done' => 24],
        ], nowUnix: 1_030);
        self::assertSame(JobManager::STATE_SUCCEEDED, $synced['state']);
        self::assertSame(1, $synced['artifact_count']);

        $reloaded = new JobManager($stateFile, maxLogLines: 5, defaultTimeoutSeconds: 120);
        $got = $reloaded->status('job_life_1');
        self::assertNotNull($got);
        self::assertSame(JobManager::STATE_SUCCEEDED, $got['state']);
        self::assertSame('peer_remote_1', $got['target_peer']);
        self::assertSame('remote_job_9', $got['remote_job_id']);
        self::assertSame(['frames_done' => 24], $got['result_summary']);
        $logs = $reloaded->logs('job_life_1');
        self::assertStringContainsString('[REDACTED_IP]', $logs['lines'][0]['message']);
    }

    public function testSymlinkRefusal(): void
    {
        $dir = $this->makeTempDir();
        $realTarget = $dir . DIRECTORY_SEPARATOR . 'real.json';
        file_put_contents($realTarget, '{}');
        $linkFile = $dir . DIRECTORY_SEPARATOR . 'link-jobs.json';

        if (!@symlink($realTarget, $linkFile)) {
            self::markTestSkipped('Symlink creation is not permitted in this environment.');
        }

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('symlink');
        new JobManager($linkFile);
    }

    public function testBoundedLogRingBufferAndSanitization(): void
    {
        $mgr = new JobManager(null, maxLogLines: 200);
        self::assertFalse($mgr->isPersistent());
        $mgr->submit('train.step', jobId: 'job_ring', nowUnix: 100);

        $fakeIp = implode('.', [198, 51, 100, 7]);
        for ($i = 1; $i <= 215; $i++) {
            $mgr->appendLog('job_ring', "line {$i} from {$fakeIp} /home/testuser/model.pt\r\n", nowUnix: 100 + $i);
        }

        $res = $mgr->logs('job_ring', limit: 200);
        self::assertSame(200, $res['total_retained']);
        self::assertSame(15, $res['dropped_count']);
        self::assertCount(200, $res['lines']);
        self::assertStringStartsWith('line 16 ', $res['lines'][0]['message']);
        self::assertStringStartsWith('line 215 ', $res['lines'][199]['message']);
        $encoded = (string) json_encode($res, JSON_THROW_ON_ERROR);
        self::assertStringNotContainsString($fakeIp, $encoded);
        self::assertStringNotContainsString('testuser', $encoded);
        self::assertStringContainsString('[REDACTED_IP]', $encoded);
        self::assertStringContainsString('[REDACTED_USER]', $encoded);
    }

    public function testTimeoutSweepAndCancelCallbacks(): void
    {
        $mgr = new JobManager();
        $mgr->submit('work.wall', jobId: 'job_wall', timeoutSeconds: 30, nowUnix: 1_000);
        $mgr->submit('work.hb', jobId: 'job_hb', timeoutSeconds: 300, heartbeatTimeoutSeconds: 20, nowUnix: 1_000);
        $mgr->start('job_hb', nowUnix: 1_005);
        $mgr->heartbeat('job_hb', nowUnix: 1_010);
        $mgr->submit('work.cancel', jobId: 'job_cancel', timeoutSeconds: 300, nowUnix: 1_000);

        $fired = [];
        $mgr->onCancel('job_wall', static function (array $job) use (&$fired): void {
            $fired[] = $job['job_id'] . ':' . $job['state'];
        });
        $mgr->onCancel('job_hb', static function (): void {
            throw new RuntimeException('callback failure must not block other hooks');
        });
        $mgr->onCancel('job_hb', static function (array $job) use (&$fired): void {
            $fired[] = $job['job_id'] . ':' . $job['state'];
        });
        $mgr->onCancel('job_cancel', static function (array $job) use (&$fired): void {
            $fired[] = $job['job_id'] . ':' . $job['state'];
        });

        $timedOut = $mgr->sweepTimeouts(nowUnix: 1_035);
        self::assertCount(2, $timedOut);
        self::assertSame(JobManager::STATE_TIMED_OUT, $mgr->status('job_wall')['state'] ?? null);
        self::assertSame(JobManager::STATE_TIMED_OUT, $mgr->status('job_hb')['state'] ?? null);

        $canceled = $mgr->cancel('job_cancel', 'user stop', nowUnix: 1_036);
        self::assertFalse($canceled['already_terminal']);
        self::assertSame(JobManager::STATE_CANCELED, $canceled['state']);

        $repeat = $mgr->cancel('job_cancel', 'again', nowUnix: 1_037);
        self::assertTrue($repeat['already_terminal']);

        self::assertContains('job_wall:timed_out', $fired);
        self::assertContains('job_hb:timed_out', $fired);
        self::assertContains('job_cancel:canceled', $fired);
    }

    public function testInvalidTargetPeerRejected(): void
    {
        $mgr = new JobManager();
        $this->expectException(InvalidArgumentException::class);
        $mgr->submit('demo.work', targetPeer: '../bad-peer');
    }

    public function testSyncFromRemoteCancelsAndFiresCallback(): void
    {
        $mgr = new JobManager();
        $mgr->submit('demo.remote', jobId: 'job_sync_cancel', nowUnix: 100);
        $mgr->start('job_sync_cancel', 'peer_b', nowUnix: 101);

        $fired = false;
        $mgr->onCancel('job_sync_cancel', static function () use (&$fired): void {
            $fired = true;
        });

        $synced = $mgr->syncFromRemote('job_sync_cancel', [
            'job_id' => 'remote_cancel_1',
            'state' => JobManager::STATE_CANCELED,
            'cancel_reason' => 'operator stopped remote worker',
        ], nowUnix: 105);

        self::assertTrue($fired);
        self::assertSame(JobManager::STATE_CANCELED, $synced['state']);
        self::assertSame('operator stopped remote worker', $synced['cancel_reason']);
    }

    public function testExecutionParamsPreserveUserPathsWithoutLeakingInSummaryOrPersistence(): void
    {
        $dir = $this->makeTempDir();
        $stateFile = $dir . DIRECTORY_SEPARATOR . 'jobs.json';
        $mgr = new JobManager($stateFile);

        $rawParams = [
            'command' => ['/home/alice/.local/php86/bin/php', '-v'],
            'win_tool' => 'C:\\Users\\alice\\tools\\php.exe',
            'api_key' => 'super-secret-value',
        ];
        $submitted = $mgr->submit('build.run', params: $rawParams, jobId: 'job_exec_params', nowUnix: 100);

        self::assertSame('/home/[REDACTED_USER]/.local/php86/bin/php', $submitted['params']['command'][0]);
        self::assertSame('C:\\Users\\[REDACTED_USER]\\tools\\php.exe', $submitted['params']['win_tool']);
        self::assertSame('[REDACTED]', $submitted['params']['api_key']);

        $persisted = (string) file_get_contents($stateFile);
        self::assertStringNotContainsString('alice', $persisted);
        self::assertStringNotContainsString('super-secret-value', $persisted);

        $execParams = $mgr->executionParams('job_exec_params');
        self::assertSame('/home/alice/.local/php86/bin/php', $execParams['command'][0]);
        self::assertSame('C:\\Users\\alice\\tools\\php.exe', $execParams['win_tool']);
        self::assertSame('super-secret-value', $execParams['api_key']);

        $mgr->start('job_exec_params', 'local', nowUnix: 101);
        self::assertSame('/home/alice/.local/php86/bin/php', $mgr->executionParams('job_exec_params')['command'][0]);

        $mgr->complete('job_exec_params', ['ok' => true], nowUnix: 102);
        $afterComplete = $mgr->executionParams('job_exec_params');
        self::assertSame('/home/[REDACTED_USER]/.local/php86/bin/php', $afterComplete['command'][0]);
        self::assertSame('[REDACTED]', $afterComplete['api_key']);
    }

    private function makeTempDir(): string
    {
        $dir = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'rigmesh-jobs-test-' . bin2hex(random_bytes(6));
        mkdir($dir, 0700, true);
        $this->tempDirs[] = $dir;

        return $dir;
    }
}
