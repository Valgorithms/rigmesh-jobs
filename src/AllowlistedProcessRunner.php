<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use RuntimeException;
use Throwable;
use Valgorithms\Rigmesh\Protocol\Enum\Provenance;
use Valgorithms\Rigmesh\Protocol\Privacy\PrivacySanitizer;

use function React\Promise\reject;

/**
 * Cross-OS non-blocking runner for allowlisted CommandSpec executables.
 *
 * Uses array-form proc_open with `bypass_shell => true` and isolated per-job temp
 * files for stdout/stderr tailing on a ReactPHP periodic timer. This avoids blocking
 * anonymous pipes on Windows and never relies on POSIX-only pcntl signals.
 */
final class AllowlistedProcessRunner implements JobRunnerInterface
{
    public function __construct(
        private readonly CommandSpec $spec,
        private readonly LoopInterface $loop,
        private readonly float $pollIntervalSeconds = 0.05,
        private readonly float $heartbeatIntervalSeconds = 5.0,
    ) {
        if (!is_finite($this->pollIntervalSeconds) || $this->pollIntervalSeconds <= 0.0) {
            throw new RuntimeException('pollIntervalSeconds must be positive.');
        }
        if (!is_finite($this->heartbeatIntervalSeconds) || $this->heartbeatIntervalSeconds <= 0.0) {
            throw new RuntimeException('heartbeatIntervalSeconds must be positive.');
        }
    }

    public function spec(): CommandSpec
    {
        return $this->spec;
    }

    public function execute(JobExecutionContext $context): PromiseInterface
    {
        try {
            $argv = $this->spec->buildArgv($context->params);
            $cwd = $this->resolveValidatedCwd();
            $env = $this->spec->envOverrides === []
                ? null
                : array_merge(getenv() ?: [], $this->spec->envOverrides);
        } catch (Throwable $e) {
            return reject($e);
        }

        $tempDir = $this->createTempDir();
        $stdoutFile = $tempDir . DIRECTORY_SEPARATOR . 'stdout.log';
        $stderrFile = $tempDir . DIRECTORY_SEPARATOR . 'stderr.log';
        @touch($stdoutFile);
        @touch($stderrFile);

        $pipes = [];
        $spawnError = null;
        set_error_handler(static function (int $errno, string $errstr) use (&$spawnError): bool {
            $spawnError = $errstr;

            return true;
        });
        try {
            $proc = proc_open(
                $argv,
                [
                    0 => ['pipe', 'r'],
                    1 => ['file', $stdoutFile, 'ab'],
                    2 => ['file', $stderrFile, 'ab'],
                ],
                $pipes,
                $cwd,
                $env,
                ['bypass_shell' => true],
            );
        } finally {
            restore_error_handler();
        }

        if (!is_resource($proc)) {
            $this->cleanupTempDir($tempDir);
            $detail = is_string($spawnError) && trim($spawnError) !== ''
                ? ' (' . PrivacySanitizer::sanitizeString(trim($spawnError)) . ')'
                : '';

            return reject(new RuntimeException('Failed to spawn executable: ' . basename($argv[0]) . $detail));
        }

        if (isset($pipes[0]) && is_resource($pipes[0])) {
            fclose($pipes[0]);
        }

        $status = proc_get_status($proc);
        $pid = is_int($status['pid'] ?? null) ? $status['pid'] : 0;
        $startedAt = microtime(true);
        $lastHeartbeat = $startedAt;

        $stdoutOffset = 0;
        $stderrOffset = 0;
        $stdoutCarry = '';
        $stderrCarry = '';
        $settled = false;
        /** @var TimerInterface|null $timer */
        $timer = null;

        $deferred = new Deferred();

        $drainFile = static function (string $file, int &$offset, string &$carry, string $level, bool $flushTrailing) use ($context): bool {
            if (!is_file($file)) {
                return false;
            }
            clearstatcache(true, $file);
            $size = @filesize($file);
            $wrote = false;
            if (is_int($size) && $size > $offset) {
                $fh = @fopen($file, 'rb');
                if (is_resource($fh)) {
                    fseek($fh, $offset);
                    $chunk = fread($fh, $size - $offset);
                    fclose($fh);
                    if (is_string($chunk) && $chunk !== '') {
                        $offset += strlen($chunk);
                        $carry .= $chunk;
                        $lines = preg_split('/\r?\n/', $carry);
                        if (is_array($lines)) {
                            $carry = (string) array_pop($lines);
                            foreach ($lines as $line) {
                                if (trim($line) !== '') {
                                    $context->log($line, $level);
                                    $wrote = true;
                                }
                            }
                        }
                    }
                }
            }
            if ($flushTrailing && trim($carry) !== '') {
                $context->log($carry, $level);
                $carry = '';
                $wrote = true;
            }

            return $wrote;
        };

        $finalize = function (bool $canceled, ?int $exitCode, ?string $errorMessage) use (
            &$settled,
            &$timer,
            &$proc,
            $pid,
            $stdoutFile,
            $stderrFile,
            &$stdoutOffset,
            &$stderrOffset,
            &$stdoutCarry,
            &$stderrCarry,
            $drainFile,
            $tempDir,
            $startedAt,
            $deferred,
        ): void {
            if ($settled) {
                return;
            }
            $settled = true;

            if ($timer !== null) {
                $this->loop->cancelTimer($timer);
                $timer = null;
            }

            if ($canceled && is_resource($proc)) {
                $st = proc_get_status($proc);
                if (($st['running'] ?? false) === true) {
                    $this->killProcessTree($proc, $pid);
                }
            }

            $drainFile($stdoutFile, $stdoutOffset, $stdoutCarry, 'info', true);
            $drainFile($stderrFile, $stderrOffset, $stderrCarry, 'warn', true);

            $closedExit = -1;
            if (is_resource($proc)) {
                $closedExit = proc_close($proc);
                $proc = null;
            }

            $this->cleanupTempDir($tempDir);

            if ($canceled) {
                $deferred->reject(new RuntimeException($errorMessage ?? 'Job canceled.'));

                return;
            }

            $resolvedExit = $exitCode !== null && $exitCode >= 0 ? $exitCode : $closedExit;
            $durationMs = (int) round((microtime(true) - $startedAt) * 1000.0);

            if ($resolvedExit === 0) {
                $deferred->resolve([
                    'exit_code' => 0,
                    'duration_ms' => $durationMs,
                    'provenance' => Provenance::Measured->value,
                ]);
            } else {
                $deferred->reject(new RuntimeException(
                    "Workload exited with code {$resolvedExit} after {$durationMs} ms.",
                    $resolvedExit,
                ));
            }
        };

        $context->onCancel(static function (array $summary) use ($finalize): void {
            $reason = is_string($summary['cancel_reason'] ?? null) && $summary['cancel_reason'] !== ''
                ? $summary['cancel_reason']
                : (is_string($summary['error'] ?? null) && $summary['error'] !== '' ? $summary['error'] : 'Job canceled.');
            $finalize(true, null, $reason);
        });

        $timer = $this->loop->addPeriodicTimer($this->pollIntervalSeconds, function () use (
            &$settled,
            &$proc,
            &$lastHeartbeat,
            $stdoutFile,
            $stderrFile,
            &$stdoutOffset,
            &$stderrOffset,
            &$stdoutCarry,
            &$stderrCarry,
            $drainFile,
            $context,
            $finalize,
        ): void {
            if ($settled || !is_resource($proc)) {
                return;
            }

            $outActivity = $drainFile($stdoutFile, $stdoutOffset, $stdoutCarry, 'info', false);
            $errActivity = $drainFile($stderrFile, $stderrOffset, $stderrCarry, 'warn', false);

            $now = microtime(true);
            if ($outActivity || $errActivity || ($now - $lastHeartbeat) >= $this->heartbeatIntervalSeconds) {
                $context->heartbeat();
                $lastHeartbeat = $now;
            }

            $st = proc_get_status($proc);
            if (($st['running'] ?? false) !== true) {
                $code = is_int($st['exitcode'] ?? null) ? $st['exitcode'] : null;
                $finalize(false, $code, null);
            }
        });

        return $deferred->promise();
    }

    private function resolveValidatedCwd(): ?string
    {
        if ($this->spec->cwd === null) {
            return null;
        }
        $trimmed = rtrim($this->spec->cwd, "\\/");
        if (is_link($trimmed)) {
            throw new RuntimeException('Refusing symlinked working directory for job execution.');
        }
        if (!is_dir($trimmed)) {
            throw new RuntimeException('Configured working directory for job does not exist.');
        }

        return $trimmed;
    }

    private function createTempDir(): string
    {
        $base = rtrim(sys_get_temp_dir(), "\\/");
        $dir = $base . DIRECTORY_SEPARATOR . 'rigmesh-job-' . bin2hex(random_bytes(8));
        if (!@mkdir($dir, 0700, true) && !is_dir($dir)) {
            throw new RuntimeException('Unable to create temporary job output directory.');
        }

        return $dir;
    }

    private function cleanupTempDir(string $dir): void
    {
        if (!is_dir($dir)) {
            return;
        }
        foreach (['stdout.log', 'stderr.log'] as $file) {
            $path = $dir . DIRECTORY_SEPARATOR . $file;
            if (is_file($path)) {
                @unlink($path);
            }
        }
        @rmdir($dir);
    }

    /**
     * @param resource $proc
     */
    private function killProcessTree($proc, int $pid): void
    {
        if (PHP_OS_FAMILY === 'Windows') {
            if ($pid > 0) {
                $pipes = [];
                $killer = @proc_open(
                    ['taskkill', '/PID', (string) $pid, '/T', '/F'],
                    [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
                    $pipes,
                    null,
                    null,
                    ['bypass_shell' => true],
                );
                if (is_resource($killer)) {
                    foreach ($pipes as $pipe) {
                        if (is_resource($pipe)) {
                            fclose($pipe);
                        }
                    }
                    proc_close($killer);
                }
            }
            // Always terminate via the open Win32 process handle as a direct fallback
            // so proc_close() never blocks the ReactPHP event loop if taskkill fails.
            if (is_resource($proc)) {
                $st = @proc_get_status($proc);
                if (($st['running'] ?? false) === true) {
                    @proc_terminate($proc);
                }
            }

            return;
        }

        if ($pid > 0 && function_exists('posix_kill')) {
            @posix_kill($pid, 15);
        }
        if (is_resource($proc)) {
            @proc_terminate($proc);
        }
    }
}
