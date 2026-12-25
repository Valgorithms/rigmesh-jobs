<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use Closure;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use RuntimeException;
use Throwable;
use Valgorithms\Rigmesh\Protocol\Framing\Frame;
use Valgorithms\Rigmesh\Protocol\Privacy\PrivacySanitizer;
use Valgorithms\Rigmesh\Security\DeviceIdentity;
use Valgorithms\Rigmesh\Security\TrustStore;
use Valgorithms\Rigmesh\Transport\TcpTransportClient;

use function React\Promise\reject;

/**
 * Dispatches jobs to paired trusted peers over encrypted RM01 TCP (`job.submit`),
 * polls `job.status` + `job.logs` to mirror progress locally, attaches `job.artifacts`,
 * and propagates `job.cancel` when canceled or timed out locally.
 */
final class TcpRemoteJobForwarder implements RemoteJobForwarderInterface
{
    /** @var Closure(): array<string, string> */
    private readonly Closure $endpointProvider;

    /**
     * @param callable(): array<string, string> $endpointProvider Map of peerId => "host:port"
     */
    public function __construct(
        private readonly DeviceIdentity $identity,
        private readonly TrustStore $trustStore,
        callable $endpointProvider,
        private readonly LoopInterface $loop,
        private readonly ?string $defaultPeerId = null,
        private readonly float $rpcTimeoutSeconds = 10.0,
        private readonly float $pollIntervalSeconds = 0.25,
        private readonly int $maxConsecutivePollErrors = 5,
    ) {
        $this->endpointProvider = $endpointProvider instanceof Closure
            ? $endpointProvider
            : Closure::fromCallable($endpointProvider);
    }

    public function canDispatch(string $workloadId, ?string $targetPeer = null): ?string
    {
        $endpoints = ($this->endpointProvider)();
        if ($targetPeer !== null && $targetPeer !== '') {
            if (!$this->trustStore->isTrusted($targetPeer)) {
                return null;
            }
            if (!isset($endpoints[$targetPeer]) || $endpoints[$targetPeer] === '') {
                return null;
            }

            return $targetPeer;
        }

        if ($this->defaultPeerId !== null && $this->defaultPeerId !== '') {
            if ($this->trustStore->isTrusted($this->defaultPeerId) && isset($endpoints[$this->defaultPeerId]) && $endpoints[$this->defaultPeerId] !== '') {
                return $this->defaultPeerId;
            }

            return null;
        }

        foreach ($this->trustStore->all() as $peer) {
            if (!$peer->revoked && !$peer->isExpired() && isset($endpoints[$peer->peerId]) && $endpoints[$peer->peerId] !== '') {
                return $peer->peerId;
            }
        }

        return null;
    }

    public function dispatch(string $targetPeerId, JobExecutionContext $context): PromiseInterface
    {
        if (!$this->trustStore->isTrusted($targetPeerId)) {
            return reject(new RuntimeException("Peer '{$targetPeerId}' is not trusted, expired, or revoked."));
        }
        $endpoints = ($this->endpointProvider)();
        $endpoint = $endpoints[$targetPeerId] ?? '';
        if ($endpoint === '') {
            return reject(new RuntimeException("No endpoint configured for peer '{$targetPeerId}'."));
        }

        $client = $this->createClient($endpoint);
        $deferred = new Deferred();
        $settled = false;
        $pollInFlight = false;
        $consecutiveErrors = 0;
        $logOffset = 0;
        $remoteJobId = null;
        /** @var TimerInterface|null $pollTimer */
        $pollTimer = null;

        $stopTimer = function () use (&$pollTimer): void {
            if ($pollTimer !== null) {
                $this->loop->cancelTimer($pollTimer);
                $pollTimer = null;
            }
        };

        $sendRemoteCancel = static function (string $rJobId, string $reason) use ($client): void {
            $client->sendFrame(new Frame([
                'op' => 'job.cancel',
                'job_id' => $rJobId,
                'reason' => $reason,
            ]))->then(null, static function (): void {
                // Best-effort remote cancellation.
            });
        };

        $context->onCancel(static function (array $summary) use (&$settled, &$remoteJobId, $stopTimer, $sendRemoteCancel, $deferred): void {
            $stopTimer();
            $reason = is_string($summary['cancel_reason'] ?? null) && $summary['cancel_reason'] !== ''
                ? $summary['cancel_reason']
                : (is_string($summary['error'] ?? null) && $summary['error'] !== '' ? $summary['error'] : 'canceled');
            if ($remoteJobId !== null) {
                $sendRemoteCancel($remoteJobId, $reason);
            }
            if (!$settled) {
                $settled = true;
                $deferred->reject(new RuntimeException($reason));
            }
        });

        $fetchLogs = static function (string $rJobId) use ($client, $context, &$logOffset): PromiseInterface {
            return $client->sendFrame(new Frame([
                'op' => 'job.logs',
                'job_id' => $rJobId,
                'offset' => $logOffset,
                'limit' => JobManager::DEFAULT_MAX_LOG_LINES,
            ]))->then(static function (Frame $reply) use ($context, &$logOffset): void {
                $lines = is_array($reply->header['lines'] ?? null) ? $reply->header['lines'] : [];
                $dropped = is_int($reply->header['dropped_count'] ?? null) ? $reply->header['dropped_count'] : 0;
                if ($dropped > 0 && $logOffset === 0) {
                    $context->log("Remote peer dropped {$dropped} earlier log line(s).", 'warn');
                }
                foreach ($lines as $entry) {
                    if (!is_array($entry)) {
                        continue;
                    }
                    $msg = is_string($entry['message'] ?? null) ? $entry['message'] : '';
                    $lvl = is_string($entry['level'] ?? null) ? $entry['level'] : 'info';
                    if ($msg !== '') {
                        $context->log($msg, $lvl);
                    }
                    $logOffset++;
                }
            }, static function (): void {
                // Ignore transient log-fetch errors; status polling tracks completion.
            });
        };

        $fetchArtifacts = static function (string $rJobId) use ($client, $context): PromiseInterface {
            return $client->sendFrame(new Frame([
                'op' => 'job.artifacts',
                'job_id' => $rJobId,
            ]))->then(static function (Frame $reply) use ($context): void {
                $artifacts = is_array($reply->header['artifacts'] ?? null) ? $reply->header['artifacts'] : [];
                foreach ($artifacts as $artifact) {
                    if (is_array($artifact)) {
                        $context->attachArtifact($artifact);
                    }
                }
            }, static function (): void {
                // Ignore artifact fetch errors on terminal transition.
            });
        };

        $submitFrame = new Frame([
            'op' => 'job.submit',
            'workload_id' => $context->workloadId,
            'params' => $context->params,
            'timeout_seconds' => $context->timeoutSeconds,
            'heartbeat_timeout_seconds' => $context->heartbeatTimeoutSeconds,
        ]);

        $client->sendFrame($submitFrame)->then(
            function (Frame $reply) use (
                $targetPeerId,
                $context,
                $client,
                $deferred,
                &$settled,
                &$pollInFlight,
                &$consecutiveErrors,
                &$remoteJobId,
                &$pollTimer,
                $stopTimer,
                $fetchLogs,
                $fetchArtifacts,
                $sendRemoteCancel,
            ): void {
                $job = is_array($reply->header['job'] ?? null) ? $reply->header['job'] : null;
                $rJobId = is_string($job['job_id'] ?? null) ? $job['job_id'] : '';
                if ($rJobId === '') {
                    if (!$settled) {
                        $settled = true;
                        $deferred->reject(new RuntimeException('Remote peer returned no job_id for job.submit.'));
                    }

                    return;
                }

                $remoteJobId = $rJobId;
                $context->recordRemoteDispatch($targetPeerId, $rJobId);

                if ($settled || $context->isCanceled()) {
                    $sendRemoteCancel($rJobId, 'canceled before remote poll started');

                    return;
                }

                $pollTimer = $this->loop->addPeriodicTimer($this->pollIntervalSeconds, function () use (
                    $rJobId,
                    $client,
                    $context,
                    $deferred,
                    &$settled,
                    &$pollInFlight,
                    &$consecutiveErrors,
                    $stopTimer,
                    $fetchLogs,
                    $fetchArtifacts,
                ): void {
                    if ($settled || $pollInFlight) {
                        return;
                    }
                    $pollInFlight = true;

                    $client->sendFrame(new Frame([
                        'op' => 'job.status',
                        'job_id' => $rJobId,
                    ]))->then(
                        static function (Frame $statusReply) use (
                            $rJobId,
                            $context,
                            $deferred,
                            &$settled,
                            &$pollInFlight,
                            &$consecutiveErrors,
                            $stopTimer,
                            $fetchLogs,
                            $fetchArtifacts,
                        ): void {
                            $consecutiveErrors = 0;
                            $remoteJob = is_array($statusReply->header['job'] ?? null) ? $statusReply->header['job'] : null;
                            if ($remoteJob === null) {
                                $pollInFlight = false;

                                return;
                            }
                            $state = is_string($remoteJob['state'] ?? null) ? $remoteJob['state'] : '';

                            if (!JobManager::isTerminalState($state)) {
                                $context->heartbeat(
                                    is_string($remoteJob['status_message'] ?? null) ? $remoteJob['status_message'] : null,
                                );
                                $fetchLogs($rJobId)->finally(static function () use (&$pollInFlight): void {
                                    $pollInFlight = false;
                                });

                                return;
                            }

                            $stopTimer();
                            $fetchLogs($rJobId)
                                ->then(static fn () => $fetchArtifacts($rJobId))
                                ->finally(static function () use ($remoteJob, $state, $context, $deferred, &$settled, &$pollInFlight): void {
                                    $pollInFlight = false;
                                    if ($settled) {
                                        return;
                                    }
                                    $settled = true;
                                    if ($state === JobManager::STATE_SUCCEEDED) {
                                        $summary = is_array($remoteJob['result_summary'] ?? null) ? $remoteJob['result_summary'] : [];
                                        $deferred->resolve($summary);

                                        return;
                                    }
                                    $context->syncFromRemote($remoteJob);
                                    $err = is_string($remoteJob['error'] ?? null) && $remoteJob['error'] !== ''
                                        ? $remoteJob['error']
                                        : (is_string($remoteJob['cancel_reason'] ?? null) && $remoteJob['cancel_reason'] !== ''
                                            ? $remoteJob['cancel_reason']
                                            : "Remote job ended in state '{$state}'.");
                                    $deferred->reject(new RuntimeException($err));
                                });
                        },
                        function (Throwable $e) use (
                            $stopTimer,
                            $deferred,
                            &$settled,
                            &$pollInFlight,
                            &$consecutiveErrors,
                        ): void {
                            $pollInFlight = false;
                            $consecutiveErrors++;
                            if ($consecutiveErrors >= $this->maxConsecutivePollErrors && !$settled) {
                                $stopTimer();
                                $settled = true;
                                $deferred->reject(new RuntimeException(
                                    'Lost contact with remote job peer: ' . PrivacySanitizer::sanitizeString($e->getMessage()),
                                ));
                            }
                        },
                    );
                });
            },
            static function (Throwable $e) use ($deferred, &$settled): void {
                if (!$settled) {
                    $settled = true;
                    $deferred->reject(new RuntimeException(
                        'Remote job submit failed: ' . PrivacySanitizer::sanitizeString($e->getMessage()),
                    ));
                }
            },
        );

        return $deferred->promise();
    }

    private function createClient(string $endpoint): TcpTransportClient
    {
        $uri = str_starts_with($endpoint, 'tcp://') ? $endpoint : 'tcp://' . $endpoint;

        return new TcpTransportClient(
            uri: $uri,
            identity: $this->identity,
            trustStore: $this->trustStore,
            timeoutSeconds: $this->rpcTimeoutSeconds,
            loop: $this->loop,
        );
    }
}
