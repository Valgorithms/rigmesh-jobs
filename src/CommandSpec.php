<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use InvalidArgumentException;
use Valgorithms\Rigmesh\Protocol\Privacy\PrivacySanitizer;

/**
 * Immutable allowlisted executable specification for AllowlistedProcessRunner.
 * Never invokes a shell and strictly validates every caller-supplied parameter.
 */
final readonly class CommandSpec
{
    private const string WORKLOAD_ID_PATTERN = '/^[A-Za-z0-9._:-]{1,128}$/D';
    private const string FLAG_PATTERN = '/^--?[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/D';
    private const string PARAM_KEY_PATTERN = '/^[A-Za-z][A-Za-z0-9_-]{0,63}$/D';

    /**
     * @param list<string> $argv Base executable and fixed args (no shell)
     * @param array<string, array{flag: string, pattern?: string, enum?: list<string>, required?: bool, type?: 'string'|'int'|'bool'}> $allowedParams
     * @param array<string, string> $envOverrides
     */
    public function __construct(
        public string $workloadId,
        public array $argv,
        public ?string $cwd = null,
        public array $allowedParams = [],
        public bool $strictParams = true,
        public int $maxTimeoutSeconds = 300,
        public array $envOverrides = [],
        public ?string $artifactManifestKey = null,
    ) {
        if (preg_match(self::WORKLOAD_ID_PATTERN, $this->workloadId) !== 1) {
            throw new InvalidArgumentException("Invalid workload_id: '{$this->workloadId}'.");
        }
        if ($this->argv === []) {
            throw new InvalidArgumentException('CommandSpec argv must not be empty.');
        }
        foreach ($this->argv as $arg) {
            if (!is_string($arg) || $arg === '' || str_contains($arg, "\0")) {
                throw new InvalidArgumentException('CommandSpec argv entries must be non-empty strings without NUL bytes.');
            }
        }
        if ($this->cwd !== null && ($this->cwd === '' || str_contains($this->cwd, "\0"))) {
            throw new InvalidArgumentException('CommandSpec cwd must be null or a non-empty path without NUL bytes.');
        }
        if ($this->maxTimeoutSeconds < 1 || $this->maxTimeoutSeconds > 86_400) {
            throw new InvalidArgumentException('maxTimeoutSeconds must be between 1 and 86400.');
        }
        foreach ($this->allowedParams as $key => $rule) {
            if (!is_string($key) || preg_match(self::PARAM_KEY_PATTERN, $key) !== 1) {
                throw new InvalidArgumentException("Invalid allowedParams key: '{$key}'.");
            }
            if (!isset($rule['flag']) || !is_string($rule['flag']) || preg_match(self::FLAG_PATTERN, $rule['flag']) !== 1) {
                throw new InvalidArgumentException("Invalid flag for param '{$key}'.");
            }
            if (isset($rule['pattern']) && (!is_string($rule['pattern']) || @preg_match($rule['pattern'], '') === false)) {
                throw new InvalidArgumentException("Invalid regex pattern for param '{$key}'.");
            }
            if (isset($rule['enum']) && !is_array($rule['enum'])) {
                throw new InvalidArgumentException("enum for param '{$key}' must be a list of strings.");
            }
            if (isset($rule['type']) && !in_array($rule['type'], ['string', 'int', 'bool'], true)) {
                throw new InvalidArgumentException("Unsupported type for param '{$key}'.");
            }
        }
        foreach ($this->envOverrides as $k => $v) {
            if (!is_string($k) || $k === '' || str_contains($k, "\0") || str_contains($k, '=') || !is_string($v) || str_contains($v, "\0")) {
                throw new InvalidArgumentException('Invalid envOverrides entry.');
            }
        }
    }

    /**
     * Build the final argv array after strictly validating every supplied parameter.
     *
     * @param array<string, mixed> $params
     * @return list<string>
     */
    public function buildArgv(array $params): array
    {
        if ($this->strictParams) {
            foreach (array_keys($params) as $key) {
                if (!is_string($key) || !array_key_exists($key, $this->allowedParams)) {
                    throw new InvalidArgumentException("Disallowed parameter '{$key}' for workload '{$this->workloadId}'.");
                }
            }
        }

        $result = $this->argv;
        foreach ($this->allowedParams as $key => $rule) {
            $present = array_key_exists($key, $params) && $params[$key] !== null;
            if (!$present) {
                if (($rule['required'] ?? false) === true) {
                    throw new InvalidArgumentException("Missing required parameter '{$key}' for workload '{$this->workloadId}'.");
                }
                continue;
            }

            $value = $params[$key];
            $type = $rule['type'] ?? 'string';
            $flag = $rule['flag'];

            if ($type === 'bool') {
                if (!is_bool($value)) {
                    throw new InvalidArgumentException("Parameter '{$key}' must be a boolean.");
                }
                if ($value) {
                    $result[] = $flag;
                }
                continue;
            }

            if ($type === 'int') {
                if (!is_int($value)) {
                    throw new InvalidArgumentException("Parameter '{$key}' must be an integer.");
                }
                $stringVal = (string) $value;
            } else {
                if (!is_string($value)) {
                    throw new InvalidArgumentException("Parameter '{$key}' must be a string.");
                }
                $stringVal = $value;
            }

            self::assertSafeValue($key, $stringVal, $type === 'int');

            if (isset($rule['enum']) && !in_array($stringVal, $rule['enum'], true)) {
                throw new InvalidArgumentException("Parameter '{$key}' value is not in the allowlisted enum.");
            }
            if (isset($rule['pattern']) && preg_match($rule['pattern'], $stringVal) !== 1) {
                throw new InvalidArgumentException("Parameter '{$key}' failed allowlist pattern validation.");
            }

            $result[] = $flag;
            $result[] = $stringVal;
        }

        return $result;
    }

    /**
     * @param array<string, mixed> $data
     */
    public static function fromArray(array $data): self
    {
        $workloadId = $data['workload_id'] ?? null;
        $argv = $data['argv'] ?? null;
        if (!is_string($workloadId) || !is_array($argv)) {
            throw new InvalidArgumentException('CommandSpec requires string workload_id and array argv.');
        }

        $cwd = isset($data['cwd']) && is_string($data['cwd']) && $data['cwd'] !== '' ? $data['cwd'] : null;
        $allowedParams = isset($data['allowed_params']) && is_array($data['allowed_params']) ? $data['allowed_params'] : [];
        $strictParams = isset($data['strict_params']) ? (bool) $data['strict_params'] : true;
        $maxTimeout = isset($data['max_timeout_seconds']) && is_int($data['max_timeout_seconds']) ? $data['max_timeout_seconds'] : 300;
        $envOverrides = isset($data['env_overrides']) && is_array($data['env_overrides']) ? $data['env_overrides'] : [];
        $manifestKey = isset($data['artifact_manifest_key']) && is_string($data['artifact_manifest_key']) && $data['artifact_manifest_key'] !== ''
            ? $data['artifact_manifest_key']
            : null;

        /** @var list<string> $argvList */
        $argvList = array_values($argv);

        return new self(
            workloadId: $workloadId,
            argv: $argvList,
            cwd: $cwd,
            allowedParams: $allowedParams,
            strictParams: $strictParams,
            maxTimeoutSeconds: $maxTimeout,
            envOverrides: $envOverrides,
            artifactManifestKey: $manifestKey,
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function toSanitizedArray(): array
    {
        return [
            'workload_id' => $this->workloadId,
            'argv_count' => count($this->argv),
            'executable' => basename($this->argv[0]),
            'cwd' => $this->cwd !== null ? PrivacySanitizer::REDACTED : null,
            'allowed_params' => array_keys($this->allowedParams),
            'strict_params' => $this->strictParams,
            'max_timeout_seconds' => $this->maxTimeoutSeconds,
            'env_override_keys' => array_keys($this->envOverrides),
            'artifact_manifest_key' => $this->artifactManifestKey,
        ];
    }

    private static function assertSafeValue(string $key, string $value, bool $allowNegativeInt): void
    {
        if (str_contains($value, "\0") || str_contains($value, "\r") || str_contains($value, "\n")) {
            throw new InvalidArgumentException("Parameter '{$key}' contains forbidden control characters.");
        }
        if (str_contains($value, '..')) {
            throw new InvalidArgumentException("Parameter '{$key}' must not contain path traversal ('..').");
        }
        if (!$allowNegativeInt && str_starts_with($value, '-')) {
            throw new InvalidArgumentException("Parameter '{$key}' must not start with '-'.");
        }
    }
}
