<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs;

use InvalidArgumentException;
use JsonException;
use RuntimeException;

/**
 * Loads allowlisted CommandSpec entries from a `rigmesh.jobs.manifest.v1` JSON file.
 * Refuses symlinks on the manifest file and its parent directory.
 */
final class JobManifestLoader
{
    public const string SCHEMA = 'rigmesh.jobs.manifest.v1';
    public const int MAX_MANIFEST_BYTES = 262_144;

    /**
     * @return array<string, CommandSpec> keyed by workload_id
     */
    public static function loadFile(string $path): array
    {
        $trimmed = rtrim($path, "\\/");
        if ($trimmed === '' || str_contains($trimmed, "\0")) {
            throw new InvalidArgumentException('Job manifest path must not be empty or contain NUL bytes.');
        }
        if (is_link($trimmed)) {
            throw new RuntimeException('Refusing symlinked job manifest file.');
        }
        $parent = dirname($trimmed);
        if ($parent !== '' && $parent !== $trimmed && is_link($parent)) {
            throw new RuntimeException('Refusing symlinked job manifest parent directory.');
        }
        if (!is_file($trimmed)) {
            throw new RuntimeException('Job manifest file does not exist.');
        }
        $size = @filesize($trimmed);
        if ($size === false || $size <= 0 || $size > self::MAX_MANIFEST_BYTES) {
            throw new RuntimeException('Job manifest file size is invalid or exceeds limit.');
        }

        $raw = @file_get_contents($trimmed);
        if ($raw === false) {
            throw new RuntimeException('Unable to read job manifest file.');
        }

        try {
            $data = json_decode($raw, true, 32, JSON_THROW_ON_ERROR);
        } catch (JsonException $e) {
            throw new RuntimeException('Failed to parse job manifest JSON.', 0, $e);
        }

        if (!is_array($data)) {
            throw new RuntimeException('Job manifest root must be a JSON object.');
        }

        return self::fromArray($data);
    }

    /**
     * @param array<string, mixed> $data
     * @return array<string, CommandSpec> keyed by workload_id
     */
    public static function fromArray(array $data): array
    {
        if (($data['schema'] ?? null) !== self::SCHEMA) {
            throw new InvalidArgumentException('Unsupported job manifest schema; expected ' . self::SCHEMA . '.');
        }
        $workloads = $data['workloads'] ?? null;
        if (!is_array($workloads)) {
            throw new InvalidArgumentException('Job manifest must contain a workloads array.');
        }

        $specs = [];
        foreach ($workloads as $entry) {
            if (!is_array($entry)) {
                throw new InvalidArgumentException('Each workload entry must be a JSON object.');
            }
            $spec = CommandSpec::fromArray($entry);
            if (isset($specs[$spec->workloadId])) {
                throw new InvalidArgumentException("Duplicate workload_id in manifest: '{$spec->workloadId}'.");
            }
            $specs[$spec->workloadId] = $spec;
        }

        return $specs;
    }
}
