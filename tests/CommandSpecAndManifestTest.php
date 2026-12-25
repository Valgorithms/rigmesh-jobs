<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\Jobs\Tests;

use InvalidArgumentException;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Valgorithms\Rigmesh\Jobs\CommandSpec;
use Valgorithms\Rigmesh\Jobs\JobManifestLoader;

final class CommandSpecAndManifestTest extends TestCase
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

    public function testBuildsValidatedArgvAndRejectsInjection(): void
    {
        $spec = new CommandSpec(
            workloadId: 'byond.render',
            argv: [PHP_BINARY, 'render.php'],
            allowedParams: [
                'map' => ['flag' => '--map', 'pattern' => '/^[a-z0-9_]+\.dmm$/D', 'required' => true],
                'zoom' => ['flag' => '--zoom', 'type' => 'int'],
                'mode' => ['flag' => '--mode', 'enum' => ['preview', 'full']],
                'grid' => ['flag' => '--grid', 'type' => 'bool'],
            ],
            strictParams: true,
        );

        $argv = $spec->buildArgv([
            'map' => 'fortress.dmm',
            'zoom' => 2,
            'mode' => 'preview',
            'grid' => true,
        ]);
        self::assertSame(
            [PHP_BINARY, 'render.php', '--map', 'fortress.dmm', '--zoom', '2', '--mode', 'preview', '--grid'],
            $argv,
        );

        $this->expectException(InvalidArgumentException::class);
        $spec->buildArgv(['map' => 'fortress.dmm', 'extra' => 'nope']);
    }

    public function testRejectsTraversalLeadingDashAndControlChars(): void
    {
        $spec = new CommandSpec(
            workloadId: 'demo.safe',
            argv: [PHP_BINARY, '-v'],
            allowedParams: [
                'target' => ['flag' => '--target'],
            ],
        );

        foreach (['../secret', '--override', "bad\nvalue", "bad\0value"] as $bad) {
            try {
                $spec->buildArgv(['target' => $bad]);
                self::fail("Expected rejection for value: {$bad}");
            } catch (InvalidArgumentException) {
                self::addToAssertionCount(1);
            }
        }
    }

    public function testManifestLoaderParsesValidManifestAndSanitizes(): void
    {
        $dir = $this->makeTempDir();
        $manifest = $dir . DIRECTORY_SEPARATOR . 'jobs.manifest.json';
        file_put_contents($manifest, json_encode([
            'schema' => JobManifestLoader::SCHEMA,
            'workloads' => [
                [
                    'workload_id' => 'php.version',
                    'argv' => [PHP_BINARY, '-v'],
                    'cwd' => $dir,
                    'max_timeout_seconds' => 30,
                    'env_overrides' => ['RIGMESH_TEST_TOKEN' => 'secret'],
                ],
            ],
        ], JSON_THROW_ON_ERROR));

        $specs = JobManifestLoader::loadFile($manifest);
        self::assertArrayHasKey('php.version', $specs);
        $sanitized = $specs['php.version']->toSanitizedArray();
        self::assertSame('[REDACTED]', $sanitized['cwd']);
        self::assertSame(['RIGMESH_TEST_TOKEN'], $sanitized['env_override_keys']);
    }

    public function testManifestLoaderRefusesSymlink(): void
    {
        $dir = $this->makeTempDir();
        $real = $dir . DIRECTORY_SEPARATOR . 'real.json';
        file_put_contents($real, json_encode(['schema' => JobManifestLoader::SCHEMA, 'workloads' => []]));
        $link = $dir . DIRECTORY_SEPARATOR . 'link.json';

        if (!@symlink($real, $link)) {
            self::markTestSkipped('Symlink creation is not permitted in this environment.');
        }

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('symlink');
        JobManifestLoader::loadFile($link);
    }

    private function makeTempDir(): string
    {
        $dir = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'rigmesh-manifest-test-' . bin2hex(random_bytes(6));
        mkdir($dir, 0700, true);
        $this->tempDirs[] = $dir;

        return $dir;
    }
}
