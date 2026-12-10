<?php

declare(strict_types=1);

namespace FluxCompat;

use Temporal\Activity;
use Temporal\Activity\ActivityInterface;
use Temporal\Activity\ActivityMethod;
use Temporal\Exception\Failure\ApplicationFailure;

#[ActivityInterface(prefix: 'Compat.')]
class CompatActivities
{
    #[ActivityMethod]
    public function transform(string $input, int $step): string
    {
        return sprintf('%s#step%d', $input, $step);
    }

    #[ActivityMethod]
    public function computeSquare(int $n): int
    {
        return $n * $n;
    }

    #[ActivityMethod]
    public function flakyWithHeartbeat(string $tag): array
    {
        $attempt = Activity::getInfo()->attempt;
        $prevHb = Activity::hasHeartbeatDetails()
            ? Activity::getHeartbeatDetails()
            : null;

        Activity::heartbeat(sprintf('hb-attempt-%d', $attempt));

        if ($attempt < 3) {
            throw new ApplicationFailure(
                sprintf('transient failure on attempt %d', $attempt),
                'TransientAttemptError',
                nonRetryable: false,
            );
        }

        return [
            'attempt' => $attempt,
            'prev_hb' => $prevHb,
            'tag' => $tag,
        ];
    }

    #[ActivityMethod]
    public function alwaysNonRetryable(string $counterFile): string
    {
        $this->atomicIncrement($counterFile);

        throw new ApplicationFailure(
            'fatal domain invariant failed',
            'FatalBusinessRuleError',
            nonRetryable: true,
        );
    }

    #[ActivityMethod]
    public function timedWork(int $sleepMs, string $label): string
    {
        if ($sleepMs > 0) {
            usleep($sleepMs * 1000);
        }
        return 'activity:' . $label;
    }

    #[ActivityMethod]
    public function recordCompensation(string $markerFile, string $workflowId): string
    {
        $dir = dirname($markerFile);
        if (!is_dir($dir)) {
            @mkdir($dir, 0777, true);
        }
        $payload = json_encode([
            'compensated' => true,
            'workflow_id' => $workflowId,
            'pid' => getmypid(),
            'ts_ms' => (int) round(microtime(true) * 1000),
        ], JSON_THROW_ON_ERROR);
        file_put_contents($markerFile, $payload, LOCK_EX);

        return 'compensated:' . $workflowId;
    }

    #[ActivityMethod]
    public function countedStep(string $counterFile, string $stepName): array
    {
        $count = $this->atomicIncrement($counterFile);
        return [
            'step' => $stepName,
            'invocations' => $count,
            'pid' => getmypid(),
        ];
    }

    #[ActivityMethod]
    public function processLargeBlob(string $blob, string $expectedSha256): array
    {
        $actualLen = strlen($blob);
        $actualSha = hash('sha256', $blob);
        if ($actualSha !== $expectedSha256) {
            throw new ApplicationFailure(
                sprintf('blob sha256 mismatch: got %s expected %s (len=%d)', $actualSha, $expectedSha256, $actualLen),
                'BlobIntegrityError',
                nonRetryable: true,
            );
        }

        // Return a modified same-size multi-MiB payload back through Activity -> Workflow -> Client
        $mutated = 'ACT_OK:' . substr($blob, 7);
        return [
            'byte_length' => strlen($mutated),
            'sha256' => hash('sha256', $mutated),
            'blob' => $mutated,
        ];
    }

    #[ActivityMethod]
    public function branchPostFork(string $preForkSeed, string $branchRunId): array
    {
        return [
            'pre_fork_seed' => $preForkSeed,
            'branch_run_id' => $branchRunId,
            'score' => (int) (crc32($branchRunId) & 0xFFFF),
        ];
    }

    private function atomicIncrement(string $counterFile): int
    {
        $dir = dirname($counterFile);
        if (!is_dir($dir)) {
            @mkdir($dir, 0777, true);
        }
        $fp = fopen($counterFile, 'c+');
        if ($fp === false) {
            throw new \RuntimeException("Unable to open counter file: {$counterFile}");
        }
        try {
            flock($fp, LOCK_EX);
            $raw = stream_get_contents($fp);
            $next = ((int) trim((string) $raw)) + 1;
            ftruncate($fp, 0);
            rewind($fp);
            fwrite($fp, (string) $next);
            fflush($fp);
            flock($fp, LOCK_UN);
            return $next;
        } finally {
            fclose($fp);
        }
    }
}
