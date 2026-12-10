<?php

declare(strict_types=1);

require __DIR__ . '/vendor/autoload.php';

use Carbon\CarbonInterval;
use FluxCompat\T01Workflow;
use FluxCompat\T02Workflow;
use FluxCompat\T03Workflow;
use FluxCompat\T04Workflow;
use FluxCompat\T05Workflow;
use FluxCompat\T06Workflow;
use FluxCompat\T07ParentWorkflow;
use FluxCompat\T08Workflow;
use FluxCompat\T09Workflow;
use FluxCompat\T10Workflow;
use FluxCompat\T11ScheduledWorkflow;
use FluxCompat\T12ForkableWorkflow;
use FluxCompat\T12LargePayloadWorkflow;
use Grpc\BaseStub;
use Grpc\ChannelCredentials;
use Temporal\Api\Common\V1\Payload;
use Temporal\Api\Common\V1\Payloads;
use Temporal\Api\Common\V1\WorkflowExecution as ProtoWorkflowExecution;
use Temporal\Api\Enums\V1\WorkflowExecutionStatus;
use Temporal\Api\Query\V1\WorkflowQuery;
use Temporal\Api\Workflowservice\V1\DescribeWorkflowExecutionRequest;
use Temporal\Api\Workflowservice\V1\GetWorkflowExecutionHistoryRequest;
use Temporal\Api\Workflowservice\V1\QueryWorkflowRequest;
use Temporal\Api\Workflowservice\V1\WorkflowServiceClient;
use Psr\Log\NullLogger;
use Temporal\Client\ClientOptions;
use Temporal\Client\Common\RpcRetryOptions;
use Temporal\Client\GRPC\ServiceClient;
use Temporal\Client\Schedule\Action\StartWorkflowAction;
use Temporal\Client\Schedule\Schedule;
use Temporal\Client\Schedule\ScheduleOptions;
use Temporal\Client\Schedule\Spec\ScheduleSpec;
use Temporal\Client\ScheduleClient;
use Temporal\Client\WorkflowClient;
use Temporal\Client\WorkflowOptions;
use Temporal\Common\PayloadLimitOptions;
use Temporal\Exception\Client\WorkflowFailedException;
use Temporal\Exception\Failure\CanceledFailure;

ini_set('memory_limit', '512M');
pcntl_async_signals(true);
pcntl_signal(SIGALRM, static function (): never {
    throw new \RuntimeException('Strict per-test SIGALRM wall-clock timeout exceeded');
});

final class RoadRunnerProcess
{
    /** @var resource|null */
    private $proc = null;
    private string $logFile;
    private string $address;
    private string $namespace;
    private string $taskQueue;

    public function __construct(string $logFile, string $address, string $namespace, string $taskQueue)
    {
        $this->logFile = $logFile;
        $this->address = $address;
        $this->namespace = $namespace;
        $this->taskQueue = $taskQueue;
    }

    public function start(): void
    {
        $this->stop();
        $dir = dirname($this->logFile);
        if (!is_dir($dir)) {
            @mkdir($dir, 0777, true);
        }

        $cmd = sprintf(
            'rr serve -c %s -o temporal.address=%s -o temporal.namespace=%s',
            escapeshellarg(__DIR__ . '/.rr.yaml'),
            escapeshellarg($this->address),
            escapeshellarg($this->namespace),
        );

        $env = array_merge($_ENV, getenv(), [
            'TEMPORAL_ADDRESS' => $this->address,
            'TEMPORAL_NAMESPACE' => $this->namespace,
            'TEMPORAL_TASK_QUEUE' => $this->taskQueue,
        ]);

        $descriptors = [
            0 => ['file', '/dev/null', 'r'],
            1 => ['file', $this->logFile, 'a'],
            2 => ['file', $this->logFile, 'a'],
        ];

        $proc = proc_open($cmd, $descriptors, $pipes, __DIR__, $env);
        if (!is_resource($proc)) {
            throw new \RuntimeException('Failed to spawn RoadRunner (`rr serve`)');
        }
        $this->proc = $proc;

        // Wait for RoadRunner Goridge RPC (127.0.0.1:6001) & worker registration
        $deadline = microtime(true) + 12.0;
        $rpcReady = false;
        while (microtime(true) < $deadline) {
            $status = proc_get_status($this->proc);
            if (!$status['running']) {
                throw new \RuntimeException(
                    "RoadRunner exited prematurely (code={$status['exitcode']}):\n" . $this->tailLogs(60),
                );
            }
            $sock = @fsockopen('127.0.0.1', 6001, $errno, $errstr, 0.2);
            if (is_resource($sock)) {
                fclose($sock);
                $rpcReady = true;
                break;
            }
            usleep(100_000);
        }

        if (!$rpcReady) {
            throw new \RuntimeException("Timed out waiting for RoadRunner RPC port 6001:\n" . $this->tailLogs(60));
        }

        // Brief settle so Go Temporal poller connects to fluxd task queue
        usleep(600_000);
    }

    public function restart(): void
    {
        file_put_contents($this->logFile, "\n=== ROADRUNNER RESTART ===\n", FILE_APPEND);
        $this->stop();
        $this->start();
    }

    public function stop(): void
    {
        if (!is_resource($this->proc)) {
            return;
        }
        $status = proc_get_status($this->proc);
        if ($status['running']) {
            @proc_terminate($this->proc, SIGTERM);
            $deadline = microtime(true) + 5.0;
            while (microtime(true) < $deadline) {
                $st = proc_get_status($this->proc);
                if (!$st['running']) {
                    break;
                }
                usleep(50_000);
            }
            $st = proc_get_status($this->proc);
            if ($st['running']) {
                @proc_terminate($this->proc, SIGKILL);
            }
        }
        @proc_close($this->proc);
        $this->proc = null;
    }

    public function tailLogs(int $lines = 40): string
    {
        if (!is_file($this->logFile)) {
            return '(no rr.log)';
        }
        $all = file($this->logFile, FILE_IGNORE_NEW_LINES) ?: [];
        return implode("\n", array_slice($all, -$lines));
    }
}

function assertTrue(bool $cond, string $message): void
{
    if (!$cond) {
        throw new \RuntimeException('Assertion failed: ' . $message);
    }
}

function assertSameValue(mixed $expected, mixed $actual, string $label): void
{
    if ($expected !== $actual) {
        throw new \RuntimeException(sprintf(
            '%s mismatch: expected %s, got %s',
            $label,
            json_encode($expected, JSON_UNESCAPED_SLASHES),
            json_encode($actual, JSON_UNESCAPED_SLASHES),
        ));
    }
}

function createLargeMessageServiceClient(string $address, int $maxBytes = 67_108_864): ServiceClient
{
    $sc = new ServiceClient(
        static fn(): BaseStub => new WorkflowServiceClient($address, [
            'credentials' => ChannelCredentials::createInsecure(),
            'grpc.max_receive_message_length' => $maxBytes,
            'grpc.max_send_message_length' => $maxBytes,
        ]),
    );
    return $sc->withPayloadLimits(
        new PayloadLimitOptions($maxBytes, 1024 * 1024),
        new NullLogger(),
    );
}

/**
 * Execute a raw Flux control query (`__flux_fork__` or `__flux_prune__`) via PHP `ServiceClient::QueryWorkflow`.
 *
 * @param array<string, mixed> $payloadObj
 * @return array<string, mixed>
 */
function rawFluxQuery(
    ServiceClient $serviceClient,
    string $namespace,
    string $workflowId,
    string $runId,
    string $queryType,
    array $payloadObj,
): array {
    $payload = new Payload();
    $payload->setMetadata(['encoding' => 'json/plain']);
    $payload->setData(json_encode($payloadObj, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));

    $payloads = new Payloads();
    $payloads->setPayloads([$payload]);

    $query = new WorkflowQuery();
    $query->setQueryType($queryType);
    $query->setQueryArgs($payloads);

    $exec = new ProtoWorkflowExecution();
    $exec->setWorkflowId($workflowId);
    if ($runId !== '') {
        $exec->setRunId($runId);
    }

    $req = new QueryWorkflowRequest();
    $req->setNamespace($namespace);
    $req->setExecution($exec);
    $req->setQuery($query);

    $resp = $serviceClient->QueryWorkflow($req);
    assertTrue($resp->hasQueryResult(), "{$queryType} returned empty query_result");
    $resultPayloads = $resp->getQueryResult()->getPayloads();
    assertTrue(count($resultPayloads) > 0, "{$queryType} returned 0 payloads");

    $decoded = json_decode($resultPayloads[0]->getData(), true, 512, JSON_THROW_ON_ERROR);
    assertTrue(is_array($decoded), "{$queryType} did not decode to array");
    return $decoded;
}

function waitUntilTimerStarted(
    ServiceClient $serviceClient,
    string $namespace,
    string $workflowId,
    string $runId,
    float $timeoutSec = 8.0,
): void {
    $deadline = microtime(true) + $timeoutSec;
    while (microtime(true) < $deadline) {
        $exec = new ProtoWorkflowExecution();
        $exec->setWorkflowId($workflowId);
        $exec->setRunId($runId);

        $req = new GetWorkflowExecutionHistoryRequest();
        $req->setNamespace($namespace);
        $req->setExecution($exec);

        $resp = $serviceClient->GetWorkflowExecutionHistory($req);
        if ($resp->hasHistory()) {
            foreach ($resp->getHistory()->getEvents() as $ev) {
                if ($ev->hasTimerStartedEventAttributes()) {
                    return;
                }
            }
        }
        usleep(40_000);
    }
    throw new \RuntimeException("Timed out waiting for TimerStarted on {$workflowId} / {$runId}");
}

$address = getenv('TEMPORAL_ADDRESS') ?: '127.0.0.1:7233';
$namespace = getenv('TEMPORAL_NAMESPACE') ?: 'default';
$runTag = bin2hex(random_bytes(4));
$taskQueue = getenv('TEMPORAL_TASK_QUEUE') ?: ('flux-php-compat-' . $runTag);
$workDir = '/tmp/flux-php-compat-' . $runTag;
@mkdir($workDir, 0777, true);

$rrLogFile = $workDir . '/rr.log';
$externalRr = in_array('--external-rr', $argv, true);
$onlyFilter = getenv('TEST_FILTER') ?: '';

$rr = new RoadRunnerProcess($rrLogFile, $address, $namespace, $taskQueue);

$defaultServiceClient = ServiceClient::create($address);
$largeServiceClient = createLargeMessageServiceClient($address, 64 * 1024 * 1024);

$clientOptions = (new ClientOptions())->withNamespace($namespace);
$client = WorkflowClient::create($defaultServiceClient, $clientOptions)->withTimeout(25.0);
$largeClient = WorkflowClient::create($largeServiceClient, $clientOptions)->withTimeout(30.0);
$scheduleClient = ScheduleClient::create($defaultServiceClient, $clientOptions)->withTimeout(25.0);

$wfOpts = static fn(string $prefix): WorkflowOptions => (new WorkflowOptions())
    ->withTaskQueue($taskQueue)
    ->withWorkflowId(sprintf('php-%s-%s-%s', $prefix, $runTag, bin2hex(random_bytes(3))))
    ->withWorkflowExecutionTimeout(CarbonInterval::seconds(60));

$tests = [
    'T01_SequentialAndParallelActivities' => static function () use ($client, $wfOpts): string {
        $wf = $client->newWorkflowStub(T01Workflow::class, $wfOpts('t01'));
        $run = $client->start($wf, 'flux', [2, 4, 6, 9]);
        $res = $run->getResult('array', 20);

        assertSameValue('flux#step1#step2', $res['sequential'] ?? null, 'T01 sequential');
        assertSameValue([4, 16, 36, 81], $res['parallel_squares'] ?? null, 'T01 parallel Promise::all');
        return 'seq=flux#step1#step2, fanout=[4,16,36,81]';
    },

    'T02_RetriesHeartbeatsAndNonRetryable' => static function () use ($client, $wfOpts, $workDir): string {
        $counterFile = $workDir . '/t02_non_retry.count';
        $wf = $client->newWorkflowStub(T02Workflow::class, $wfOpts('t02'));
        $run = $client->start($wf, 'retry-hb', $counterFile);
        $res = $run->getResult('array', 20);

        assertSameValue(3, $res['flaky']['attempt'] ?? null, 'T02 retry attempt count');
        assertSameValue('hb-attempt-2', $res['flaky']['prev_hb'] ?? null, 'T02 heartbeat details across retries');
        assertSameValue(true, $res['non_retry_caught'] ?? null, 'T02 nonRetryable caught');
        assertSameValue('FatalBusinessRuleError', $res['non_retry_type'] ?? null, 'T02 nonRetryable type');
        assertSameValue(true, $res['non_retry_flag'] ?? null, 'T02 nonRetryable flag');

        $nonRetryInvocations = (int) trim((string) @file_get_contents($counterFile));
        assertSameValue(1, $nonRetryInvocations, 'T02 nonRetryable exact single invocation');
        return "attempt=3, prev_hb={$res['flaky']['prev_hb']}, nonRetryAttempts={$nonRetryInvocations}";
    },

    'T03_DurableTimersAndPromiseAny' => static function () use ($client, $wfOpts): string {
        $wf = $client->newWorkflowStub(T03Workflow::class, $wfOpts('t03'));
        $run = $client->start($wf);
        $res = $run->getResult('array', 25);

        assertTrue(($res['elapsed_logical_sec'] ?? 0) >= 1, 'T03 timer logical seconds >= 1');
        assertSameValue('activity:fast-activity', $res['race1_winner'] ?? null, 'T03 Promise::any fast activity');
        assertSameValue('timer:fast-120ms', $res['race2_winner'] ?? null, 'T03 Promise::any fast timer');
        return "race1={$res['race1_winner']}, race2={$res['race2_winner']}";
    },

    'T04_SignalsAndSignalWithStart' => static function () use ($client, $wfOpts): string {
        // Part A: normal start + multiple #[SignalMethod] calls + Workflow::await
        $wfA = $client->newWorkflowStub(T04Workflow::class, $wfOpts('t04a'));
        $runA = $client->start($wfA, 'standard');
        $wfA->addItem('alpha');
        $wfA->addItem('beta');
        $wfA->complete();
        $resA = $runA->getResult('array', 20);
        assertSameValue(['alpha', 'beta'], $resA['items'] ?? null, 'T04 signal items');

        // Part B: startWithSignal (SignalWithStartWorkflowExecution)
        $wfB = $client->newWorkflowStub(T04Workflow::class, $wfOpts('t04b'));
        $runB = $client->startWithSignal($wfB, 'addItem', ['bootstrapped'], ['signal-with-start']);
        $wfB->addItem('followup');
        $wfB->complete();
        $resB = $runB->getResult('array', 20);
        assertSameValue('signal-with-start', $resB['mode'] ?? null, 'T04B mode');
        assertSameValue(['bootstrapped', 'followup'], $resB['items'] ?? null, 'T04B startWithSignal items');
        return 'signals=[alpha,beta], startWithSignal=[bootstrapped,followup]';
    },

    'T05_QueriesRunningAndCompleted' => static function () use ($client, $wfOpts, $rr, $externalRr): string {
        $opts = $wfOpts('t05');
        $wf = $client->newWorkflowStub(T05Workflow::class, $opts);
        $run = $client->start($wf, 'qseed');
        $wfId = $run->getExecution()->getID();
        $runId = $run->getExecution()->getRunID();

        // 1. Query while RUNNING (hits RoadRunner sticky cache)
        $runningStatus = null;
        $deadline = microtime(true) + 10.0;
        while (microtime(true) < $deadline) {
            $st = $wf->getStatus();
            if (($st['phase'] ?? '') === 'waiting_signal') {
                $runningStatus = $st;
                break;
            }
            usleep(40_000);
        }
        assertTrue($runningStatus !== null, 'T05 query while RUNNING reached waiting_signal');
        assertSameValue('qseed#step1', $runningStatus['value'] ?? null, 'T05 RUNNING query value');

        // 2. Complete the workflow
        $wf->releaseWorkflow('approved');
        $finalRes = $run->getResult('array', 20);
        assertSameValue('completed', $finalRes['phase'] ?? null, 'T05 final result phase');

        // 3. Query after COMPLETED (also test after RoadRunner sticky cache flush via restart when managed)
        $closedStub1 = $client->newRunningWorkflowStub(T05Workflow::class, $wfId, $runId);
        $closedStatus1 = $closedStub1->getStatus();
        assertSameValue('completed', $closedStatus1['phase'] ?? null, 'T05 COMPLETED query phase (pre-evict)');
        assertSameValue('qseed#step1#step2', $closedStatus1['value'] ?? null, 'T05 COMPLETED query value');

        if (!$externalRr) {
            // Restart RoadRunner to guarantee empty sticky cache -> forces full history replay query on COMPLETED workflow!
            $rr->restart();
            $closedStub2 = $client->newRunningWorkflowStub(T05Workflow::class, $wfId, $runId);
            $closedStatus2 = $closedStub2->getStatus();
            assertSameValue('completed', $closedStatus2['phase'] ?? null, 'T05 COMPLETED replay query phase');
            assertSameValue(['approved'], $closedStatus2['notes'] ?? null, 'T05 COMPLETED replay query notes');
        }

        return 'running=waiting_signal, completed_replay=qseed#step1#step2';
    },

    'T06_WorkflowUpdatesAndValidator' => static function () use ($client, $wfOpts): string {
        $wf = $client->newWorkflowStub(T06Workflow::class, $wfOpts('t06'));
        $run = $client->start($wf, 100);

        // Valid update #1
        $bal1 = $wf->applyDelta(25);
        assertSameValue(125, $bal1, 'T06 valid update #1');

        // Invalid update (-10) must be rejected by #[UpdateValidatorMethod] without failing workflow
        $validatorRejected = false;
        $rejectClass = '';
        try {
            $wf->applyDelta(-10);
        } catch (\Throwable $e) {
            $validatorRejected = true;
            $rejectClass = $e::class;
        }
        assertTrue($validatorRejected, 'T06 invalid update (-10) must throw rejection exception');

        // Valid update #2 proves workflow remained healthy after validator rejection
        $bal2 = $wf->applyDelta(17);
        assertSameValue(142, $bal2, 'T06 valid update #2 after rejection');

        $wf->closeAccount();
        $final = $run->getResult('array', 20);
        assertSameValue(142, $final['balance'] ?? null, 'T06 final balance');
        assertSameValue([25, 17], $final['applied'] ?? null, 'T06 applied updates');

        return "balance=142, rejected={$rejectClass}";
    },

    'T07_ChildWorkflowsFanOut' => static function () use ($client, $wfOpts): string {
        $wf = $client->newWorkflowStub(T07ParentWorkflow::class, $wfOpts('t07'));
        $run = $client->start($wf, [3, 5, 7]);
        $res = $run->getResult('array', 25);

        assertSameValue(3, $res['count'] ?? null, 'T07 child count');
        assertSameValue(9 + 25 + 49, $res['sum_of_squares'] ?? null, 'T07 sum of squares');
        assertSameValue('child-2#step49', $res['children'][2]['label'] ?? null, 'T07 child #2 label');
        return 'children=3, sum_of_squares=83';
    },

    'T08_ContinueAsNew' => static function () use ($client, $wfOpts): string {
        $wf = $client->newWorkflowStub(T08Workflow::class, $wfOpts('t08'));
        $run = $client->start($wf, 1, 3);
        $res = $run->getResult('array', 25);

        assertSameValue(3, $res['final_iteration'] ?? null, 'T08 final iteration');
        assertSameValue(['can#step1', 'can#step2', 'can#step3'], $res['trail'] ?? null, 'T08 state trail');
        assertSameValue(3, $res['distinct_runs'] ?? null, 'T08 3 distinct ContinueAsNew run_ids');
        return 'iterations=3, distinct_runs=3';
    },

    'T09_CancellationAndCompensation' => static function () use ($client, $defaultServiceClient, $namespace, $wfOpts, $workDir): string {
        $markerFile = $workDir . '/t09_comp.json';
        $wf = $client->newWorkflowStub(T09Workflow::class, $wfOpts('t09'));
        $run = $client->start($wf, $markerFile);
        $wfId = $run->getExecution()->getID();
        $runId = $run->getExecution()->getRunID();

        // Wait until workflow enters cancellable timer scope
        $deadline = microtime(true) + 10.0;
        $ready = false;
        while (microtime(true) < $deadline) {
            if ($wf->isReadyForCancel()) {
                $ready = true;
                break;
            }
            usleep(40_000);
        }
        assertTrue($ready, 'T09 workflow readyForCancel');

        // Request cancellation via untyped running stub ($run->cancel() equivalent on WorkflowStubInterface)
        $runningStub = $client->newUntypedRunningWorkflowStub($wfId, $runId, 'T09Workflow');
        $runningStub->cancel('test-driven cancellation');

        $canceledThrown = false;
        try {
            $run->getResult('array', 20);
        } catch (WorkflowFailedException $e) {
            assertTrue(
                $e->getPrevious() instanceof CanceledFailure,
                'T09 WorkflowFailedException wraps CanceledFailure',
            );
            $canceledThrown = true;
        }
        assertTrue($canceledThrown, 'T09 getResult threw WorkflowFailedException(CanceledFailure)');

        assertTrue(is_file($markerFile), 'T09 asyncDetached compensation marker file written');
        $marker = json_decode((string) file_get_contents($markerFile), true, 512, JSON_THROW_ON_ERROR);
        assertSameValue(true, $marker['compensated'] ?? null, 'T09 compensated flag');
        assertSameValue($wfId, $marker['workflow_id'] ?? null, 'T09 compensated workflow_id');

        // Also confirm server execution status is WORKFLOW_EXECUTION_STATUS_CANCELED
        $exec = new ProtoWorkflowExecution();
        $exec->setWorkflowId($wfId);
        $exec->setRunId($runId);
        $descReq = new DescribeWorkflowExecutionRequest();
        $descReq->setNamespace($namespace);
        $descReq->setExecution($exec);
        $descResp = $defaultServiceClient->DescribeWorkflowExecution($descReq);
        assertSameValue(
            WorkflowExecutionStatus::WORKFLOW_EXECUTION_STATUS_CANCELED,
            $descResp->getWorkflowExecutionInfo()->getStatus(),
            'T09 DescribeWorkflowExecution CANCELED status',
        );

        return 'status=CANCELED, asyncDetached_compensated=true';
    },

    'T10_RoadRunnerRestartMidWorkflow' => static function () use ($client, $wfOpts, $workDir, $rr, $externalRr): string {
        assertTrue(!$externalRr, 'T10 requires managed RoadRunner process to restart mid-workflow');
        $step1Counter = $workDir . '/t10_step1.count';
        $step2Counter = $workDir . '/t10_step2.count';

        $wf = $client->newWorkflowStub(T10Workflow::class, $wfOpts('t10'));
        $run = $client->start($wf, $step1Counter, $step2Counter);
        $wfId = $run->getExecution()->getID();
        $runId = $run->getExecution()->getRunID();

        // Wait until Step 1 has completed and workflow is parked on Workflow::await(...)
        $deadline = microtime(true) + 10.0;
        $parked = false;
        while (microtime(true) < $deadline) {
            if ($wf->isWaitingForRestart()) {
                $parked = true;
                break;
            }
            usleep(40_000);
        }
        assertTrue($parked, 'T10 workflow parked waiting for RR restart');
        assertSameValue(1, (int) trim((string) file_get_contents($step1Counter)), 'T10 step1 count before restart');

        // Kill & restart RoadRunner (`rr serve`) mid-workflow -> fresh sticky cache!
        $rr->restart();

        // Resume workflow via fresh stub; new RR worker must fetch & replay full history from fluxd
        $resumedStub = $client->newRunningWorkflowStub(T10Workflow::class, $wfId, $runId);
        $resumedStub->resumeAfterRestart('replayed-from-fluxd');
        $res = $run->getResult('array', 25);

        assertSameValue('replayed-from-fluxd', $res['resume_payload'] ?? null, 'T10 resume payload');
        assertSameValue(1, (int) trim((string) file_get_contents($step1Counter)), 'T10 step1 NOT re-executed on replay');
        assertSameValue(1, (int) trim((string) file_get_contents($step2Counter)), 'T10 step2 executed once');

        return 'step1_invocations=1 (replayed), step2_invocations=1';
    },

    'T11_SchedulesAndVisibility' => static function () use ($client, $scheduleClient, $taskQueue, $runTag): string {
        $scheduleId = sprintf('php-sched-%s-%s', $runTag, bin2hex(random_bytes(3)));
        $scheduledWfPrefix = sprintf('php-t11-wf-%s', $runTag);

        $schedule = Schedule::new()
            ->withAction(
                StartWorkflowAction::new('T11ScheduledWorkflow')
                    ->withWorkflowId($scheduledWfPrefix)
                    ->withTaskQueue($taskQueue)
                    ->withInput(['scheduled-run'])
                    ->withWorkflowExecutionTimeout(CarbonInterval::seconds(30)),
            )
            ->withSpec(
                ScheduleSpec::new()->withAddedInterval(CarbonInterval::hours(24)),
            );

        $handle = $scheduleClient->createSchedule(
            $schedule,
            ScheduleOptions::new(),
            $scheduleId,
        );

        try {
            // Trigger immediate execution
            $handle->trigger();

            // Poll describe() until triggered workflow appears and finishes
            $triggeredWfId = '';
            $triggeredRunId = '';
            $deadline = microtime(true) + 12.0;
            while (microtime(true) < $deadline) {
                $desc = $handle->describe();
                foreach ($desc->info->recentActions as $act) {
                    if ($act->startWorkflowResult->getID() !== '') {
                        $triggeredWfId = $act->startWorkflowResult->getID();
                        $triggeredRunId = $act->startWorkflowResult->getRunID();
                        break 2;
                    }
                }
                foreach ($desc->info->runningWorkflows as $rw) {
                    if ($rw->getID() !== '') {
                        $triggeredWfId = $rw->getID();
                        $triggeredRunId = $rw->getRunID();
                        break 2;
                    }
                }
                usleep(100_000);
            }

            assertTrue($triggeredWfId !== '', 'T11 schedule trigger produced workflow execution');
            $schedStub = $client->newUntypedRunningWorkflowStub(
                $triggeredWfId,
                $triggeredRunId !== '' ? $triggeredRunId : null,
                'T11ScheduledWorkflow',
            );
            $schedRes = $schedStub->getResult('array', 20);
            assertSameValue('scheduled-run#step11', $schedRes['transformed'] ?? null, 'T11 scheduled workflow output');

            $finalDesc = $handle->describe();
            assertTrue($finalDesc->info->numActions >= 1, 'T11 schedule numActions >= 1');
        } finally {
            $handle->delete();
        }

        // Visibility: listWorkflowExecutions + countWorkflowExecutions
        $visQuery = "WorkflowType = 'T11ScheduledWorkflow'";
        $paginator = $client->listWorkflowExecutions($visQuery);
        $foundIds = [];
        foreach ($paginator as $execInfo) {
            $foundIds[] = $execInfo->execution->getID();
        }
        assertTrue(in_array($triggeredWfId, $foundIds, true), "T11 visibility list found {$triggeredWfId}");

        $countObj = $client->countWorkflowExecutions($visQuery);
        assertTrue($countObj->count >= 1, 'T11 countWorkflowExecutions >= 1');

        return "schedule_actions>=1, listed_wf={$triggeredWfId}, count={$countObj->count}";
    },

    'T12_LargePayloadAndFluxFork' => static function () use (
        $client,
        $largeClient,
        $defaultServiceClient,
        $largeServiceClient,
        $namespace,
        $wfOpts,
        $workDir,
    ): string {
        // --- Part A: Multi-MiB Payloads (3.5 MiB default client + 6.0 MiB tuned client) without S3 DataConverter ---
        $chunk = str_repeat('FluxPhpLargePayload0123456789ABCDEF', 1024); // 35 KiB deterministic printable chunk

        // A1: 3.5 MiB (3,670,016 bytes) fits under PHP ext-grpc default 4 MiB (4,194,304 B) max_receive_message_length
        $size35 = (int) (3.5 * 1024 * 1024);
        $blob35 = substr(str_repeat($chunk, (int) ceil($size35 / strlen($chunk))), 0, $size35);
        $wf35 = $client->newWorkflowStub(T12LargePayloadWorkflow::class, $wfOpts('t12-35m'));
        $res35 = $client->start($wf35, $blob35, hash('sha256', $blob35))->getResult('array', 25);
        assertSameValue($size35, $res35['output_len'] ?? null, 'T12 3.5MiB default ServiceClient output_len');

        // A2: 6.0 MiB (6,291,456 bytes) exceeds PHP ext-grpc default 4 MiB receive cap, succeeds with 64 MiB channel opts
        $blobSize = 6 * 1024 * 1024; // 6.0 MiB
        $blob = substr(str_repeat($chunk, (int) ceil($blobSize / strlen($chunk))), 0, $blobSize);
        $expectedSha = hash('sha256', $blob);

        $largeOpts = $wfOpts('t12-6m');
        $largeWf = $largeClient->newWorkflowStub(T12LargePayloadWorkflow::class, $largeOpts);
        $largeRun = $largeClient->start($largeWf, $blob, $expectedSha);

        $default4MiBRejected = false;
        try {
            $noRetryDefaultClient = $client
                ->withRetryOptions((new RpcRetryOptions())->withMaximumAttempts(1))
                ->withTimeout(10.0);
            $unconfiguredStub = $noRetryDefaultClient->newUntypedRunningWorkflowStub(
                $largeRun->getExecution()->getID(),
                $largeRun->getExecution()->getRunID(),
                'T12LargePayloadWorkflow',
            );
            $unconfiguredStub->getResult('array', 10);
        } catch (\Throwable $e) {
            $combinedMsg = strtolower($e->getMessage() . ' ' . ($e->getPrevious()?->getMessage() ?? ''));
            if (str_contains($combinedMsg, '4194304') || str_contains($combinedMsg, 'larger than max')) {
                $default4MiBRejected = true;
            } else {
                throw $e;
            }
        }

        $blobRes = $largeRun->getResult('array', 25);
        assertSameValue($blobSize, $blobRes['input_len'] ?? null, 'T12 6MiB input_len');
        assertSameValue($blobSize, $blobRes['output_len'] ?? null, 'T12 6MiB output_len');
        assertSameValue(
            $blobRes['output_sha256'] ?? '',
            hash('sha256', (string) ($blobRes['output_blob'] ?? '')),
            'T12 6MiB end-to-end returned blob sha256',
        );

        // --- Part B: Live Flux Copy-on-Write __flux_fork__ + __flux_prune__ from PHP ---
        $seedCounterFile = $workDir . '/t12_fork_seed.count';
        $forkOpts = $wfOpts('t12-fork');
        $forkWf = $client->newWorkflowStub(T12ForkableWorkflow::class, $forkOpts);
        $parentRun = $client->start($forkWf, 'cow-trunk-seed', $seedCounterFile);
        $forkWfId = $parentRun->getExecution()->getID();
        $parentRunId = $parentRun->getExecution()->getRunID();

        // Wait until pre-fork activity completed and parent is parked at durable barrier timer
        waitUntilTimerStarted($largeServiceClient, $namespace, $forkWfId, $parentRunId, 10.0);
        assertSameValue(1, (int) trim((string) file_get_contents($seedCounterFile)), 'T12 pre-fork seed ran once');

        // Invoke Flux Copy-on-Write __flux_fork__ via PHP ServiceClient::QueryWorkflow
        $forkResp = rawFluxQuery(
            $defaultServiceClient,
            $namespace,
            $forkWfId,
            $parentRunId,
            '__flux_fork__',
            [
                'branch_count' => 3,
                'request_id' => 'php-fork-' . bin2hex(random_bytes(6)),
                'wake_sleeping_timers' => true,
            ],
        );

        $branchRunIds = $forkResp['run_ids'] ?? [];
        $forkLatencyNs = (int) ($forkResp['fork_latency_ns'] ?? 0);
        assertSameValue(3, count($branchRunIds), 'T12 __flux_fork__ returned 3 branch run_ids');

        // Await all 3 Copy-on-Write forked branches
        $branchResults = [];
        foreach ($branchRunIds as $bRunId) {
            $bStub = $client->newUntypedRunningWorkflowStub($forkWfId, (string) $bRunId, 'T12ForkableWorkflow');
            $bOut = $bStub->getResult('array', 20);
            assertSameValue($bRunId, $bOut['branch_run_id'] ?? null, 'T12 branch_run_id');
            assertSameValue(1, $bOut['pre_fork']['invocations'] ?? null, 'T12 branch inherited pre-fork step');
            assertSameValue('cow-trunk-seed', $bOut['post_fork']['pre_fork_seed'] ?? null, 'T12 branch post_fork seed');
            $branchResults[$bRunId] = $bOut;
        }

        // Confirm pre-fork activity was NEVER re-executed across the 3 forked branches
        assertSameValue(
            1,
            (int) trim((string) file_get_contents($seedCounterFile)),
            'T12 CoW replay kept pre-fork activity execution count == 1',
        );

        // Prune sleeping parent trunk + 2 losing branches via __flux_prune__
        $toPrune = [$parentRunId, $branchRunIds[1], $branchRunIds[2]];
        $pruneResp = rawFluxQuery(
            $defaultServiceClient,
            $namespace,
            $forkWfId,
            (string) $branchRunIds[0],
            '__flux_prune__',
            ['run_ids' => $toPrune],
        );
        $prunedCount = (int) ($pruneResp['pruned_count'] ?? 0);
        assertTrue($prunedCount >= 1, 'T12 __flux_prune__ released CoW branches');

        $forkUs = round($forkLatencyNs / 1000.0, 1);
        $defaultProbe = $default4MiBRejected ? 'confirmed_4MiB_php_ext_grpc_cap' : 'passed_default';
        return "3.5MiB_default=OK, 6.0MiB_tuned=OK ({$defaultProbe}), fork_3_branches={$forkUs}us, pruned={$prunedCount}";
    },
];

$results = [];
$failed = 0;

try {
    if (!$externalRr) {
        $rr->start();
    }

    foreach ($tests as $name => $fn) {
        if ($onlyFilter !== '' && !str_contains($name, $onlyFilter)) {
            continue;
        }
        $t0 = hrtime(true);
        pcntl_alarm(40);
        try {
            $detail = $fn();
            pcntl_alarm(0);
            $ms = round((hrtime(true) - $t0) / 1_000_000, 1);
            $results[] = [
                'test' => $name,
                'status' => 'PASS',
                'latency_ms' => $ms,
                'detail' => $detail,
                'error' => null,
                'rr_log_tail' => null,
            ];
            fwrite(STDOUT, sprintf("[PASS] %-40s (%7.1f ms) %s\n", $name, $ms, $detail));
        } catch (\Throwable $e) {
            pcntl_alarm(0);
            $ms = round((hrtime(true) - $t0) / 1_000_000, 1);
            $failed++;
            $errStr = sprintf(
                "%s: %s at %s:%d",
                $e::class,
                $e->getMessage(),
                basename($e->getFile()),
                $e->getLine(),
            );
            if ($e->getPrevious() !== null) {
                $p = $e->getPrevious();
                $errStr .= sprintf(" | cause=%s: %s", $p::class, $p->getMessage());
            }
            $rrTail = $rr->tailLogs(35);
            $results[] = [
                'test' => $name,
                'status' => 'FAIL',
                'latency_ms' => $ms,
                'detail' => '',
                'error' => $errStr,
                'rr_log_tail' => $rrTail,
            ];
            fwrite(STDERR, sprintf("[FAIL] %-40s (%7.1f ms) %s\n--- RR LOG TAIL ---\n%s\n-------------------\n", $name, $ms, $errStr, $rrTail));

            // Ensure RoadRunner is healthy for subsequent tests if it crashed
            if (!$externalRr) {
                try {
                    $rr->restart();
                } catch (\Throwable $re) {
                    fwrite(STDERR, "WARN: RR restart failed: {$re->getMessage()}\n");
                }
            }
        }
    }
} finally {
    pcntl_alarm(0);
    if (!$externalRr) {
        $rr->stop();
    }
}

fwrite(STDOUT, "\n=== PHP SDK + Spiral RoadRunner Compatibility Summary ===\n");
fwrite(STDOUT, "| # | Scenario | Status | Latency |\n");
fwrite(STDOUT, "|---|----------|--------|---------|\n");
foreach ($results as $idx => $r) {
    fwrite(STDOUT, sprintf(
        "| %02d | `%s` | **%s** | `%.1f ms` |\n",
        $idx + 1,
        $r['test'],
        $r['status'],
        $r['latency_ms'],
    ));
}
fwrite(STDOUT, "\nJSON_SUMMARY:" . json_encode($results, JSON_UNESCAPED_SLASHES) . "\n");

exit($failed > 0 ? 1 : 0);
