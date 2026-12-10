<?php

declare(strict_types=1);

namespace FluxCompat;

use Carbon\CarbonInterval;
use Temporal\Activity\ActivityOptions;
use Temporal\DataConverter\Type;
use Temporal\Workflow;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T12ForkableWorkflow
{
    private $activities;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T12ForkableWorkflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $seed, string $seedCounterFile)
    {
        // Step 1 executes ONCE on the parent trunk before fork; forked CoW branches replay it from history
        $preFork = yield $this->activities->countedStep($seedCounterFile, $seed);

        // Barrier sleep woken on child branches via __flux_fork__ { wake_sleeping_timers: true }
        yield Workflow::timer(new \DateInterval('PT3600S'));

        $branchRunId = Workflow::getInfo()->execution->getRunID();
        $postFork = yield $this->activities->branchPostFork($seed, $branchRunId);

        return [
            'pre_fork' => $preFork,
            'branch_run_id' => $branchRunId,
            'post_fork' => $postFork,
        ];
    }
}
