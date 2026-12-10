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
class T08Workflow
{
    private $activities;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T08Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(int $iteration, int $maxIterations, array $trail = [], array $runIds = [])
    {
        $currentRunId = Workflow::getInfo()->execution->getRunID();
        $runIds[] = $currentRunId;

        $stepOut = yield $this->activities->transform('can', $iteration);
        $trail[] = $stepOut;

        if ($iteration < $maxIterations) {
            return yield Workflow::continueAsNew(
                'T08Workflow',
                [$iteration + 1, $maxIterations, $trail, $runIds],
            );
        }

        return [
            'final_iteration' => $iteration,
            'trail' => $trail,
            'distinct_runs' => count(array_unique($runIds)),
            'run_ids' => $runIds,
        ];
    }
}
