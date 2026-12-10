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
class T07ChildWorkflow
{
    private $activities;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T07ChildWorkflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(int $index, int $value)
    {
        yield Workflow::timer(CarbonInterval::milliseconds(30));
        $sq = yield $this->activities->computeSquare($value);
        $label = yield $this->activities->transform("child-{$index}", $sq);

        return [
            'index' => $index,
            'square' => $sq,
            'label' => $label,
            'child_wf_id' => Workflow::getInfo()->execution->getID(),
        ];
    }
}
