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
class T11ScheduledWorkflow
{
    private $activities;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T11ScheduledWorkflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $tag)
    {
        $out = yield $this->activities->transform($tag, 11);
        return [
            'tag' => $tag,
            'transformed' => $out,
            'workflow_id' => Workflow::getInfo()->execution->getID(),
        ];
    }
}
