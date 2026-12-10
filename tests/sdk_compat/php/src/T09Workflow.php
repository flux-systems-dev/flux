<?php

declare(strict_types=1);

namespace FluxCompat;

use Carbon\CarbonInterval;
use Temporal\Activity\ActivityOptions;
use Temporal\Exception\Failure\CanceledFailure;
use Temporal\Workflow;
use Temporal\Workflow\QueryMethod;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T09Workflow
{
    private $activities;
    private bool $readyForCancel = false;
    private string $compensationResult = '';

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T09Workflow')]
    public function run(string $markerFile)
    {
        $wfId = Workflow::getInfo()->execution->getID();
        yield $this->activities->transform('pre-cancel', 1);
        $this->readyForCancel = true;

        try {
            yield Workflow::timer(new \DateInterval('PT120S'));
            return ['status' => 'unexpected_timer_completion'];
        } catch (CanceledFailure $canceled) {
            $activities = $this->activities;
            $this->compensationResult = yield Workflow::asyncDetached(
                static function () use ($activities, $markerFile, $wfId) {
                    return yield $activities->recordCompensation($markerFile, $wfId);
                },
            );

            throw $canceled;
        }
    }

    #[QueryMethod(name: 'isReadyForCancel')]
    public function isReadyForCancel(): bool
    {
        return $this->readyForCancel;
    }

    #[QueryMethod(name: 'getCompensationResult')]
    public function getCompensationResult(): string
    {
        return $this->compensationResult;
    }
}
