<?php

declare(strict_types=1);

namespace FluxCompat;

use Carbon\CarbonInterval;
use Temporal\Activity\ActivityOptions;
use Temporal\DataConverter\Type;
use Temporal\Workflow;
use Temporal\Workflow\QueryMethod;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\SignalMethod;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T10Workflow
{
    private $activities;
    private bool $step1Done = false;
    private bool $resumed = false;
    private string $resumePayload = '';

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T10Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $step1CounterFile, string $step2CounterFile)
    {
        $step1 = yield $this->activities->countedStep($step1CounterFile, 'before-rr-restart');
        $this->step1Done = true;

        yield Workflow::await(fn(): bool => $this->resumed);

        $step2 = yield $this->activities->countedStep($step2CounterFile, 'after-rr-restart:' . $this->resumePayload);

        return [
            'step1' => $step1,
            'step2' => $step2,
            'resume_payload' => $this->resumePayload,
        ];
    }

    #[QueryMethod(name: 'isWaitingForRestart')]
    public function isWaitingForRestart(): bool
    {
        return $this->step1Done && !$this->resumed;
    }

    #[SignalMethod(name: 'resumeAfterRestart')]
    public function resumeAfterRestart(string $payload): void
    {
        $this->resumePayload = $payload;
        $this->resumed = true;
    }
}
