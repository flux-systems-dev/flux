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
class T05Workflow
{
    private $activities;
    private string $phase = 'initializing';
    private string $currentValue = '';
    /** @var list<string> */
    private array $notes = [];
    private bool $release = false;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T05Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $seed)
    {
        $this->currentValue = yield $this->activities->transform($seed, 1);
        $this->phase = 'waiting_signal';

        yield Workflow::await(fn(): bool => $this->release);

        $this->currentValue = yield $this->activities->transform($this->currentValue, 2);
        $this->phase = 'completed';

        return $this->getStatus();
    }

    #[QueryMethod(name: 'getStatus')]
    public function getStatus(): array
    {
        return [
            'phase' => $this->phase,
            'value' => $this->currentValue,
            'notes' => $this->notes,
        ];
    }

    #[SignalMethod(name: 'releaseWorkflow')]
    public function releaseWorkflow(string $note): void
    {
        $this->notes[] = $note;
        $this->release = true;
    }
}
