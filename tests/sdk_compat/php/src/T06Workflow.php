<?php

declare(strict_types=1);

namespace FluxCompat;

use Carbon\CarbonInterval;
use Temporal\Activity\ActivityOptions;
use Temporal\DataConverter\Type;
use Temporal\Workflow;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\SignalMethod;
use Temporal\Workflow\UpdateMethod;
use Temporal\Workflow\UpdateValidatorMethod;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T06Workflow
{
    private $activities;
    private int $balance = 0;
    /** @var list<int> */
    private array $applied = [];
    /** @var list<string> */
    private array $receipts = [];
    private bool $closed = false;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T06Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(int $initialBalance)
    {
        $this->balance = $initialBalance;

        yield Workflow::await(fn(): bool => $this->closed);
        yield Workflow::allHandlersFinished();

        return [
            'balance' => $this->balance,
            'applied' => $this->applied,
            'receipts' => $this->receipts,
        ];
    }

    #[UpdateMethod(name: 'applyDelta')]
    #[ReturnType(Type::TYPE_INT)]
    public function applyDelta(int $delta)
    {
        $receipt = yield $this->activities->transform('tx', $delta);
        $this->balance += $delta;
        $this->applied[] = $delta;
        $this->receipts[] = $receipt;

        return $this->balance;
    }

    #[UpdateValidatorMethod(forUpdate: 'applyDelta')]
    public function validateApplyDelta(int $delta): void
    {
        if ($delta <= 0) {
            throw new \InvalidArgumentException("Delta must be strictly positive, got {$delta}");
        }
    }

    #[SignalMethod(name: 'closeAccount')]
    public function closeAccount(): void
    {
        $this->closed = true;
    }
}
