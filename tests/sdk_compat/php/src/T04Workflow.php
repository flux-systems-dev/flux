<?php

declare(strict_types=1);

namespace FluxCompat;

use Temporal\DataConverter\Type;
use Temporal\Workflow;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\SignalMethod;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T04Workflow
{
    /** @var list<string> */
    private array $items = [];
    private bool $finished = false;

    #[WorkflowMethod(name: 'T04Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $mode)
    {
        yield Workflow::await(fn(): bool => $this->finished && count($this->items) >= 1);

        return [
            'mode' => $mode,
            'items' => $this->items,
        ];
    }

    #[SignalMethod(name: 'addItem')]
    public function addItem(string $item): void
    {
        $this->items[] = $item;
    }

    #[SignalMethod(name: 'complete')]
    public function complete(): void
    {
        $this->finished = true;
    }
}
