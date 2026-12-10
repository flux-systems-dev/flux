<?php

declare(strict_types=1);

namespace FluxCompat;

use Temporal\DataConverter\Type;
use Temporal\Promise;
use Temporal\Workflow;
use Temporal\Workflow\ChildWorkflowOptions;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T07ParentWorkflow
{
    #[WorkflowMethod(name: 'T07ParentWorkflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(array $values)
    {
        $parentId = Workflow::getInfo()->execution->getID();
        $promises = [];
        foreach (array_values($values) as $idx => $val) {
            $childStub = Workflow::newChildWorkflowStub(
                T07ChildWorkflow::class,
                (new ChildWorkflowOptions())
                    ->withWorkflowId(sprintf('%s-child-%d', $parentId, $idx)),
            );
            $promises[] = $childStub->run($idx, (int) $val);
        }

        $children = yield Promise::all($promises);
        $sum = 0;
        foreach ($children as $c) {
            $sum += (int) $c['square'];
        }

        return [
            'count' => count($children),
            'sum_of_squares' => $sum,
            'children' => array_values($children),
        ];
    }
}
