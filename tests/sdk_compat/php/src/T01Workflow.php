<?php

declare(strict_types=1);

namespace FluxCompat;

use Carbon\CarbonInterval;
use Temporal\Activity\ActivityOptions;
use Temporal\DataConverter\Type;
use Temporal\Internal\Workflow\ActivityProxy;
use Temporal\Promise;
use Temporal\Workflow;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T01Workflow
{
    /** @var ActivityProxy<CompatActivities> */
    private $activities;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T01Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $seed, array $numbers)
    {
        $s1 = yield $this->activities->transform($seed, 1);
        $s2 = yield $this->activities->transform($s1, 2);

        $promises = [];
        foreach ($numbers as $n) {
            $promises[] = $this->activities->computeSquare((int) $n);
        }
        $squares = yield Promise::all($promises);

        return [
            'sequential' => $s2,
            'parallel_squares' => array_values($squares),
        ];
    }
}
