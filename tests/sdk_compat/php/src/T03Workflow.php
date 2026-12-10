<?php

declare(strict_types=1);

namespace FluxCompat;

use Carbon\CarbonInterval;
use Temporal\Activity\ActivityOptions;
use Temporal\DataConverter\Type;
use Temporal\Promise;
use Temporal\Workflow;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T03Workflow
{
    private $activities;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(15)),
        );
    }

    #[WorkflowMethod(name: 'T03Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run()
    {
        $t0 = Workflow::now()->getTimestamp();

        // 1. Standard PHP DateInterval timer (1s) + sub-second millisecond timer (120ms)
        yield Workflow::timer(new \DateInterval('PT1S'));
        yield Workflow::timer(CarbonInterval::milliseconds(120));
        $t1 = Workflow::now()->getTimestamp();

        // 2. Race fast activity (30ms) against slow timer (5s) via Promise::any
        $race1Winner = yield Promise::any([
            $this->activities->timedWork(30, 'fast-activity'),
            Workflow::async(static function () {
                yield Workflow::timer(new \DateInterval('PT5S'));
                return 'timer:slow-5s';
            }),
        ]);

        // 3. Race fast timer (120ms) against slow activity (1200ms) via Promise::any
        $race2Winner = yield Promise::any([
            $this->activities->timedWork(1200, 'slow-activity'),
            Workflow::async(static function () {
                yield Workflow::timer(CarbonInterval::milliseconds(120));
                return 'timer:fast-120ms';
            }),
        ]);

        return [
            'elapsed_logical_sec' => $t1 - $t0,
            'race1_winner' => $race1Winner,
            'race2_winner' => $race2Winner,
        ];
    }
}
