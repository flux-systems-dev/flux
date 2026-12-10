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
class T12LargePayloadWorkflow
{
    private $activities;

    public function __construct()
    {
        $this->activities = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())->withStartToCloseTimeout(CarbonInterval::seconds(30)),
        );
    }

    #[WorkflowMethod(name: 'T12LargePayloadWorkflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $blob, string $expectedSha256)
    {
        $actOut = yield $this->activities->processLargeBlob($blob, $expectedSha256);

        return [
            'input_len' => strlen($blob),
            'output_len' => $actOut['byte_length'],
            'output_sha256' => $actOut['sha256'],
            'output_blob' => $actOut['blob'],
        ];
    }
}
