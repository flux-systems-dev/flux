<?php

declare(strict_types=1);

namespace FluxCompat;

use Carbon\CarbonInterval;
use Temporal\Activity\ActivityOptions;
use Temporal\Common\RetryOptions;
use Temporal\DataConverter\Type;
use Temporal\Exception\Failure\ActivityFailure;
use Temporal\Exception\Failure\ApplicationFailure;
use Temporal\Workflow;
use Temporal\Workflow\ReturnType;
use Temporal\Workflow\WorkflowInterface;
use Temporal\Workflow\WorkflowMethod;

#[WorkflowInterface]
class T02Workflow
{
    #[WorkflowMethod(name: 'T02Workflow')]
    #[ReturnType(Type::TYPE_ARRAY)]
    public function run(string $tag, string $nonRetryableCounterFile)
    {
        $retryStub = Workflow::newActivityStub(
            CompatActivities::class,
            (new ActivityOptions())
                ->withStartToCloseTimeout(CarbonInterval::seconds(15))
                ->withHeartbeatTimeout(CarbonInterval::seconds(5))
                ->withRetryOptions(
                    (new RetryOptions())
                        ->withInitialInterval(CarbonInterval::milliseconds(80))
                        ->withBackoffCoefficient(1.5)
                        ->withMaximumAttempts(5),
                ),
        );

        $flakyResult = yield $retryStub->flakyWithHeartbeat($tag);

        $nonRetryCaught = false;
        $nonRetryType = '';
        $nonRetryFlag = false;
        try {
            yield $retryStub->alwaysNonRetryable($nonRetryableCounterFile);
        } catch (ActivityFailure $e) {
            $nonRetryCaught = true;
            $prev = $e->getPrevious();
            if ($prev instanceof ApplicationFailure) {
                $nonRetryType = $prev->getType();
                $nonRetryFlag = $prev->isNonRetryable();
            }
        }

        return [
            'flaky' => $flakyResult,
            'non_retry_caught' => $nonRetryCaught,
            'non_retry_type' => $nonRetryType,
            'non_retry_flag' => $nonRetryFlag,
        ];
    }
}
