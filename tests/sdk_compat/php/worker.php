<?php

declare(strict_types=1);

require __DIR__ . '/vendor/autoload.php';

use FluxCompat\CompatActivities;
use FluxCompat\T01Workflow;
use FluxCompat\T02Workflow;
use FluxCompat\T03Workflow;
use FluxCompat\T04Workflow;
use FluxCompat\T05Workflow;
use FluxCompat\T06Workflow;
use FluxCompat\T07ChildWorkflow;
use FluxCompat\T07ParentWorkflow;
use FluxCompat\T08Workflow;
use FluxCompat\T09Workflow;
use FluxCompat\T10Workflow;
use FluxCompat\T11ScheduledWorkflow;
use FluxCompat\T12ForkableWorkflow;
use FluxCompat\T12LargePayloadWorkflow;
use Temporal\Worker\ServiceCredentials;
use Temporal\WorkerFactory;

ini_set('display_errors', 'stderr');
ini_set('memory_limit', '512M');

$apiKey = getenv('FLUX_API_KEY') ?: getenv('TEMPORAL_API_KEY') ?: '';
$credentials = $apiKey !== ''
    ? ServiceCredentials::create()->withApiKey($apiKey)
    : null;

$factory = WorkerFactory::create(credentials: $credentials);
$taskQueue = getenv('TEMPORAL_TASK_QUEUE') ?: 'flux-php-compat-tq';

$worker = $factory->newWorker($taskQueue);

$worker->registerWorkflowTypes(
    T01Workflow::class,
    T02Workflow::class,
    T03Workflow::class,
    T04Workflow::class,
    T05Workflow::class,
    T06Workflow::class,
    T07ParentWorkflow::class,
    T07ChildWorkflow::class,
    T08Workflow::class,
    T09Workflow::class,
    T10Workflow::class,
    T11ScheduledWorkflow::class,
    T12LargePayloadWorkflow::class,
    T12ForkableWorkflow::class,
);

$worker->registerActivity(CompatActivities::class);

$factory->run();
