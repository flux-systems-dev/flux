package dev.tryflux.compat;

import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.serviceclient.PayloadLimitsOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.worker.WorkerFactoryOptions;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class FluxTestSupport {
    public static final int MAX_INBOUND_BYTES = 68 * 1024 * 1024;
    public static final long PAYLOAD_WARN_BYTES = 64L * 1024 * 1024;
    public static final long MEMO_WARN_BYTES = 1024L * 1024;

    private FluxTestSupport() {}

    public static String targetAddress() {
        String env = System.getenv("FLUX_ADDRESS");
        if (env == null || env.isBlank()) {
            env = System.getenv("TEMPORAL_ADDRESS");
        }
        return (env == null || env.isBlank()) ? "127.0.0.1:7233" : env.trim();
    }

    public static String targetNamespace() {
        String env = System.getenv("FLUX_NAMESPACE");
        if (env == null || env.isBlank()) {
            env = System.getenv("TEMPORAL_NAMESPACE");
        }
        return (env == null || env.isBlank()) ? "default" : env.trim();
    }

    public static String apiKey() {
        String env = System.getenv("FLUX_API_KEY");
        if (env == null || env.isBlank()) {
            env = System.getenv("TEMPORAL_API_KEY");
        }
        return (env == null || env.isBlank()) ? null : env.trim();
    }

    public static WorkflowServiceStubs createServiceStubs() {
        String target = targetAddress();
        String key = apiKey();
        boolean enableTls =
                target.endsWith(":443")
                        || "true".equalsIgnoreCase(System.getenv("FLUX_TLS"))
                        || (key != null
                                && !target.startsWith("127.0.0.1:")
                                && !target.startsWith("localhost:"));

        WorkflowServiceStubsOptions.Builder builder =
                WorkflowServiceStubsOptions.newBuilder()
                        .setTarget(target)
                        .setEnableHttps(enableTls)
                        .setChannelInitializer(ch -> ch.maxInboundMessageSize(MAX_INBOUND_BYTES))
                        .setPayloadLimits(
                                PayloadLimitsOptions.newBuilder()
                                        .setPayloadsWarnSize(PAYLOAD_WARN_BYTES)
                                        .setMemoWarnSize(MEMO_WARN_BYTES)
                                        .build());

        if (key != null) {
            builder.addApiKey(() -> key);
        }
        return WorkflowServiceStubs.newServiceStubs(builder.build());
    }

    public static WorkflowClient createWorkflowClient(WorkflowServiceStubs stubs) {
        return WorkflowClient.newInstance(
                stubs,
                WorkflowClientOptions.newBuilder()
                        .setNamespace(targetNamespace())
                        .build());
    }

    public static String uniqueId(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    public static final class WorkerSession implements AutoCloseable {
        private final WorkerFactory factory;
        private final Worker worker;
        private final String taskQueue;

        public WorkerSession(
                WorkflowClient client,
                String taskQueue,
                WorkerFactoryOptions factoryOptions,
                Class<?>[] workflowTypes,
                Object... activityImpls) {
            this.taskQueue = taskQueue;
            this.factory = WorkerFactory.newInstance(client, factoryOptions);
            this.worker = this.factory.newWorker(taskQueue);
            if (workflowTypes != null && workflowTypes.length > 0) {
                this.worker.registerWorkflowImplementationTypes(workflowTypes);
            }
            if (activityImpls != null && activityImpls.length > 0) {
                this.worker.registerActivitiesImplementations(activityImpls);
            }
            this.factory.start();
        }

        public static WorkerSession start(
                WorkflowClient client,
                String taskQueue,
                Class<?>[] workflowTypes,
                Object... activityImpls) {
            WorkerFactoryOptions opts =
                    WorkerFactoryOptions.newBuilder()
                            .setWorkflowHostLocalTaskQueueScheduleToStartTimeout(
                                    Duration.ofSeconds(1))
                            .build();
            return new WorkerSession(client, taskQueue, opts, workflowTypes, activityImpls);
        }

        public String taskQueue() {
            return taskQueue;
        }

        public WorkerFactory factory() {
            return factory;
        }

        public Worker worker() {
            return worker;
        }

        @Override
        public void close() {
            factory.shutdownNow();
            factory.awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
