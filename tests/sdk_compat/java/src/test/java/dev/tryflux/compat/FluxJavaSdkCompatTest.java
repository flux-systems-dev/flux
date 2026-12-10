package dev.tryflux.compat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.tryflux.compat.CompatModels.*;
import dev.tryflux.compat.FluxTestSupport.WorkerSession;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.workflowservice.v1.CountWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.CountWorkflowExecutionsResponse;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsResponse;
import io.temporal.client.BatchRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionCount;
import io.temporal.client.WorkflowExecutionMetadata;
import io.temporal.client.WorkflowFailedException;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.client.WorkflowTargetOptions;
import io.temporal.client.WorkflowUpdateException;
import io.temporal.client.schedules.Schedule;
import io.temporal.client.schedules.ScheduleActionStartWorkflow;
import io.temporal.client.schedules.ScheduleClient;
import io.temporal.client.schedules.ScheduleClientOptions;
import io.temporal.client.schedules.ScheduleDescription;
import io.temporal.client.schedules.ScheduleHandle;
import io.temporal.client.schedules.ScheduleIntervalSpec;
import io.temporal.client.schedules.ScheduleOptions;
import io.temporal.client.schedules.ScheduleSpec;
import io.temporal.common.WorkflowExecutionHistory;
import io.temporal.failure.CanceledFailure;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.testing.WorkflowReplayer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.extension.TestWatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.MethodName.class)
@Timeout(value = 25, unit = TimeUnit.SECONDS)
public class FluxJavaSdkCompatTest {
    private static final Logger log = LoggerFactory.getLogger(FluxJavaSdkCompatTest.class);

    private WorkflowServiceStubs stubs;
    private WorkflowClient client;
    private String namespace;

    private final Map<String, Long> startNanos = new ConcurrentHashMap<>();
    private final List<String> summaryRows = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final TestWatcher timingWatcher =
            new TestWatcher() {
                @Override
                public void testSuccessful(ExtensionContext ctx) {
                    recordOutcome(ctx, "PASS", null);
                }

                @Override
                public void testFailed(ExtensionContext ctx, Throwable cause) {
                    recordOutcome(ctx, "FAIL", cause);
                }

                private void recordOutcome(ExtensionContext ctx, String status, Throwable cause) {
                    String name = ctx.getDisplayName().replace("()", "");
                    Long started = startNanos.get(name);
                    long elapsedMs =
                            started == null
                                    ? -1L
                                    : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                    String detail =
                            cause == null
                                    ? ""
                                    : (" -> "
                                            + cause.getClass().getSimpleName()
                                            + ": "
                                            + cause.getMessage());
                    String row =
                            String.format("%-4s | %6d ms | %s%s", status, elapsedMs, name, detail);
                    summaryRows.add(row);
                    log.info("[RESULT] {}", row);
                }
            };

    @BeforeAll
    void setUpSuite() {
        this.namespace = FluxTestSupport.targetNamespace();
        this.stubs = FluxTestSupport.createServiceStubs();
        this.client = FluxTestSupport.createWorkflowClient(this.stubs);
        log.info(
                "Connected Official Temporal Java SDK to target={} namespace={}",
                FluxTestSupport.targetAddress(),
                this.namespace);
    }

    @BeforeEach
    void markStart(TestInfo info) {
        String name = info.getDisplayName().replace("()", "");
        startNanos.put(name, System.nanoTime());
    }

    @AfterAll
    void tearDownSuite() {
        System.out.println("\n================ FLUX JAVA SDK COMPATIBILITY SUMMARY ================");
        for (String row : summaryRows) {
            System.out.println("  " + row);
        }
        System.out.println("=====================================================================\n");
        if (stubs != null) {
            stubs.shutdownNow();
            stubs.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T01_SequentialAndParallelActivities() {
        String tq = FluxTestSupport.uniqueId("tq-t01");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {OrderFanOutWorkflowImpl.class},
                        new OrderActivitiesImpl())) {
            OrderFanOutWorkflow wf =
                    client.newWorkflowStub(
                            OrderFanOutWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(FluxTestSupport.uniqueId("wf-t01"))
                                    .setTaskQueue(tq)
                                    .build());

            OrderSummary summary = wf.processOrder("ord-900", new OrderItem("gpu-h100", 3, 100));
            assertNotNull(summary);
            assertEquals("ord-900", summary.orderId);
            assertEquals("GPU-H100-VERIFIED", summary.enrichedSku);
            assertEquals(1506, summary.totalCents);
            assertEquals(4, summary.shardReceipts.size());
            for (int i = 0; i < 4; i++) {
                assertEquals(
                        "ord-900:shard-" + i + ":GPU-H100-VERIFIED:" + (375 + i),
                        summary.shardReceipts.get(i));
            }
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T02_RetriesHeartbeatsAndNonRetryable() {
        String tq = FluxTestSupport.uniqueId("tq-t02");
        ResilienceActivitiesImpl acts = new ResilienceActivitiesImpl();
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {ResilienceWorkflowImpl.class},
                        acts)) {
            ResilienceWorkflow wf =
                    client.newWorkflowStub(
                            ResilienceWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(FluxTestSupport.uniqueId("wf-t02"))
                                    .setTaskQueue(tq)
                                    .build());

            String out = wf.executeResilienceSuite("job2");
            assertEquals(
                    "job2:ok-on-attempt-3|FatalBusinessRuleViolation:nonRetryable=true|job2:hb-attempt-2:from-checkpoint-alpha",
                    out);
            assertEquals(3, acts.flakyInvocations.get(), "Flaky activity must execute 3 attempts");
            assertEquals(
                    1,
                    acts.nonRetryableInvocations.get(),
                    "Non-retryable activity must execute exactly 1 attempt");
            assertEquals(
                    2,
                    acts.heartbeatInvocations.get(),
                    "Heartbeat timeout activity must recover on attempt 2");
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T03_DurableTimersAndSelectorRace() {
        String tq = FluxTestSupport.uniqueId("tq-t03");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {TimerRaceWorkflowImpl.class},
                        new TimedActivitiesImpl())) {
            TimerRaceWorkflow wf =
                    client.newWorkflowStub(
                            TimerRaceWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(FluxTestSupport.uniqueId("wf-t03"))
                                    .setTaskQueue(tq)
                                    .build());

            String out = wf.runTimerAndRace();
            assertEquals("sleptOk=true|act:fast|timer-won|act:slow", out);
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T04_SignalsAndSignalWithStart() {
        String tq = FluxTestSupport.uniqueId("tq-t04");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {SignalQueryWorkflowImpl.class})) {
            // 1. Standard start + signals
            String wfId1 = FluxTestSupport.uniqueId("wf-t04-sig");
            SignalQueryWorkflow wf1 =
                    client.newWorkflowStub(
                            SignalQueryWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(wfId1)
                                    .setTaskQueue(tq)
                                    .build());
            WorkflowClient.start(wf1::run, "normal");
            wf1.appendEvent("e1");
            wf1.appendEvent("e2");
            wf1.finish();
            String res1 = WorkflowStub.fromTyped(wf1).getResult(String.class);
            assertEquals("normal:e1,e2", res1);

            // 2. BatchRequest signalWithStart
            String wfId2 = FluxTestSupport.uniqueId("wf-t04-sws");
            SignalQueryWorkflow wf2 =
                    client.newWorkflowStub(
                            SignalQueryWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(wfId2)
                                    .setTaskQueue(tq)
                                    .build());
            BatchRequest batch = client.newSignalWithStartRequest();
            batch.add(wf2::run, "sws");
            batch.add(wf2::appendEvent, "boot-sig");
            WorkflowExecution swsExec = client.signalWithStart(batch);
            assertEquals(wfId2, swsExec.getWorkflowId());
            assertFalse(swsExec.getRunId().isBlank());

            wf2.appendEvent("followup-sig");
            wf2.finish();
            String res2 = WorkflowStub.fromTyped(wf2).getResult(String.class);
            assertEquals("sws:boot-sig,followup-sig", res2);
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T05_QueriesRunningAndCompleted() throws Exception {
        String tq = FluxTestSupport.uniqueId("tq-t05");
        String wfId = FluxTestSupport.uniqueId("wf-t05");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {SignalQueryWorkflowImpl.class})) {
            SignalQueryWorkflow wf =
                    client.newWorkflowStub(
                            SignalQueryWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(wfId)
                                    .setTaskQueue(tq)
                                    .build());
            WorkflowClient.start(wf::run, "qtest");
            wf.appendEvent("alpha");

            // Query while RUNNING (tests live sticky-cache query evaluation on worker)
            String runningQuery = null;
            for (int i = 0; i < 30; i++) {
                runningQuery = wf.currentState();
                if ("RUNNING:alpha".equals(runningQuery)) {
                    break;
                }
                Thread.sleep(50);
            }
            assertEquals("RUNNING:alpha", runningQuery);

            wf.appendEvent("omega");
            wf.finish();
            String finalOutput = WorkflowStub.fromTyped(wf).getResult(String.class);
            assertEquals("qtest:alpha,omega", finalOutput);

            // Query after COMPLETED on same worker
            assertEquals("COMPLETED:alpha,omega", wf.currentState());
        }

        // Start a brand-new WorkerSession with zero cached state and query COMPLETED workflow
        // to force full-history replay query evaluation!
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {SignalQueryWorkflowImpl.class})) {
            SignalQueryWorkflow completedStub =
                    client.newWorkflowStub(SignalQueryWorkflow.class, wfId);
            assertEquals("COMPLETED:alpha,omega", completedStub.currentState());
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T06_WorkflowUpdatesAndValidator() {
        String tq = FluxTestSupport.uniqueId("tq-t06");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {WalletUpdateWorkflowImpl.class})) {
            String wfId = FluxTestSupport.uniqueId("wf-t06");
            WalletUpdateWorkflow wallet =
                    client.newWorkflowStub(
                            WalletUpdateWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(wfId)
                                    .setTaskQueue(tq)
                                    .build());

            WorkflowClient.start(wallet::run, 100);

            // 1. Valid positive update
            int afterDeposit = wallet.applyDelta(50);
            assertEquals(150, afterDeposit);

            // 2. Invalid zero update -> rejected by @UpdateValidatorMethod without failing workflow
            assertThrows(WorkflowUpdateException.class, () -> wallet.applyDelta(0));

            // 3. Invalid overdraft update -> rejected by @UpdateValidatorMethod without failing workflow
            assertThrows(WorkflowUpdateException.class, () -> wallet.applyDelta(-500));

            // 4. Workflow remains healthy and accepts subsequent valid withdrawal
            int afterWithdrawal = wallet.applyDelta(-35);
            assertEquals(115, afterWithdrawal);
            assertEquals(115, wallet.getBalance());

            // 5. Signal workflow to close and verify terminal result
            wallet.closeAccount();
            Integer finalBalance = WorkflowStub.fromTyped(wallet).getResult(Integer.class);
            assertEquals(115, finalBalance);
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T07_ChildWorkflowsFanOut() {
        String tq = FluxTestSupport.uniqueId("tq-t07");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {
                            ParentFanOutWorkflowImpl.class, ChildComputeWorkflowImpl.class
                        },
                        new ChildMathActivitiesImpl())) {
            ParentFanOutWorkflow parent =
                    client.newWorkflowStub(
                            ParentFanOutWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(FluxTestSupport.uniqueId("wf-t07-parent"))
                                    .setTaskQueue(tq)
                                    .build());

            String aggregated = parent.orchestrateChildren(3);
            assertEquals("child-1=101|child-2=104|child-3=109", aggregated);
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T08_ContinueAsNew() {
        String tq = FluxTestSupport.uniqueId("tq-t08");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {AccumulatingContinueAsNewWorkflowImpl.class})) {
            AccumulatingContinueAsNewWorkflow wf =
                    client.newWorkflowStub(
                            AccumulatingContinueAsNewWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(FluxTestSupport.uniqueId("wf-t08"))
                                    .setTaskQueue(tq)
                                    .build());

            String result = wf.iterate(3, 0, List.of());
            assertEquals("sum=60,trail=gen-3->gen-2->gen-1", result);
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T09_CancellationAndCompensation() throws Exception {
        String tq = FluxTestSupport.uniqueId("tq-t09");
        CountDownLatch reservedLatch = new CountDownLatch(1);
        SagaActivitiesImpl sagaActs = new SagaActivitiesImpl(reservedLatch);
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {CancellableSagaWorkflowImpl.class},
                        sagaActs)) {
            String wfId = FluxTestSupport.uniqueId("wf-t09");
            String bookingId = "bk-7741";
            CancellableSagaWorkflow wf =
                    client.newWorkflowStub(
                            CancellableSagaWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(wfId)
                                    .setTaskQueue(tq)
                                    .build());

            WorkflowClient.start(wf::executeBooking, bookingId);
            assertTrue(
                    reservedLatch.await(10, TimeUnit.SECONDS),
                    "Workflow must execute reservation activity and enter sleep before cancel");

            WorkflowStub untyped = WorkflowStub.fromTyped(wf);
            untyped.cancel();

            WorkflowFailedException failed =
                    assertThrows(
                            WorkflowFailedException.class, () -> untyped.getResult(String.class));
            assertTrue(
                    failed.getCause() instanceof CanceledFailure,
                    "Expected CanceledFailure cause, got: " + failed.getCause());
            assertEquals(
                    "compensated:" + bookingId,
                    sagaActs.compensations.get(bookingId),
                    "Detached cancellation scope compensation activity must execute before cancel completes");
            assertEquals(
                    WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED,
                    untyped.describe().getStatus());
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T10_StickyCacheEvictionAndHistoryReplay() throws Exception {
        String tq = FluxTestSupport.uniqueId("tq-t10");
        String wfId = FluxTestSupport.uniqueId("wf-t10");
        CountDownLatch stage1Done = new CountDownLatch(1);

        // Phase 1: Start workflow on WorkerFactory #1 until blocked on signal, then destroy WorkerFactory #1
        try (WorkerSession worker1 =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {ReplayableAuditWorkflowImpl.class},
                        new ReplayAuditActivitiesImpl(stage1Done))) {
            ReplayableAuditWorkflow wf =
                    client.newWorkflowStub(
                            ReplayableAuditWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(wfId)
                                    .setTaskQueue(tq)
                                    .build());
            WorkflowClient.start(wf::executeAudit, "alpha-seed");
            assertTrue(stage1Done.await(10, TimeUnit.SECONDS), "Stage-1 activity did not finish");

            String cp = null;
            for (int i = 0; i < 30; i++) {
                cp = wf.getCheckpoint();
                if ("AWAITING_SIGNAL:stage-1(alpha-seed)".equals(cp)) {
                    break;
                }
                Thread.sleep(50);
            }
            assertEquals("AWAITING_SIGNAL:stage-1(alpha-seed)", cp);
        }

        // Send signal while NO worker is alive (sticky cache completely gone!)
        ReplayableAuditWorkflow detachedStub =
                client.newWorkflowStub(ReplayableAuditWorkflow.class, wfId);
        detachedStub.resumeWithToken("omega-token");

        // Phase 2: Spin up fresh WorkerFactory #2, replay full history from fluxd, finish execution
        String finalResult;
        try (WorkerSession worker2 =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {ReplayableAuditWorkflowImpl.class},
                        new ReplayAuditActivitiesImpl(null))) {
            finalResult = WorkflowStub.fromTyped(detachedStub).getResult(String.class);
            assertEquals("DONE:stage-1(alpha-seed)->stage-2(omega-token)", finalResult);
        }

        // Phase 3: Fetch full protobuf history from fluxd and run official Java WorkflowReplayer!
        WorkflowExecutionHistory history = client.fetchHistory(wfId);
        assertNotNull(history);
        assertTrue(
                history.getEvents().size() >= 10,
                "Expected full workflow history events, got " + history.getEvents().size());
        WorkflowReplayer.replayWorkflowExecution(history, ReplayableAuditWorkflowImpl.class);
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    void T11_SchedulesAndVisibility() throws Exception {
        String tq = FluxTestSupport.uniqueId("tq-t11");
        ScheduleAuditActivitiesImpl schedActs = new ScheduleAuditActivitiesImpl();
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {ScheduledAuditWorkflowImpl.class},
                        schedActs)) {
            ScheduleClient scheduleClient =
                    ScheduleClient.newInstance(
                            stubs,
                            ScheduleClientOptions.newBuilder().setNamespace(namespace).build());

            String scheduleId = FluxTestSupport.uniqueId("sched-t11");
            String baseWfId = FluxTestSupport.uniqueId("wf-t11-sched");
            String uniqueTag = "tag-" + UUID.randomUUID().toString().substring(0, 8);

            Schedule schedule =
                    Schedule.newBuilder()
                            .setAction(
                                    ScheduleActionStartWorkflow.newBuilder()
                                            .setWorkflowType(ScheduledAuditWorkflow.class)
                                            .setArguments(uniqueTag)
                                            .setOptions(
                                                    WorkflowOptions.newBuilder()
                                                            .setWorkflowId(baseWfId)
                                                            .setTaskQueue(tq)
                                                            .build())
                                            .build())
                            .setSpec(
                                    ScheduleSpec.newBuilder()
                                            .setIntervals(
                                                    List.of(
                                                            new ScheduleIntervalSpec(
                                                                    Duration.ofHours(1))))
                                            .build())
                            .build();

            ScheduleHandle handle =
                    scheduleClient.createSchedule(
                            scheduleId, schedule, ScheduleOptions.newBuilder().build());
            try {
                // Trigger immediately and wait for scheduled workflow activity to execute
                handle.trigger();
                assertTrue(
                        schedActs.firedLatch.await(15, TimeUnit.SECONDS),
                        "Triggered schedule did not execute target workflow within 15s");
                assertEquals(List.of(uniqueTag), schedActs.firedTags);

                // Describe schedule
                ScheduleDescription desc = handle.describe();
                assertNotNull(desc);
                assertEquals(scheduleId, desc.getId());
                assertNotNull(desc.getSchedule());
            } finally {
                // Delete schedule
                handle.delete();
            }

            // Also run an explicit workflow on this task queue and verify Visibility RPCs:
            // ListWorkflowExecutions & CountWorkflowExecutions via WorkflowServiceStubs + WorkflowClient
            String visWfId = FluxTestSupport.uniqueId("wf-t11-vis");
            ScheduledAuditWorkflow visWf =
                    client.newWorkflowStub(
                            ScheduledAuditWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(visWfId)
                                    .setTaskQueue(tq)
                                    .build());
            assertEquals("fired:vis-check", visWf.runScheduled("vis-check"));

            String query = "WorkflowId = '" + visWfId + "'";
            ListWorkflowExecutionsResponse listResp =
                    stubs.blockingStub()
                            .listWorkflowExecutions(
                                    ListWorkflowExecutionsRequest.newBuilder()
                                            .setNamespace(namespace)
                                            .setQuery(query)
                                            .build());
            assertEquals(1, listResp.getExecutionsCount());
            assertEquals(visWfId, listResp.getExecutions(0).getExecution().getWorkflowId());
            assertEquals(
                    WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED,
                    listResp.getExecutions(0).getStatus());

            CountWorkflowExecutionsResponse countResp =
                    stubs.blockingStub()
                            .countWorkflowExecutions(
                                    CountWorkflowExecutionsRequest.newBuilder()
                                            .setNamespace(namespace)
                                            .setQuery(query)
                                            .build());
            assertEquals(1L, countResp.getCount());

            // Also verify high-level WorkflowClient visibility wrappers
            List<WorkflowExecutionMetadata> clientListed = client.listExecutions(query).toList();
            assertEquals(1, clientListed.size());
            WorkflowExecutionCount clientCount = client.countWorkflows(query);
            assertEquals(1L, clientCount.getCount());
        }
    }

    @Test
    @Timeout(value = 25, unit = TimeUnit.SECONDS)
    @SuppressWarnings("unchecked")
    void T12_Large6MiBNativePayloadAndFluxFork() throws Exception {
        String tq = FluxTestSupport.uniqueId("tq-t12");
        try (WorkerSession ignored =
                WorkerSession.start(
                        client,
                        tq,
                        new Class<?>[] {
                            Large6MiBPayloadWorkflowImpl.class, SpeculativeForkWorkflowImpl.class
                        },
                        new LargePayloadAndForkActivitiesImpl())) {
            // Part A: 6 MiB (6,291,456 bytes) native byte[] round-trip through workflow + activity
            // with ZERO S3 PayloadCodec!
            final int sixMiB = 6 * 1024 * 1024; // 6,291,456 bytes
            byte[] payload = new byte[sixMiB];
            for (int i = 0; i < sixMiB; i++) {
                payload[i] = (byte) ((i * 31 + 17) & 0xFF);
            }
            final byte mask = (byte) 0x5A;

            Large6MiBPayloadWorkflow largeWf =
                    client.newWorkflowStub(
                            Large6MiBPayloadWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(FluxTestSupport.uniqueId("wf-t12-6mib"))
                                    .setTaskQueue(tq)
                                    .build());

            byte[] returned = largeWf.roundTrip6MiB(payload, mask);
            assertNotNull(returned);
            assertEquals(sixMiB, returned.length);

            byte[] expected = new byte[sixMiB];
            for (int i = 0; i < sixMiB; i++) {
                expected[i] = (byte) (payload[i] ^ mask);
            }
            assertArrayEquals(expected, returned);

            // Part B: Flux live Copy-on-Write speculative fork via QueryWorkflow "__flux_fork__"
            String forkWfId = FluxTestSupport.uniqueId("wf-t12-fork");
            SpeculativeForkWorkflow trunk =
                    client.newWorkflowStub(
                            SpeculativeForkWorkflow.class,
                            WorkflowOptions.newBuilder()
                                    .setWorkflowId(forkWfId)
                                    .setTaskQueue(tq)
                                    .build());
            WorkflowExecution parentExec = WorkflowClient.start(trunk::runSpeculative, "beam-root");

            // Wait until trunk completes pre-fork setup activity and reaches signal barrier
            String trunkStatus = null;
            for (int i = 0; i < 40; i++) {
                trunkStatus = trunk.getTrunkStatus();
                if ("READY:trunk[beam-root]".equals(trunkStatus)) {
                    break;
                }
                Thread.sleep(50);
            }
            assertEquals("READY:trunk[beam-root]", trunkStatus);

            WorkflowStub parentUntyped = WorkflowStub.fromTyped(trunk);
            Map<String, Object> forkResponse =
                    parentUntyped.query(
                            "__flux_fork__",
                            Map.class,
                            Map.of(
                                    "branch_count", 4,
                                    "request_id", UUID.randomUUID().toString()));
            assertNotNull(forkResponse);
            List<String> branchRunIds = (List<String>) forkResponse.get("run_ids");
            assertNotNull(branchRunIds, "Expected run_ids in __flux_fork__ response: " + forkResponse);
            assertEquals(4, branchRunIds.size());
            Set<String> uniqueRuns = new HashSet<>(branchRunIds);
            assertEquals(4, uniqueRuns.size(), "All 4 forked branch run_ids must be unique");
            assertFalse(
                    uniqueRuns.contains(parentExec.getRunId()),
                    "Forked branch run_ids must be distinct from parent run_id");

            Number forkLatencyNs = (Number) forkResponse.get("fork_latency_ns");
            assertNotNull(forkLatencyNs);
            assertTrue(forkLatencyNs.longValue() > 0L, "Expected positive fork_latency_ns");

            // Signal each of the 4 CoW branches independently with a different candidate and collect results!
            // NOTE: Use non-deprecated WorkflowTargetOptions (legacyTargeting=false) so Java SDK
            // preserves explicit branch run_id on SignalWorkflowExecution!
            List<CompletableFuture<String>> branchFutures = new ArrayList<>(4);
            for (int i = 0; i < 4; i++) {
                String branchRunId = branchRunIds.get(i);
                WorkflowStub branchStub =
                        client.newUntypedWorkflowStub(
                                WorkflowTargetOptions.newBuilder()
                                        .setWorkflowId(forkWfId)
                                        .setRunId(branchRunId)
                                        .build());
                branchStub.signal("selectCandidate", "opt-" + i);
                branchFutures.add(branchStub.getResultAsync(String.class));
            }

            for (int i = 0; i < 4; i++) {
                String branchOut = branchFutures.get(i).get(15, TimeUnit.SECONDS);
                assertEquals("trunk[beam-root]=>branch[opt-" + i + "]", branchOut);
            }

            // Prune 3 losing branches + sleeping parent trunk via "__flux_prune__"
            List<String> toPrune = new ArrayList<>();
            toPrune.add(branchRunIds.get(1));
            toPrune.add(branchRunIds.get(2));
            toPrune.add(branchRunIds.get(3));
            toPrune.add(parentExec.getRunId());

            WorkflowStub winnerStub =
                    client.newUntypedWorkflowStub(
                            WorkflowTargetOptions.newBuilder()
                                    .setWorkflowId(forkWfId)
                                    .setRunId(branchRunIds.get(0))
                                    .build());
            Map<String, Object> pruneResponse =
                    winnerStub.query("__flux_prune__", Map.class, Map.of("run_ids", toPrune));
            assertNotNull(pruneResponse);
            Number prunedCount = (Number) pruneResponse.get("pruned_count");
            assertNotNull(prunedCount, "Expected pruned_count in __flux_prune__ response: " + pruneResponse);
            assertTrue(prunedCount.intValue() >= 1);
        }
    }
}
