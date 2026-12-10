package dev.tryflux.compat;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityExecutionContext;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.UpdateMethod;
import io.temporal.workflow.UpdateValidatorMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public final class CompatModels {
    private CompatModels() {}

    // =========================================================================
    // T01: Typed POJO Sequential & 4-Way Parallel Fan-Out Activities
    // =========================================================================

    public static class OrderItem {
        public String sku;
        public int quantity;
        public int unitCents;

        public OrderItem() {}

        public OrderItem(String sku, int quantity, int unitCents) {
            this.sku = sku;
            this.quantity = quantity;
            this.unitCents = unitCents;
        }
    }

    public static class OrderSummary {
        public String orderId;
        public String enrichedSku;
        public int totalCents;
        public List<String> shardReceipts;

        public OrderSummary() {}

        public OrderSummary(
                String orderId, String enrichedSku, int totalCents, List<String> shardReceipts) {
            this.orderId = orderId;
            this.enrichedSku = enrichedSku;
            this.totalCents = totalCents;
            this.shardReceipts = shardReceipts;
        }
    }

    @ActivityInterface
    public interface OrderActivities {
        @ActivityMethod
        OrderItem enrichOrderItem(OrderItem item);

        @ActivityMethod
        String executeShard(String orderId, OrderItem item, int shardIdx);
    }

    public static class OrderActivitiesImpl implements OrderActivities {
        @Override
        public OrderItem enrichOrderItem(OrderItem item) {
            return new OrderItem(item.sku.toUpperCase() + "-VERIFIED", item.quantity, item.unitCents + 25);
        }

        @Override
        public String executeShard(String orderId, OrderItem item, int shardIdx) {
            int subTotal = item.quantity * item.unitCents + shardIdx;
            return orderId + ":shard-" + shardIdx + ":" + item.sku + ":" + subTotal;
        }
    }

    @WorkflowInterface
    public interface OrderFanOutWorkflow {
        @WorkflowMethod
        OrderSummary processOrder(String orderId, OrderItem item);
    }

    public static class OrderFanOutWorkflowImpl implements OrderFanOutWorkflow {
        private final OrderActivities activities =
                Workflow.newActivityStub(
                        OrderActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(10))
                                .build());

        @Override
        public OrderSummary processOrder(String orderId, OrderItem item) {
            OrderItem enriched = activities.enrichOrderItem(item);
            List<Promise<String>> promises = new ArrayList<>(4);
            for (int i = 0; i < 4; i++) {
                final int shard = i;
                promises.add(Async.function(activities::executeShard, orderId, enriched, shard));
            }
            Promise.allOf(promises).get();
            List<String> receipts = new ArrayList<>(4);
            for (Promise<String> p : promises) {
                receipts.add(p.get());
            }
            int totalCents = (enriched.quantity * enriched.unitCents) * 4 + (0 + 1 + 2 + 3);
            return new OrderSummary(orderId, enriched.sku, totalCents, receipts);
        }
    }

    // =========================================================================
    // T02: Retries, Non-Retryable Failures & Heartbeat Timeout Recovery
    // =========================================================================

    @ActivityInterface
    public interface ResilienceActivities {
        @ActivityMethod
        String failTwiceThenSucceed(String label);

        @ActivityMethod
        String failImmediatelyNonRetryable(String label);

        @ActivityMethod
        String heartbeatThenStallOnce(String label);
    }

    public static class ResilienceActivitiesImpl implements ResilienceActivities {
        public final AtomicInteger flakyInvocations = new AtomicInteger(0);
        public final AtomicInteger nonRetryableInvocations = new AtomicInteger(0);
        public final AtomicInteger heartbeatInvocations = new AtomicInteger(0);

        @Override
        public String failTwiceThenSucceed(String label) {
            flakyInvocations.incrementAndGet();
            int attempt = Activity.getExecutionContext().getInfo().getAttempt();
            if (attempt < 3) {
                throw ApplicationFailure.newFailure(
                        "simulated-transient-" + attempt, "SimulatedTransientError");
            }
            return label + ":ok-on-attempt-" + attempt;
        }

        @Override
        public String failImmediatelyNonRetryable(String label) {
            nonRetryableInvocations.incrementAndGet();
            throw ApplicationFailure.newNonRetryableFailure(
                    "fatal-input-" + label, "FatalBusinessRuleViolation");
        }

        @Override
        public String heartbeatThenStallOnce(String label) {
            heartbeatInvocations.incrementAndGet();
            ActivityExecutionContext ctx = Activity.getExecutionContext();
            int attempt = ctx.getInfo().getAttempt();
            if (attempt == 1) {
                ctx.heartbeat("checkpoint-alpha");
                try {
                    Thread.sleep(2400);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw ApplicationFailure.newFailure("stalled-attempt-1", "StalledAttempt");
            }
            Optional<String> prevDetail = ctx.getHeartbeatDetails(String.class);
            String resumedFrom = prevDetail.orElse("missing");
            ctx.heartbeat("completed-from-" + resumedFrom);
            return label + ":hb-attempt-" + attempt + ":from-" + resumedFrom;
        }
    }

    @WorkflowInterface
    public interface ResilienceWorkflow {
        @WorkflowMethod
        String executeResilienceSuite(String label);
    }

    public static class ResilienceWorkflowImpl implements ResilienceWorkflow {
        @Override
        public String executeResilienceSuite(String label) {
            ResilienceActivities standardActs =
                    Workflow.newActivityStub(
                            ResilienceActivities.class,
                            ActivityOptions.newBuilder()
                                    .setStartToCloseTimeout(Duration.ofSeconds(10))
                                    .setRetryOptions(
                                            RetryOptions.newBuilder()
                                                    .setInitialInterval(Duration.ofMillis(100))
                                                    .setBackoffCoefficient(1.0)
                                                    .setMaximumAttempts(5)
                                                    .build())
                                    .build());

            String retryRes = standardActs.failTwiceThenSucceed(label);

            String nonRetrySummary;
            try {
                standardActs.failImmediatelyNonRetryable(label);
                nonRetrySummary = "UNEXPECTED_SUCCESS";
            } catch (ActivityFailure af) {
                if (af.getCause() instanceof ApplicationFailure appFail) {
                    nonRetrySummary =
                            appFail.getType() + ":nonRetryable=" + appFail.isNonRetryable();
                } else {
                    nonRetrySummary = "OTHER_CAUSE:" + af.getCause();
                }
            }

            ResilienceActivities hbActs =
                    Workflow.newActivityStub(
                            ResilienceActivities.class,
                            ActivityOptions.newBuilder()
                                    .setStartToCloseTimeout(Duration.ofSeconds(10))
                                    .setHeartbeatTimeout(Duration.ofSeconds(1))
                                    .setRetryOptions(
                                            RetryOptions.newBuilder()
                                                    .setInitialInterval(Duration.ofMillis(150))
                                                    .setBackoffCoefficient(1.0)
                                                    .setMaximumAttempts(4)
                                                    .build())
                                    .build());

            String hbRes = hbActs.heartbeatThenStallOnce(label);
            return retryRes + "|" + nonRetrySummary + "|" + hbRes;
        }
    }

    // =========================================================================
    // T03: Durable Timers & Promise.anyOf Selector Race
    // =========================================================================

    @ActivityInterface
    public interface TimedActivities {
        @ActivityMethod
        String timedFetch(String tag, long sleepMillis);
    }

    public static class TimedActivitiesImpl implements TimedActivities {
        @Override
        public String timedFetch(String tag, long sleepMillis) {
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "act:" + tag;
        }
    }

    @WorkflowInterface
    public interface TimerRaceWorkflow {
        @WorkflowMethod
        String runTimerAndRace();
    }

    public static class TimerRaceWorkflowImpl implements TimerRaceWorkflow {
        private final TimedActivities activities =
                Workflow.newActivityStub(
                        TimedActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(10))
                                .build());

        @Override
        public String runTimerAndRace() {
            long t0 = Workflow.currentTimeMillis();
            Workflow.sleep(Duration.ofMillis(300));
            long sleptMs = Workflow.currentTimeMillis() - t0;

            // Race 1: fast activity (40ms) vs slow timer (5s) -> activity wins
            Promise<String> fastAct = Async.function(activities::timedFetch, "fast", 40L);
            @SuppressWarnings("unchecked")
            Promise<Void>[] slowTimerHolder = new Promise[1];
            CancellationScope slowTimerScope =
                    Workflow.newCancellationScope(
                            () -> slowTimerHolder[0] = Workflow.newTimer(Duration.ofSeconds(5)));
            slowTimerScope.run();
            Object race1Winner = Promise.anyOf(fastAct, slowTimerHolder[0]).get();
            slowTimerScope.cancel();
            String race1 = fastAct.isCompleted() ? String.valueOf(race1Winner) : "timer-unexpected";

            // Race 2: fast timer (200ms) vs slower activity (700ms) -> timer wins
            Promise<String> slowAct = Async.function(activities::timedFetch, "slow", 700L);
            Promise<Void> fastTimer = Workflow.newTimer(Duration.ofMillis(200));
            Promise.anyOf(slowAct, fastTimer).get();
            String race2 =
                    (fastTimer.isCompleted() && !slowAct.isCompleted())
                            ? "timer-won"
                            : "activity-unexpected";
            // Let slowAct complete cleanly before workflow exit
            String slowActFinal = slowAct.get();

            return "sleptOk=" + (sleptMs >= 250) + "|" + race1 + "|" + race2 + "|" + slowActFinal;
        }
    }

    // =========================================================================
    // T04 & T05: Signals, SignalWithStart & Queries (Running + Completed)
    // =========================================================================

    @WorkflowInterface
    public interface SignalQueryWorkflow {
        @WorkflowMethod
        String run(String prefix);

        @SignalMethod
        void appendEvent(String event);

        @SignalMethod
        void finish();

        @QueryMethod
        String currentState();
    }

    public static class SignalQueryWorkflowImpl implements SignalQueryWorkflow {
        private final List<String> events = new ArrayList<>();
        private boolean finished = false;
        private String statusPhase = "INIT";

        @Override
        public String run(String prefix) {
            statusPhase = "RUNNING";
            Workflow.await(() -> finished);
            statusPhase = "COMPLETED";
            return prefix + ":" + String.join(",", events);
        }

        @Override
        public void appendEvent(String event) {
            events.add(event);
        }

        @Override
        public void finish() {
            finished = true;
        }

        @Override
        public String currentState() {
            return statusPhase + ":" + String.join(",", events);
        }
    }

    // =========================================================================
    // T06: Workflow Updates & UpdateValidatorMethod
    // =========================================================================

    @WorkflowInterface
    public interface WalletUpdateWorkflow {
        @WorkflowMethod
        int run(int initialBalance);

        @UpdateMethod
        int applyDelta(int delta);

        @UpdateValidatorMethod(updateName = "applyDelta")
        void validateApplyDelta(int delta);

        @QueryMethod
        int getBalance();

        @SignalMethod
        void closeAccount();
    }

    public static class WalletUpdateWorkflowImpl implements WalletUpdateWorkflow {
        private int balance;
        private boolean closed = false;

        @Override
        public int run(int initialBalance) {
            this.balance = initialBalance;
            Workflow.await(() -> closed);
            return this.balance;
        }

        @Override
        public void validateApplyDelta(int delta) {
            if (delta == 0) {
                throw new IllegalArgumentException("Delta must be non-zero");
            }
            if (this.balance + delta < 0) {
                throw new IllegalArgumentException(
                        "Insufficient funds: balance=" + balance + ", delta=" + delta);
            }
        }

        @Override
        public int applyDelta(int delta) {
            this.balance += delta;
            return this.balance;
        }

        @Override
        public int getBalance() {
            return this.balance;
        }

        @Override
        public void closeAccount() {
            this.closed = true;
        }
    }

    // =========================================================================
    // T07: Child Workflows 3-Way Parallel Fan-Out
    // =========================================================================

    @ActivityInterface
    public interface ChildMathActivities {
        @ActivityMethod
        int squarePlusOffset(int x, int offset);
    }

    public static class ChildMathActivitiesImpl implements ChildMathActivities {
        @Override
        public int squarePlusOffset(int x, int offset) {
            return x * x + offset;
        }
    }

    @WorkflowInterface
    public interface ChildComputeWorkflow {
        @WorkflowMethod
        String computeBranch(int index, int offset);
    }

    public static class ChildComputeWorkflowImpl implements ChildComputeWorkflow {
        private final ChildMathActivities activities =
                Workflow.newActivityStub(
                        ChildMathActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(10))
                                .build());

        @Override
        public String computeBranch(int index, int offset) {
            int val = activities.squarePlusOffset(index, offset);
            return "child-" + index + "=" + val;
        }
    }

    @WorkflowInterface
    public interface ParentFanOutWorkflow {
        @WorkflowMethod
        String orchestrateChildren(int count);
    }

    public static class ParentFanOutWorkflowImpl implements ParentFanOutWorkflow {
        @Override
        public String orchestrateChildren(int count) {
            String parentWfId = Workflow.getInfo().getWorkflowId();
            List<Promise<String>> childPromises = new ArrayList<>(count);
            for (int i = 1; i <= count; i++) {
                ChildComputeWorkflow child =
                        Workflow.newChildWorkflowStub(
                                ChildComputeWorkflow.class,
                                ChildWorkflowOptions.newBuilder()
                                        .setWorkflowId(parentWfId + "-child-" + i)
                                        .build());
                childPromises.add(Async.function(child::computeBranch, i, 100));
            }
            Promise.allOf(childPromises).get();
            List<String> outputs = new ArrayList<>(count);
            for (Promise<String> p : childPromises) {
                outputs.add(p.get());
            }
            return String.join("|", outputs);
        }
    }

    // =========================================================================
    // T08: ContinueAsNew (3-Iteration State Carry-Forward)
    // =========================================================================

    @WorkflowInterface
    public interface AccumulatingContinueAsNewWorkflow {
        @WorkflowMethod
        String iterate(int remaining, int accumulatedSum, List<String> historyTrail);
    }

    public static class AccumulatingContinueAsNewWorkflowImpl
            implements AccumulatingContinueAsNewWorkflow {
        @Override
        public String iterate(int remaining, int accumulatedSum, List<String> historyTrail) {
            List<String> nextTrail =
                    historyTrail == null ? new ArrayList<>() : new ArrayList<>(historyTrail);
            int nextSum = accumulatedSum + (remaining * 10);
            nextTrail.add("gen-" + remaining);
            if (remaining > 1) {
                Workflow.continueAsNew(remaining - 1, nextSum, nextTrail);
                return "";
            }
            return "sum=" + nextSum + ",trail=" + String.join("->", nextTrail);
        }
    }

    // =========================================================================
    // T09: Cancellation & Detached Compensation Scope
    // =========================================================================

    @ActivityInterface
    public interface SagaActivities {
        @ActivityMethod
        String reserveInventory(String bookingId);

        @ActivityMethod
        String compensateInventory(String bookingId);
    }

    public static class SagaActivitiesImpl implements SagaActivities {
        private final CountDownLatch reservedLatch;
        public final Map<String, String> compensations = new ConcurrentHashMap<>();

        public SagaActivitiesImpl(CountDownLatch reservedLatch) {
            this.reservedLatch = reservedLatch;
        }

        @Override
        public String reserveInventory(String bookingId) {
            reservedLatch.countDown();
            return "reserved:" + bookingId;
        }

        @Override
        public String compensateInventory(String bookingId) {
            String token = "compensated:" + bookingId;
            compensations.put(bookingId, token);
            return token;
        }
    }

    @WorkflowInterface
    public interface CancellableSagaWorkflow {
        @WorkflowMethod
        String executeBooking(String bookingId);
    }

    public static class CancellableSagaWorkflowImpl implements CancellableSagaWorkflow {
        private final SagaActivities activities =
                Workflow.newActivityStub(
                        SagaActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(10))
                                .build());

        @Override
        public String executeBooking(String bookingId) {
            activities.reserveInventory(bookingId);
            try {
                Workflow.sleep(Duration.ofSeconds(30));
                return "COMPLETED_UNEXPECTEDLY";
            } catch (CanceledFailure canceled) {
                CancellationScope detached =
                        Workflow.newDetachedCancellationScope(
                                () -> activities.compensateInventory(bookingId));
                detached.run();
                throw canceled;
            }
        }
    }

    // =========================================================================
    // T10: Sticky Cache Eviction + Deterministic WorkflowReplayer Fidelity
    // =========================================================================

    @ActivityInterface
    public interface ReplayAuditActivities {
        @ActivityMethod
        String executeStage(String stageName, String payload);
    }

    public static class ReplayAuditActivitiesImpl implements ReplayAuditActivities {
        private final CountDownLatch firstStageDone;

        public ReplayAuditActivitiesImpl(CountDownLatch firstStageDone) {
            this.firstStageDone = firstStageDone;
        }

        @Override
        public String executeStage(String stageName, String payload) {
            if ("stage-1".equals(stageName) && firstStageDone != null) {
                firstStageDone.countDown();
            }
            return stageName + "(" + payload + ")";
        }
    }

    @WorkflowInterface
    public interface ReplayableAuditWorkflow {
        @WorkflowMethod
        String executeAudit(String seed);

        @SignalMethod
        void resumeWithToken(String token);

        @QueryMethod
        String getCheckpoint();
    }

    public static class ReplayableAuditWorkflowImpl implements ReplayableAuditWorkflow {
        private final ReplayAuditActivities activities =
                Workflow.newActivityStub(
                        ReplayAuditActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(10))
                                .build());

        private String checkpoint = "BOOT";
        private String resumeToken = null;

        public ReplayableAuditWorkflowImpl() {}

        @Override
        public String executeAudit(String seed) {
            String s1 = activities.executeStage("stage-1", seed);
            Workflow.sleep(Duration.ofMillis(120));
            checkpoint = "AWAITING_SIGNAL:" + s1;
            Workflow.await(() -> resumeToken != null);
            String s2 = activities.executeStage("stage-2", resumeToken);
            checkpoint = "DONE:" + s1 + "->" + s2;
            return checkpoint;
        }

        @Override
        public void resumeWithToken(String token) {
            this.resumeToken = token;
        }

        @Override
        public String getCheckpoint() {
            return checkpoint;
        }
    }

    // =========================================================================
    // T11: Schedules & Visibility Target Workflow
    // =========================================================================

    @ActivityInterface
    public interface ScheduleAuditActivities {
        @ActivityMethod
        String recordScheduledFire(String tag);
    }

    public static class ScheduleAuditActivitiesImpl implements ScheduleAuditActivities {
        public final CountDownLatch firedLatch = new CountDownLatch(1);
        public final List<String> firedTags = new ArrayList<>();

        @Override
        public synchronized String recordScheduledFire(String tag) {
            firedTags.add(tag);
            firedLatch.countDown();
            return "fired:" + tag;
        }
    }

    @WorkflowInterface
    public interface ScheduledAuditWorkflow {
        @WorkflowMethod
        String runScheduled(String tag);
    }

    public static class ScheduledAuditWorkflowImpl implements ScheduledAuditWorkflow {
        private final ScheduleAuditActivities activities =
                Workflow.newActivityStub(
                        ScheduleAuditActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(10))
                                .build());

        @Override
        public String runScheduled(String tag) {
            return activities.recordScheduledFire(tag);
        }
    }

    // =========================================================================
    // T12: 6 MiB Native CAS Payload (Zero S3 Codec) + Flux Live CoW Fork
    // =========================================================================

    @ActivityInterface
    public interface LargePayloadAndForkActivities {
        @ActivityMethod
        byte[] xorLargeBuffer(byte[] payload, byte mask);

        @ActivityMethod
        String buildTrunkPrefix(String seed);

        @ActivityMethod
        String evaluateCandidateBranch(String trunkPrefix, String branchOption);
    }

    public static class LargePayloadAndForkActivitiesImpl implements LargePayloadAndForkActivities {
        @Override
        public byte[] xorLargeBuffer(byte[] payload, byte mask) {
            byte[] out = new byte[payload.length];
            for (int i = 0; i < payload.length; i++) {
                out[i] = (byte) (payload[i] ^ mask);
            }
            return out;
        }

        @Override
        public String buildTrunkPrefix(String seed) {
            return "trunk[" + seed + "]";
        }

        @Override
        public String evaluateCandidateBranch(String trunkPrefix, String branchOption) {
            return trunkPrefix + "=>branch[" + branchOption + "]";
        }
    }

    @WorkflowInterface
    public interface Large6MiBPayloadWorkflow {
        @WorkflowMethod
        byte[] roundTrip6MiB(byte[] rawBuffer, byte xorMask);
    }

    public static class Large6MiBPayloadWorkflowImpl implements Large6MiBPayloadWorkflow {
        private final LargePayloadAndForkActivities activities =
                Workflow.newActivityStub(
                        LargePayloadAndForkActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(20))
                                .build());

        @Override
        public byte[] roundTrip6MiB(byte[] rawBuffer, byte xorMask) {
            return activities.xorLargeBuffer(rawBuffer, xorMask);
        }
    }

    @WorkflowInterface
    public interface SpeculativeForkWorkflow {
        @WorkflowMethod
        String runSpeculative(String seed);

        @SignalMethod
        void selectCandidate(String candidate);

        @QueryMethod
        String getTrunkStatus();
    }

    public static class SpeculativeForkWorkflowImpl implements SpeculativeForkWorkflow {
        private final LargePayloadAndForkActivities activities =
                Workflow.newActivityStub(
                        LargePayloadAndForkActivities.class,
                        ActivityOptions.newBuilder()
                                .setStartToCloseTimeout(Duration.ofSeconds(10))
                                .build());

        private String trunkPrefix = null;
        private String chosenCandidate = null;

        @Override
        public String runSpeculative(String seed) {
            this.trunkPrefix = activities.buildTrunkPrefix(seed);
            Workflow.await(() -> chosenCandidate != null);
            return activities.evaluateCandidateBranch(trunkPrefix, chosenCandidate);
        }

        @Override
        public void selectCandidate(String candidate) {
            this.chosenCandidate = candidate;
        }

        @Override
        public String getTrunkStatus() {
            return trunkPrefix == null ? "INITIALIZING" : ("READY:" + trunkPrefix);
        }
    }
}
