# frozen_string_literal: true

# Official Temporal Ruby SDK (`temporalio` gem) 12-Scenario E2E Compatibility Suite for Flux (`fluxd`).

require 'digest'
require 'json'
require 'logger'
require 'securerandom'
require 'timeout'

require 'temporalio/activity'
require 'temporalio/cancellation'
require 'temporalio/client'
require 'temporalio/client/schedule'
require 'temporalio/client/with_start_workflow_operation'
require 'temporalio/common_enums'
require 'temporalio/error'
require 'temporalio/retry_policy'
require 'temporalio/version'
require 'temporalio/worker'
require 'temporalio/worker/workflow_replayer'
require 'temporalio/workflow'
require 'temporalio/workflow/future'

$stdout.sync = true
$stderr.sync = true

TARGET_HOST = ENV.fetch('FLUX_TARGET_HOST', '127.0.0.1:7233')
NAMESPACE = ENV.fetch('FLUX_NAMESPACE', 'default')
RUN_TAG = SecureRandom.hex(4)
MAIN_TASK_QUEUE = "ruby-compat-tq-#{RUN_TAG}"
PER_TEST_TIMEOUT_SEC = Integer(ENV.fetch('RUBY_COMPAT_TIMEOUT_SEC', '25'))

def assert!(cond, msg = 'Assertion failed')
  raise "AssertionError: #{msg}" unless cond
end

def assert_eq!(actual, expected, label = 'value')
  return if actual == expected

  raise "AssertionError (#{label}): expected #{expected.inspect}, got #{actual.inspect}"
end

# Thread-safe in-process side-effect tracker for activity attempts, heartbeats, compensation, and CoW fork verification.
module SharedState
  MUTEX = Mutex.new
  COUNTERS = Hash.new(0)
  RECORDS = {}

  def self.increment(key)
    MUTEX.synchronize { COUNTERS[key] += 1 }
  end

  def self.count(key)
    MUTEX.synchronize { COUNTERS[key] }
  end

  def self.set(key, val)
    MUTEX.synchronize { RECORDS[key] = val }
  end

  def self.get(key)
    MUTEX.synchronize { RECORDS[key] }
  end
end

# ==============================================================================
# T01: Sequential and Parallel Activities (`Future.all_of`)
# ==============================================================================

class T01NormalizeActivity < Temporalio::Activity::Definition
  def execute(text)
    text.strip.upcase
  end
end

class T01DecorateActivity < Temporalio::Activity::Definition
  def execute(base, suffix)
    "#{base}::#{suffix}"
  end
end

class T01ShardComputeActivity < Temporalio::Activity::Definition
  def execute(prefix, shard_idx)
    sleep(0.03)
    "#{prefix}#shard-#{shard_idx}=#{shard_idx * shard_idx}"
  end
end

class T01SequentialAndParallelWorkflow < Temporalio::Workflow::Definition
  def execute(raw_input, shard_count)
    norm = Temporalio::Workflow.execute_activity(
      T01NormalizeActivity,
      raw_input,
      start_to_close_timeout: 5.0
    )
    decorated = Temporalio::Workflow.execute_activity(
      T01DecorateActivity,
      norm,
      'V1',
      start_to_close_timeout: 5.0
    )

    futures = Array.new(shard_count) do |idx|
      Temporalio::Workflow::Future.new do
        Temporalio::Workflow.execute_activity(
          T01ShardComputeActivity,
          decorated,
          idx + 1,
          start_to_close_timeout: 5.0
        )
      end
    end

    Temporalio::Workflow::Future.all_of(*futures).wait
    {
      'sequential' => decorated,
      'parallel' => futures.map(&:result)
    }
  end
end

# ==============================================================================
# T02: Retries, Heartbeats, Heartbeat Timeout Retry, and Non-Retryable Error
# ==============================================================================

class T02FlakyThirdAttemptActivity < Temporalio::Activity::Definition
  def execute(key)
    ctx = Temporalio::Activity::Context.current
    attempt = ctx.info.attempt
    SharedState.increment("flaky:#{key}")
    if attempt < 3
      raise Temporalio::Error::ApplicationError.new(
        "transient failure on attempt #{attempt}",
        type: 'TransientUpstreamError'
      )
    end
    "recovered-on-attempt-#{attempt}"
  end
end

class T02NonRetryableActivity < Temporalio::Activity::Definition
  def execute(key)
    SharedState.increment("nonretry:#{key}")
    raise Temporalio::Error::ApplicationError.new(
      'fatal schema mismatch',
      type: 'FatalValidationError',
      non_retryable: true
    )
  end
end

class T02HeartbeatTimeoutActivity < Temporalio::Activity::Definition
  def execute(key)
    ctx = Temporalio::Activity::Context.current
    attempt = ctx.info.attempt
    SharedState.increment("hb:#{key}")

    if attempt == 1
      ctx.heartbeat('checkpoint-step-7')
      # Exceed the 0.8s heartbeat_timeout so fluxd times out attempt 1 and schedules attempt 2.
      14.times do
        break if ctx.cancellation.canceled?

        sleep(0.1)
      end
      raise 'attempt 1 should have timed out on heartbeat'
    end

    raw_first = ctx.info.raw_heartbeat_details&.first
    prev_details = if raw_first
                     proto_payload = raw_first.respond_to?(:payload) ? raw_first.payload : raw_first
                     ctx.payload_converter.from_payload(proto_payload)
                   end
    ctx.heartbeat('checkpoint-complete')
    {
      'attempt' => attempt,
      'recovered_heartbeat' => prev_details
    }
  end
end

class T02RetriesAndHeartbeatsWorkflow < Temporalio::Workflow::Definition
  def execute(key)
    fast_retry = Temporalio::RetryPolicy.new(
      initial_interval: 0.05,
      backoff_coefficient: 1.5,
      max_interval: 0.25,
      max_attempts: 5
    )

    flaky_res = Temporalio::Workflow.execute_activity(
      T02FlakyThirdAttemptActivity,
      key,
      start_to_close_timeout: 5.0,
      retry_policy: fast_retry
    )

    non_retry_caught = nil
    begin
      Temporalio::Workflow.execute_activity(
        T02NonRetryableActivity,
        key,
        start_to_close_timeout: 5.0,
        retry_policy: fast_retry
      )
    rescue Temporalio::Error::ActivityError => e
      cause = e.cause
      non_retry_caught = {
        'type' => cause.is_a?(Temporalio::Error::ApplicationError) ? cause.type : cause.class.name,
        'non_retryable' => cause.is_a?(Temporalio::Error::ApplicationError) ? cause.non_retryable : false,
        'message' => cause&.message
      }
    end

    hb_res = Temporalio::Workflow.execute_activity(
      T02HeartbeatTimeoutActivity,
      key,
      start_to_close_timeout: 6.0,
      heartbeat_timeout: 0.8,
      retry_policy: fast_retry
    )

    {
      'flaky' => flaky_res,
      'non_retryable' => non_retry_caught,
      'heartbeat' => hb_res
    }
  end
end

# ==============================================================================
# T03: Durable Timers and `Future.any_of`
# ==============================================================================

class T03TimedActivity < Temporalio::Activity::Definition
  def execute(sleep_sec, label)
    ctx = Temporalio::Activity::Context.current
    steps = [(sleep_sec / 0.05).ceil, 1].max
    steps.times do
      return 'canceled' if ctx.cancellation.canceled?

      sleep(sleep_sec.to_f / steps)
    end
    label
  end
end

class T03TimersAndAnyOfWorkflow < Temporalio::Workflow::Definition
  def execute
    # 1. Explicit durable timer
    Temporalio::Workflow.sleep(0.3)

    # 2. Race 1: short timer (0.15s) beats slow activity (1.2s)
    timer_win_future = Temporalio::Workflow::Future.new do
      Temporalio::Workflow.sleep(0.15)
      'timer_won'
    end
    slow_act_future = Temporalio::Workflow::Future.new do
      Temporalio::Workflow.execute_activity(
        T03TimedActivity,
        1.2,
        'slow_activity',
        start_to_close_timeout: 5.0
      )
    end
    race1_winner = Temporalio::Workflow::Future.any_of(timer_win_future, slow_act_future).wait

    # 3. Race 2: fast activity (0.04s) beats long timer (2.0s)
    long_timer_future = Temporalio::Workflow::Future.new do
      Temporalio::Workflow.sleep(2.0)
      'long_timer'
    end
    fast_act_future = Temporalio::Workflow::Future.new do
      Temporalio::Workflow.execute_activity(
        T03TimedActivity,
        0.04,
        'activity_won',
        start_to_close_timeout: 5.0
      )
    end
    race2_winner = Temporalio::Workflow::Future.any_of(long_timer_future, fast_act_future).wait

    {
      'slept' => true,
      'race1' => race1_winner,
      'race2' => race2_winner
    }
  end
end

# ==============================================================================
# T04: Signals, `wait_condition`, and SignalWithStart
# ==============================================================================

class T04SignalWorkflow < Temporalio::Workflow::Definition
  def initialize
    @events = []
    @sealed = false
  end

  def execute(initial_tag)
    @events << "init:#{initial_tag}"
    Temporalio::Workflow.wait_condition { @sealed && @events.size >= 3 }
    @events
  end

  workflow_signal
  def push_event(ev)
    @events << ev
  end

  workflow_signal
  def seal
    @sealed = true
  end
end

# ==============================================================================
# T05: Queries While `RUNNING` (Sticky Cache) and After `COMPLETED` (Replay)
# ==============================================================================

class T05QueryableWorkflow < Temporalio::Workflow::Definition
  def initialize
    @items = []
    @status = 'initializing'
    @done = false
  end

  def execute(seed)
    @items << seed
    @status = 'running'
    Temporalio::Workflow.wait_condition { @done }
    @status = 'completed'
    { 'final_count' => @items.size, 'items' => @items }
  end

  workflow_signal
  def append_item(item)
    @items << item
  end

  workflow_signal
  def complete_now
    @done = true
  end

  workflow_query
  def snapshot
    {
      'status' => @status,
      'items' => @items.dup
    }
  end
end

# ==============================================================================
# T06: Workflow Updates + `workflow_update_validator`
# ==============================================================================

class T06AccountUpdatesWorkflow < Temporalio::Workflow::Definition
  def initialize
    @balance = 0
    @tx_count = 0
    @closed = false
  end

  def execute(opening_balance)
    @balance = opening_balance
    Temporalio::Workflow.wait_condition { @closed }
    { 'balance' => @balance, 'tx_count' => @tx_count }
  end

  workflow_update
  def apply_delta(delta)
    # Run an activity inside the update handler to exercise multi-task durable update lifecycle too
    confirmed_delta = Temporalio::Workflow.execute_activity(
      T06ValidateLedgerActivity,
      delta,
      start_to_close_timeout: 5.0
    )
    @balance += confirmed_delta
    @tx_count += 1
    @balance
  end

  workflow_update_validator(:apply_delta)
  def validate_apply_delta(delta)
    raise ArgumentError, 'zero delta rejected' if delta == 0
    raise ArgumentError, "overdraft rejected (balance=#{@balance}, delta=#{delta})" if (@balance + delta).negative?
  end

  workflow_signal
  def close_account
    @closed = true
  end

  workflow_query
  def current_balance
    @balance
  end
end

class T06ValidateLedgerActivity < Temporalio::Activity::Definition
  def execute(delta)
    delta
  end
end

# ==============================================================================
# T07: Child Workflows Parallel Fan-Out (`start_child_workflow`)
# ==============================================================================

class T07ChildWorkerWorkflow < Temporalio::Workflow::Definition
  def execute(branch_num, multiplier)
    act_out = Temporalio::Workflow.execute_activity(
      T01ShardComputeActivity,
      "child-#{branch_num}",
      multiplier,
      start_to_close_timeout: 5.0
    )
    {
      'branch' => branch_num,
      'output' => act_out,
      'parent_id' => Temporalio::Workflow.info.parent&.workflow_id
    }
  end
end

class T07ParentFanOutWorkflow < Temporalio::Workflow::Definition
  def execute(count)
    parent_wf_id = Temporalio::Workflow.info.workflow_id
    child_futures = Array.new(count) do |idx|
      n = idx + 1
      Temporalio::Workflow::Future.new do
        child_handle = Temporalio::Workflow.start_child_workflow(
          T07ChildWorkerWorkflow,
          n,
          n + 2,
          id: "#{parent_wf_id}-child-#{n}"
        )
        child_handle.result
      end
    end

    Temporalio::Workflow::Future.all_of(*child_futures).wait
    child_futures.map(&:result)
  end
end

# ==============================================================================
# T08: `ContinueAsNewError` (3 Iterations Carrying State)
# ==============================================================================

class T08ContinueAsNewWorkflow < Temporalio::Workflow::Definition
  def execute(remaining_hops, trail = [])
    info = Temporalio::Workflow.info
    next_trail = trail + ["hop-#{remaining_hops}:#{info.run_id[0, 8]}"]
    if remaining_hops > 1
      raise Temporalio::Workflow::ContinueAsNewError.new(remaining_hops - 1, next_trail)
    end

    {
      'hops_completed' => next_trail.size,
      'trail' => next_trail,
      'final_run_id' => info.run_id,
      'first_execution_run_id' => info.first_execution_run_id
    }
  end
end

# ==============================================================================
# T09: Workflow Cancellation + Detached Cleanup Compensation
# ==============================================================================

class T09CompensationCleanupActivity < Temporalio::Activity::Definition
  def execute(saga_key, reason)
    SharedState.set("compensated:#{saga_key}", "cleaned:#{reason}")
    "cleaned:#{reason}"
  end
end

class T09CancelableSagaWorkflow < Temporalio::Workflow::Definition
  def initialize
    @ready = false
  end

  def execute(saga_key)
    @ready = true
    begin
      Temporalio::Workflow.sleep(60)
      'unexpected-normal-completion'
    rescue Temporalio::Error::CanceledError => e
      # Run compensation activity under a fresh detached Temporalio::Cancellation
      detached_cancellation, = Temporalio::Cancellation.new
      Temporalio::Workflow.execute_activity(
        T09CompensationCleanupActivity,
        saga_key,
        e.message,
        start_to_close_timeout: 5.0,
        cancellation: detached_cancellation
      )
      raise
    end
  end

  workflow_query
  def ready?
    @ready
  end
end

# ==============================================================================
# T10: Worker Restart Mid-Workflow (Sticky Fallback) + `WorkflowReplayer`
# ==============================================================================

class T10StepActivity < Temporalio::Activity::Definition
  def execute(step_name, worker_tag)
    "#{step_name}@#{worker_tag}"
  end
end

class T10RestartAndReplayWorkflow < Temporalio::Workflow::Definition
  def initialize
    @phase = 'boot'
    @resume_payload = nil
  end

  def execute(seed)
    step1 = Temporalio::Workflow.execute_activity(
      T10StepActivity,
      "step1(#{seed})",
      'pre-restart',
      start_to_close_timeout: 5.0
    )
    @phase = 'awaiting_signal'
    Temporalio::Workflow.wait_condition { !@resume_payload.nil? }
    @phase = 'resumed'
    step2 = Temporalio::Workflow.execute_activity(
      T10StepActivity,
      "step2(#{@resume_payload})",
      'post-restart',
      start_to_close_timeout: 5.0
    )
    @phase = 'done'
    {
      'step1' => step1,
      'step2' => step2,
      'signal' => @resume_payload
    }
  end

  workflow_signal
  def resume(payload)
    @resume_payload = payload
  end

  workflow_query
  def phase
    @phase
  end
end

# ==============================================================================
# T11: Schedules (`create_schedule`, `trigger`, `describe`, `delete`) & Visibility
# ==============================================================================

class T11RecordScheduledRunActivity < Temporalio::Activity::Definition
  def execute(tag)
    SharedState.increment("sched:#{tag}")
    "recorded:#{tag}"
  end
end

class T11ScheduledPingWorkflow < Temporalio::Workflow::Definition
  def execute(tag)
    act_res = Temporalio::Workflow.execute_activity(
      T11RecordScheduledRunActivity,
      tag,
      start_to_close_timeout: 5.0
    )
    "scheduled-ok:#{act_res}"
  end
end

# ==============================================================================
# T12: 6 MiB Native Payload (Zero S3 Codec) + Flux Live Copy-on-Write `__flux_fork__`
# ==============================================================================

SIX_MIB_BYTES = 6 * 1024 * 1024 # 6,291,456 bytes

class T12LargePayloadVerifyActivity < Temporalio::Activity::Definition
  def execute(envelope)
    blob = envelope.fetch('blob')
    expected_sha = envelope.fetch('sha256')
    raise "Expected #{SIX_MIB_BYTES} bytes, got #{blob.bytesize}" unless blob.bytesize == SIX_MIB_BYTES

    actual_sha = Digest::SHA256.hexdigest(blob)
    raise "SHA256 mismatch: #{actual_sha} != #{expected_sha}" unless actual_sha == expected_sha

    # Return an inverted 6 MiB blob back through fluxd CAS -> workflow -> client
    reply_blob = blob.tr('A-Z', 'a-z')
    {
      'tag' => envelope['tag'],
      'verified_in_bytes' => blob.bytesize,
      'reply_blob' => reply_blob,
      'reply_sha256' => Digest::SHA256.hexdigest(reply_blob)
    }
  end
end

class T12LargePayloadWorkflow < Temporalio::Workflow::Definition
  def execute(envelope)
    Temporalio::Workflow.execute_activity(
      T12LargePayloadVerifyActivity,
      envelope,
      start_to_close_timeout: 15.0
    )
  end
end

class T12ForkSetupActivity < Temporalio::Activity::Definition
  def execute(cohort_key)
    count = SharedState.increment("fork_setup:#{cohort_key}")
    "shared-ctx-#{cohort_key}-setup##{count}"
  end
end

class T12ForkCandidateActivity < Temporalio::Activity::Definition
  def execute(shared_ctx, branch_run_id)
    score = branch_run_id.bytes.sum % 1000
    {
      'shared_ctx' => shared_ctx,
      'branch_run_id' => branch_run_id,
      'score' => score
    }
  end
end

class T12FluxForkRolloutWorkflow < Temporalio::Workflow::Definition
  def execute(cohort_key)
    # Executed ONCE on the root trunk before the sleeping barrier.
    shared_ctx = Temporalio::Workflow.execute_activity(
      T12ForkSetupActivity,
      cohort_key,
      start_to_close_timeout: 5.0
    )
    # Barrier sleep: `__flux_fork__` with `wake_sleeping_timers: true` snapshots post-setup state
    # in Copy-on-Write arena memory and immediately wakes only the N forked child branches.
    Temporalio::Workflow.sleep(3600)
    info = Temporalio::Workflow.info
    if info.first_execution_run_id && !info.first_execution_run_id.empty? && info.run_id == info.first_execution_run_id
      Temporalio::Workflow.wait_condition { false }
    end

    Temporalio::Workflow.execute_activity(
      T12ForkCandidateActivity,
      shared_ctx,
      info.run_id,
      start_to_close_timeout: 5.0
    )
  end
end

# ==============================================================================
# Suite Runner
# ==============================================================================

ALL_MAIN_WORKFLOWS = [
  T01SequentialAndParallelWorkflow,
  T02RetriesAndHeartbeatsWorkflow,
  T03TimersAndAnyOfWorkflow,
  T04SignalWorkflow,
  T05QueryableWorkflow,
  T06AccountUpdatesWorkflow,
  T07ParentFanOutWorkflow,
  T07ChildWorkerWorkflow,
  T08ContinueAsNewWorkflow,
  T09CancelableSagaWorkflow,
  T11ScheduledPingWorkflow,
  T12LargePayloadWorkflow,
  T12FluxForkRolloutWorkflow
].freeze

ALL_MAIN_ACTIVITIES = [
  T01NormalizeActivity,
  T01DecorateActivity,
  T01ShardComputeActivity,
  T02FlakyThirdAttemptActivity,
  T02NonRetryableActivity,
  T02HeartbeatTimeoutActivity,
  T03TimedActivity,
  T06ValidateLedgerActivity,
  T09CompensationCleanupActivity,
  T11RecordScheduledRunActivity,
  T12LargePayloadVerifyActivity,
  T12ForkSetupActivity,
  T12ForkCandidateActivity
].freeze

results = []

def run_test(results, name)
  $stdout.puts ">>> Running #{name} ..."
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  detail = Timeout.timeout(PER_TEST_TIMEOUT_SEC) { yield }
  elapsed_ms = ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0) * 1000.0).round(1)
  $stdout.puts "    [PASS] #{name} (#{elapsed_ms} ms) #{detail}"
  results << { name:, status: 'PASS', latency_ms: elapsed_ms, detail: detail.to_s }
rescue StandardError, Timeout::Error => e
  elapsed_ms = ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0) * 1000.0).round(1)
  $stdout.puts "    [FAIL] #{name} (#{elapsed_ms} ms): #{e.class}: #{e.message}"
  $stdout.puts e.backtrace.first(18).map { |l| "      #{l}" }.join("\n") if e.backtrace
  if e.cause
    $stdout.puts "      Caused by: #{e.cause.class}: #{e.cause.message}"
    $stdout.puts e.cause.backtrace.first(10).map { |l| "        #{l}" }.join("\n") if e.cause.backtrace
  end
  results << {
    name:,
    status: 'FAIL',
    latency_ms: elapsed_ms,
    error_class: e.class.name,
    error_message: e.message,
    cause: e.cause ? "#{e.cause.class}: #{e.cause.message}" : nil,
    backtrace: Array(e.backtrace).first(15)
  }
end

quiet_logger = Logger.new($stderr, level: Logger::WARN)
client = Temporalio::Client.connect(TARGET_HOST, NAMESPACE, logger: quiet_logger)

$stdout.puts "========================================================================"
$stdout.puts "Temporal Ruby SDK v#{Temporalio::VERSION} (Ruby #{RUBY_VERSION}) -> Flux (#{TARGET_HOST}, ns=#{NAMESPACE})"
$stdout.puts "Task Queue: #{MAIN_TASK_QUEUE}"
$stdout.puts "========================================================================"

main_worker = Temporalio::Worker.new(
  client:,
  task_queue: MAIN_TASK_QUEUE,
  workflows: ALL_MAIN_WORKFLOWS,
  activities: ALL_MAIN_ACTIVITIES
)

main_worker.run do
  # ----------------------------------------------------------------------------
  # T01: Sequential and Parallel Activities
  # ----------------------------------------------------------------------------
  run_test(results, 'T01_SequentialAndParallelActivities') do
    out = client.execute_workflow(
      T01SequentialAndParallelWorkflow,
      '  flux ruby sdk  ',
      4,
      id: "t01-seq-par-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )
    assert_eq!(out['sequential'], 'FLUX RUBY SDK::V1', 'sequential output')
    assert_eq!(
      out['parallel'],
      [
        'FLUX RUBY SDK::V1#shard-1=1',
        'FLUX RUBY SDK::V1#shard-2=4',
        'FLUX RUBY SDK::V1#shard-3=9',
        'FLUX RUBY SDK::V1#shard-4=16'
      ],
      'parallel Future.all_of output'
    )
    "4 parallel shards + 2 sequential steps verified"
  end

  # ----------------------------------------------------------------------------
  # T02: Retries, Heartbeats, and Non-Retryable ApplicationError
  # ----------------------------------------------------------------------------
  run_test(results, 'T02_RetriesHeartbeatsAndNonRetryable') do
    key = "t02-#{RUN_TAG}"
    out = client.execute_workflow(
      T02RetriesAndHeartbeatsWorkflow,
      key,
      id: "t02-retries-hb-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )
    assert_eq!(out['flaky'], 'recovered-on-attempt-3', 'flaky retry result')
    assert_eq!(SharedState.count("flaky:#{key}"), 3, 'flaky attempt count')
    assert_eq!(SharedState.count("nonretry:#{key}"), 1, 'non-retryable attempt count')
    assert_eq!(out.dig('non_retryable', 'type'), 'FatalValidationError', 'non-retryable type')
    assert_eq!(out.dig('non_retryable', 'non_retryable'), true, 'non-retryable flag')
    assert!(out.dig('heartbeat', 'attempt').to_i >= 2, "expected heartbeat retry attempt >= 2, got #{out['heartbeat'].inspect}")
    assert_eq!(out.dig('heartbeat', 'recovered_heartbeat'), 'checkpoint-step-7', 'recovered heartbeat details')
    "attempt=3 retry, non_retryable=1 attempt, heartbeat detail=#{out.dig('heartbeat', 'recovered_heartbeat')}"
  end

  # ----------------------------------------------------------------------------
  # T03: Durable Timers and Future.any_of
  # ----------------------------------------------------------------------------
  run_test(results, 'T03_DurableTimersAndFutureAnyOf') do
    t_start = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    out = client.execute_workflow(
      T03TimersAndAnyOfWorkflow,
      id: "t03-timers-anyof-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t_start
    assert!(elapsed >= 0.4, "expected durable sleep + timer race >= 0.4s, got #{elapsed.round(3)}s")
    assert_eq!(out['slept'], true, 'slept')
    assert_eq!(out['race1'], 'timer_won', 'timer beats slow activity')
    assert_eq!(out['race2'], 'activity_won', 'fast activity beats long timer')
    "race1=#{out['race1']}, race2=#{out['race2']} (#{(elapsed * 1000).round}ms)"
  end

  # ----------------------------------------------------------------------------
  # T04: Signals, wait_condition, and SignalWithStart
  # ----------------------------------------------------------------------------
  run_test(results, 'T04_SignalsAndSignalWithStart') do
    # Part A: Standard start_workflow + signal
    h1 = client.start_workflow(
      T04SignalWorkflow,
      'standard',
      id: "t04-sig-std-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )
    h1.signal(:push_event, 'ev-1')
    h1.signal(:push_event, 'ev-2')
    h1.signal(:seal)
    assert_eq!(h1.result, %w[init:standard ev-1 ev-2], 'standard signal result')

    # Part B: SignalWithStart (`client.signal_with_start_workflow` + `WithStartWorkflowOperation`)
    sws_id = "t04-sig-sws-#{RUN_TAG}"
    op1 = Temporalio::Client::WithStartWorkflowOperation.new(
      T04SignalWorkflow,
      'sws',
      id: sws_id,
      task_queue: MAIN_TASK_QUEUE,
      id_conflict_policy: Temporalio::WorkflowIDConflictPolicy::USE_EXISTING
    )
    h2 = client.signal_with_start_workflow(:push_event, 'sws-first', start_workflow_operation: op1)

    op2 = Temporalio::Client::WithStartWorkflowOperation.new(
      T04SignalWorkflow,
      'sws',
      id: sws_id,
      task_queue: MAIN_TASK_QUEUE,
      id_conflict_policy: Temporalio::WorkflowIDConflictPolicy::USE_EXISTING
    )
    client.signal_with_start_workflow(:push_event, 'sws-second', start_workflow_operation: op2)
    h2.signal(:seal)
    # Per canonical Temporal semantics, a SignalWithStart signal handler executes in the initial activation before `execute`.
    assert_eq!(h2.result, %w[sws-first init:sws sws-second], 'signal_with_start result')
    "signal + signal_with_start (create & USE_EXISTING) verified"
  end

  # ----------------------------------------------------------------------------
  # T05: Queries While RUNNING and After COMPLETED
  # ----------------------------------------------------------------------------
  run_test(results, 'T05_QueriesRunningAndCompleted') do
    handle = client.start_workflow(
      T05QueryableWorkflow,
      'boot',
      id: "t05-query-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )
    handle.signal(:append_item, 'live-1')

    running_snap = nil
    25.times do
      snap = handle.query(:snapshot)
      if snap['status'] == 'running' && snap['items'] == %w[boot live-1]
        running_snap = snap
        break
      end
      sleep(0.05)
    end
    assert!(!running_snap.nil?, 'query while RUNNING did not observe expected state')

    handle.signal(:append_item, 'live-2')
    handle.signal(:complete_now)
    final_res = handle.result
    assert_eq!(final_res['items'], %w[boot live-1 live-2], 'workflow final items')

    completed_snap = handle.query(:snapshot)
    assert_eq!(completed_snap['status'], 'completed', 'query after COMPLETED status')
    assert_eq!(completed_snap['items'], %w[boot live-1 live-2], 'query after COMPLETED items')
    "RUNNING query + COMPLETED replay query verified"
  end

  # ----------------------------------------------------------------------------
  # T06: Workflow Updates and Update Validator
  # ----------------------------------------------------------------------------
  run_test(results, 'T06_WorkflowUpdatesAndValidator') do
    handle = client.start_workflow(
      T06AccountUpdatesWorkflow,
      100,
      id: "t06-updates-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )

    b1 = handle.execute_update(:apply_delta, 50)
    assert_eq!(b1, 150, 'first valid update')

    rejected = false
    begin
      handle.execute_update(:apply_delta, -500)
    rescue Temporalio::Error::WorkflowUpdateFailedError => e
      rejected = true
      assert!(e.cause.message.include?('overdraft rejected'), "unexpected validator error message: #{e.cause.message}")
    end
    assert!(rejected, 'expected WorkflowUpdateFailedError from validator')

    # Ensure rejected update did not fail workflow or mutate state
    assert_eq!(handle.query(:current_balance), 150, 'balance unchanged after validator rejection')

    b2 = handle.execute_update(:apply_delta, 25)
    assert_eq!(b2, 175, 'second valid update after validator rejection')

    handle.signal(:close_account)
    summary = handle.result
    assert_eq!(summary, { 'balance' => 175, 'tx_count' => 2 }, 'final account summary')
    "valid updates=150->175, invalid update cleanly rejected by validator"
  end

  # ----------------------------------------------------------------------------
  # T07: Child Workflows Parallel Fan-Out
  # ----------------------------------------------------------------------------
  run_test(results, 'T07_ChildWorkflowsFanOut') do
    parent_id = "t07-parent-#{RUN_TAG}"
    children = client.execute_workflow(
      T07ParentFanOutWorkflow,
      3,
      id: parent_id,
      task_queue: MAIN_TASK_QUEUE
    )
    assert_eq!(children.size, 3, '3 child workflows')
    assert_eq!(children.map { |c| c['branch'] }, [1, 2, 3], 'child branch numbers')
    assert!(children.all? { |c| c['parent_id'] == parent_id }, "expected parent_id=#{parent_id}, got #{children.inspect}")
    assert_eq!(
      children.map { |c| c['output'] },
      ['child-1#shard-3=9', 'child-2#shard-4=16', 'child-3#shard-5=25'],
      'child workflow outputs'
    )
    "3 parallel child workflows completed"
  end

  # ----------------------------------------------------------------------------
  # T08: ContinueAsNew (3 Iterations Carrying State)
  # ----------------------------------------------------------------------------
  run_test(results, 'T08_ContinueAsNew') do
    handle = client.start_workflow(
      T08ContinueAsNewWorkflow,
      3,
      id: "t08-can-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )
    first_run_id = handle.result_run_id
    out = handle.result
    assert_eq!(out['hops_completed'], 3, '3 continue-as-new hops')
    assert!(out['trail'].size == 3, "expected 3 trail entries, got #{out['trail'].inspect}")
    assert!(out['final_run_id'] != first_run_id, 'expected final_run_id to differ from initial run_id')
    "3 hops completed (#{first_run_id} -> #{out['final_run_id']})"
  end

  # ----------------------------------------------------------------------------
  # T09: Workflow Cancellation and Detached Compensation Activity
  # ----------------------------------------------------------------------------
  run_test(results, 'T09_CancellationAndCompensation') do
    saga_key = "t09-#{RUN_TAG}"
    handle = client.start_workflow(
      T09CancelableSagaWorkflow,
      saga_key,
      id: "t09-cancel-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )

    # Wait until the first workflow task has started the timer
    30.times do
      hist = handle.fetch_history
      break if hist.events.any? { |ev| !ev.timer_started_event_attributes.nil? }

      sleep(0.05)
    end

    handle.cancel

    canceled_err = nil
    begin
      handle.result
    rescue Temporalio::Error::WorkflowFailedError => e
      canceled_err = e
    end
    assert!(!canceled_err.nil?, 'expected WorkflowFailedError on canceled workflow')
    assert!(
      canceled_err.cause.is_a?(Temporalio::Error::CanceledError),
      "expected CanceledError cause, got #{canceled_err.cause.class}"
    )
    comp = SharedState.get("compensated:#{saga_key}")
    assert!(!comp.nil? && comp.start_with?('cleaned:'), "expected compensation side-effect, got #{comp.inspect}")
    desc = handle.describe
    assert_eq!(desc.status, Temporalio::Client::WorkflowExecutionStatus::CANCELED, 'workflow status CANCELED')
    "workflow CANCELED + detached cleanup activity executed (#{comp})"
  end

  # ----------------------------------------------------------------------------
  # T10: Worker Restart Mid-Workflow + Sticky Fallback + WorkflowReplayer
  # ----------------------------------------------------------------------------
  run_test(results, 'T10_WorkerRestartAndReplayer') do
    restart_tq = "ruby-compat-restart-tq-#{RUN_TAG}"
    wf_id = "t10-restart-#{RUN_TAG}"
    handle = nil

    worker1 = Temporalio::Worker.new(
      client:,
      task_queue: restart_tq,
      workflows: [T10RestartAndReplayWorkflow],
      activities: [T10StepActivity],
      identity: "worker-1-#{RUN_TAG}",
      sticky_queue_schedule_to_start_timeout: 1.0
    )

    worker1.run do
      handle = client.start_workflow(
        T10RestartAndReplayWorkflow,
        'alpha',
        id: wf_id,
        task_queue: restart_tq
      )
      40.times do
        break if (handle.query(:phase) rescue nil) == 'awaiting_signal'

        sleep(0.05)
      end
      assert_eq!(handle.query(:phase), 'awaiting_signal', 'Worker 1 reached awaiting_signal')
    end
    # Worker 1 is now completely shut down. Signal while zero workers are alive on restart_tq:
    handle.signal(:resume, 'beta-from-worker2')

    worker2 = Temporalio::Worker.new(
      client:,
      task_queue: restart_tq,
      workflows: [T10RestartAndReplayWorkflow],
      activities: [T10StepActivity],
      identity: "worker-2-#{RUN_TAG}",
      sticky_queue_schedule_to_start_timeout: 1.0
    )

    out = worker2.run do
      handle.result
    end

    assert_eq!(
      out,
      {
        'step1' => 'step1(alpha)@pre-restart',
        'step2' => 'step2(beta-from-worker2)@post-restart',
        'signal' => 'beta-from-worker2'
      },
      'Worker 2 sticky-fallback + history replay result'
    )

    history = handle.fetch_history
    replayer = Temporalio::Worker::WorkflowReplayer.new(workflows: [T10RestartAndReplayWorkflow])
    replayer.replay_workflow(history)
    "Worker1->Worker2 sticky fallback + WorkflowReplayer (#{history.events.size} events)"
  end

  # ----------------------------------------------------------------------------
  # T11: Schedules (`create_schedule`, `trigger`, `describe`, `delete`) + Visibility
  # ----------------------------------------------------------------------------
  run_test(results, 'T11_SchedulesAndVisibility') do
    sched_id = "t11-sched-#{RUN_TAG}"
    sched_tag = "tag-#{RUN_TAG}"
    sched_wf_prefix = "t11-sched-wf-#{RUN_TAG}"

    schedule = Temporalio::Client::Schedule.new(
      action: Temporalio::Client::Schedule::Action::StartWorkflow.new(
        T11ScheduledPingWorkflow,
        sched_tag,
        id: sched_wf_prefix,
        task_queue: MAIN_TASK_QUEUE
      ),
      spec: Temporalio::Client::Schedule::Spec.new(
        intervals: [Temporalio::Client::Schedule::Spec::Interval.new(every: 3600)]
      )
    )

    sched_handle = client.create_schedule(sched_id, schedule)
    begin
      sched_handle.trigger

      60.times do
        break if SharedState.count("sched:#{sched_tag}") >= 1

        sleep(0.05)
      end
      assert!(SharedState.count("sched:#{sched_tag}") >= 1, 'scheduled workflow did not execute after trigger')

      desc = sched_handle.describe
      assert_eq!(desc.id, sched_id, 'schedule describe id')
    ensure
      sched_handle.delete
    end

    # Visibility: list_workflows + count_workflows
    listed = client.list_workflows.to_a
    assert!(listed.size >= 8, "expected list_workflows >= 8 executions, got #{listed.size}")
    assert!(
      listed.any? { |wf| wf.id == "t01-seq-par-#{RUN_TAG}" },
      'expected T01 workflow in list_workflows'
    )

    filtered = client.list_workflows("WorkflowType = 'T01SequentialAndParallelWorkflow'").to_a
    assert!(
      filtered.any? { |wf| wf.id == "t01-seq-par-#{RUN_TAG}" },
      'expected T01 workflow in filtered list_workflows'
    )

    counted = client.count_workflows
    assert!(counted.count >= 8, "expected count_workflows >= 8, got #{counted.count}")
    "schedule created/triggered/described/deleted + list_workflows(#{listed.size}) & count_workflows(#{counted.count})"
  end

  # ----------------------------------------------------------------------------
  # T12: 6 MiB Native Payload (Zero S3 Codec) + Flux Copy-on-Write `__flux_fork__`
  # ----------------------------------------------------------------------------
  run_test(results, 'T12_Large6MiBNativePayloadAndFluxFork') do
    # Part 1: 6 MiB (6,291,456 bytes) native payload round-trip through Workflow + Activity (zero S3 PayloadCodec!)
    pattern = 'FLUXRUBY6MIBPAYLOADTEST_' # 24 bytes
    blob = pattern * (SIX_MIB_BYTES / pattern.bytesize)
    assert_eq!(blob.bytesize, SIX_MIB_BYTES, '6 MiB input size')
    sha = Digest::SHA256.hexdigest(blob)

    large_out = client.execute_workflow(
      T12LargePayloadWorkflow,
      { 'tag' => "6mib-#{RUN_TAG}", 'blob' => blob, 'sha256' => sha },
      id: "t12-6mib-#{RUN_TAG}",
      task_queue: MAIN_TASK_QUEUE
    )
    assert_eq!(large_out['verified_in_bytes'], SIX_MIB_BYTES, 'activity verified 6 MiB')
    reply_blob = large_out.fetch('reply_blob')
    assert_eq!(reply_blob.bytesize, SIX_MIB_BYTES, '6 MiB reply size')
    assert_eq!(Digest::SHA256.hexdigest(reply_blob), large_out['reply_sha256'], '6 MiB reply SHA256')

    # Part 2: Flux live Copy-on-Write `__flux_fork__` + `__flux_prune__` directly from Ruby
    cohort_key = "cohort-#{RUN_TAG}"
    cohort_wf_id = "t12-fork-#{RUN_TAG}"
    parent_handle = client.start_workflow(
      T12FluxForkRolloutWorkflow,
      cohort_key,
      id: cohort_wf_id,
      task_queue: MAIN_TASK_QUEUE
    )
    parent_run_id = parent_handle.result_run_id

    # Wait until post-setup sleeping barrier (`TimerStarted`) is committed on fluxd
    timer_ready = false
    60.times do
      hist = parent_handle.fetch_history
      if hist.events.any? { |ev| !ev.timer_started_event_attributes.nil? }
        timer_ready = true
        break
      end
      sleep(0.03)
    end
    assert!(timer_ready, 'barrier workflow did not commit TimerStarted before fork')
    assert_eq!(SharedState.count("fork_setup:#{cohort_key}"), 1, 'setup activity ran once on trunk')

    fork_resp = parent_handle.query(
      '__flux_fork__',
      {
        'branch_count' => 3,
        'request_id' => "ruby-fork-#{RUN_TAG}",
        'wake_sleeping_timers' => true
      }
    )
    branch_run_ids = Array(fork_resp['run_ids'])
    fork_latency_ns = Integer(fork_resp['fork_latency_ns'] || 0)
    assert_eq!(branch_run_ids.size, 3, '3 forked CoW branch run_ids')
    assert_eq!(branch_run_ids.uniq.size, 3, 'distinct branch run_ids')

    branch_outcomes = branch_run_ids.map do |rid|
      client.workflow_handle(cohort_wf_id, run_id: rid).result
    end

    # Prove true Copy-on-Write fork: setup activity NEVER re-executed on any of the 3 forked branches!
    assert_eq!(SharedState.count("fork_setup:#{cohort_key}"), 1, 'setup activity STILL 1 after 3 branches ran')
    assert_eq!(branch_outcomes.map { |b| b['branch_run_id'] }, branch_run_ids, 'each branch reported its own run_id')
    assert!(
      branch_outcomes.all? { |b| b['shared_ctx'] == "shared-ctx-#{cohort_key}-setup#1" },
      'all forked branches inherited CoW pre-barrier setup state'
    )

    winner = branch_outcomes.max_by { |b| b['score'] }
    losers_and_parent = (branch_run_ids - [winner['branch_run_id']]) + [parent_run_id]
    winner_handle = client.workflow_handle(cohort_wf_id, run_id: winner['branch_run_id'])
    prune_resp = winner_handle.query('__flux_prune__', { 'run_ids' => losers_and_parent })
    pruned_count = Integer(prune_resp['pruned_count'] || 0)
    assert!(pruned_count >= 2, "expected pruned_count >= 2, got #{prune_resp.inspect}")

    "6 MiB in+out verified (zero S3) + CoW __flux_fork__ (3 branches in #{(fork_latency_ns / 1000.0).round(1)}us, pruned=#{pruned_count})"
  end
end

$stdout.puts "\n========================================================================"
$stdout.puts "SUMMARY (#{results.count { |r| r[:status] == 'PASS' }}/#{results.size} PASSED)"
$stdout.puts "========================================================================"
results.each do |r|
  $stdout.puts format('  %-44s %-6s %8.1f ms  %s', r[:name], r[:status], r[:latency_ms], r[:detail] || r[:error_message])
end
$stdout.puts "JSON_REPORT=#{JSON.generate(results)}"

exit(results.all? { |r| r[:status] == 'PASS' } ? 0 : 1)
