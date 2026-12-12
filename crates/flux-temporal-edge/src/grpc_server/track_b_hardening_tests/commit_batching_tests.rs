//! The commit path under concurrency. Commands that reach a shard together must share its log
//! flushes rather than each paying for one, and the metadata journal must not ask the device
//! for a stronger barrier than the log it sits next to.

use super::*;

const NS: &str = "default";

/// A shard's state, driven one command at a time on the test's own thread. The shard thread
/// closes a batch on a wall-clock budget, so how many flushes a served burst takes depends on
/// how busy the machine is. Here a batch is exactly the commands the test hands in.
struct Shard {
    _dir: ScopedTestDir,
    core: ShardCore,
    driver: SimDriver,
    meta_map: HashMap<u128, WorkflowMeta>,
    latest_root_by_wf: HashMap<(String, String), (u128, u32)>,
    run_id_to_root: HashMap<String, (u128, u32)>,
    query_state: ShardQueryState,
    meta_journal: MetaJournal,
    peer_net: Option<PeerNetBroadcaster>,
    cluster_txs: Vec<PriorityShardSender>,
    own_queue: PriorityShardReceiver,
    outbound_scratch: Vec<ReplicationMsg>,
    quorum_waiters: Vec<QuorumWaiter>,
    buffered_ops: HashMap<ExecutionKey, VecDeque<BufferedExternalOp>>,
    role_flag: AtomicU8,
    leader_addr: RwLock<Option<String>>,
    last_heartbeat_sent_ms: u64,
    last_leader_contact_ms: u64,
}

impl Shard {
    fn boot(tag: &str, seed: u64) -> Self {
        let dir = ScopedTestDir::new(tag);
        let mut driver = SimDriver::new(seed);
        let cfg = ShardConfig::default();
        let core = ShardCore::boot(&mut driver, &dir.0, cfg, now_epoch_ms()).unwrap();
        let mut meta_map = HashMap::new();
        let mut latest_root_by_wf = HashMap::new();
        let mut run_id_to_root = HashMap::new();
        let mut meta_journal = MetaJournal::open_for_shard(
            &driver,
            &dir.0,
            cfg.shard_id,
            cfg.replica_id,
            &mut meta_map,
            &mut latest_root_by_wf,
            &mut run_id_to_root,
        )
        .unwrap();
        meta_journal.track_pending_repl = false;
        let (own_tx, own_queue) = create_priority_shard_channel();
        Self {
            _dir: dir,
            role_flag: AtomicU8::new(role_to_u8(core.quorum.role())),
            core,
            driver,
            meta_map,
            latest_root_by_wf,
            run_id_to_root,
            query_state: ShardQueryState::default(),
            meta_journal,
            peer_net: None,
            cluster_txs: vec![own_tx],
            own_queue,
            outbound_scratch: Vec::new(),
            quorum_waiters: Vec::new(),
            buffered_ops: HashMap::new(),
            leader_addr: RwLock::new(None),
            last_heartbeat_sent_ms: 0,
            last_leader_contact_ms: now_epoch_ms(),
        }
    }

    fn process(&mut self, cmd: ShardRpcCommand) {
        let (mut notify_wf, mut notify_act, mut notify_done) = (false, false, false);
        ShardEdgeHandle::process_one_cmd(
            cmd,
            0,
            0,
            &mut self.core,
            &mut self.driver,
            &mut self.meta_map,
            &mut self.latest_root_by_wf,
            &mut self.run_id_to_root,
            &mut self.query_state,
            &mut self.meta_journal,
            &mut self.peer_net,
            &mut self.cluster_txs,
            &mut self.outbound_scratch,
            &mut self.quorum_waiters,
            &mut self.buffered_ops,
            &self.role_flag,
            &self.leader_addr,
            &mut self.last_heartbeat_sent_ms,
            &mut self.last_leader_contact_ms,
            &mut notify_wf,
            &mut notify_act,
            &mut notify_done,
        );
    }

    /// What the shard thread does once at the end of every batch.
    fn commit(&mut self) {
        ShardEdgeHandle::seal_broadcast_and_reap(
            0,
            &mut self.core,
            &mut self.driver,
            &mut self.meta_journal,
            None,
            &mut self.outbound_scratch,
        )
        .unwrap();
        let (mut notify_wf, mut notify_act, mut notify_done) = (false, false, false);
        ShardEdgeHandle::drain_quorum_waiters(
            &self.core,
            &mut self.meta_journal,
            &mut self.quorum_waiters,
            &mut notify_wf,
            &mut notify_act,
            &mut notify_done,
        );
    }

    /// Runs what the shard has queued for itself (child starts, reports back to parents) as
    /// one batch per round, until nothing is left. Returns the commands it ran.
    fn run_own_queue_to_quiescence(&mut self) -> usize {
        let mut ran = 0;
        loop {
            let mut in_round = 0;
            while let Ok(cmd) = self.own_queue.try_recv() {
                self.process(cmd);
                in_round += 1;
            }
            self.commit();
            if in_round == 0 {
                return ran;
            }
            ran += in_round;
        }
    }

    /// One log sequence number is one sealed 4 KiB sector, so the distance between two
    /// readings is the number of flushes issued in between.
    fn log_flushes(&self) -> u64 {
        self.core.wal.next_lsn()
    }

    fn assert_log_is_durable(&self) {
        assert!(!self.core.wal.has_staged_records(), "records are still waiting to be sealed");
        assert!(!self.core.wal.is_flush_in_flight(), "a log flush has not completed");
        assert!(self.quorum_waiters.is_empty(), "callers are still waiting for the log");
    }

    fn start_runs(&mut self, prefix: &str, runs: usize) {
        let replies: Vec<_> = (0..runs)
            .map(|i| {
                let (reply, rx) = oneshot::channel();
                let req = start_req(&format!("{prefix}-{i}"), "q-batch");
                self.process(ShardRpcCommand::StartWorkflow { req, reply });
                rx
            })
            .collect();
        self.commit();
        for mut rx in replies {
            rx.try_recv().unwrap().unwrap();
        }
    }

    fn event_types(&mut self, workflow_id: &str) -> Vec<i32> {
        let (reply, mut rx) = oneshot::channel();
        self.process(ShardRpcCommand::TryGetHistory {
            namespace: NS.to_string(),
            workflow_id: workflow_id.to_string(),
            run_id: String::new(),
            close_event_only: false,
            wait_for_close: false,
            wait_all_events: false,
            park_on_caught_up: false,
            maximum_page_size: 0,
            next_page_token: Vec::new(),
            reply,
        });
        let history = rx.try_recv().unwrap().unwrap().unwrap().history.unwrap();
        history.events.iter().map(|e| e.event_type).collect()
    }
}

fn start_req(workflow_id: &str, task_queue: &str) -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_id: workflow_id.to_string(),
        workflow_type: Some(WorkflowType {
            name: "Scripted".to_string(),
        }),
        task_queue: Some(TaskQueue {
            name: task_queue.to_string(),
            ..Default::default()
        }),
        request_id: format!("start-{workflow_id}"),
        ..Default::default()
    }
}

fn execution(workflow_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: workflow_id.to_string(),
        run_id: String::new(),
    })
}

fn count(types: &[i32], event_type: i32) -> usize {
    types.iter().filter(|&&t| t == event_type).count()
}

/// A caller is answered only once its record is durable, so a command that does not flush
/// the log itself cannot have answered yet.
fn assert_unanswered<T>(what: &str, replies: &mut [oneshot::Receiver<T>]) {
    let answered = replies.iter_mut().map(|rx| rx.try_recv().is_ok()).filter(|&a| a).count();
    assert_eq!(answered, 0, "{answered} {what} were answered before the log was flushed");
}

#[test]
fn signals_in_one_batch_share_one_log_flush() {
    const RUNS: usize = 64;
    let mut shard = Shard::boot("commit_batch_signal", 0xC0_5161);
    shard.start_runs("wf", RUNS);

    let before = shard.log_flushes();
    let mut replies: Vec<_> = (0..RUNS)
        .map(|i| {
            let (reply, rx) = oneshot::channel();
            let req = SignalWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(&format!("wf-{i}")),
                signal_name: "go".to_string(),
                request_id: format!("signal-{i}"),
                ..Default::default()
            };
            shard.process(ShardRpcCommand::SignalWorkflow { req, reply });
            rx
        })
        .collect();

    assert_eq!(shard.log_flushes(), before, "a signal flushed the log on its own");
    assert_unanswered("signals", &mut replies);

    shard.commit();
    assert_eq!(shard.log_flushes() - before, 1, "{RUNS} signals in one batch");
    shard.assert_log_is_durable();
    for mut rx in replies {
        rx.try_recv().unwrap().unwrap();
    }
    for i in 0..RUNS {
        let types = shard.event_types(&format!("wf-{i}"));
        assert_eq!(count(&types, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED), 1, "wf-{i}: {types:?}");
    }
}

#[test]
fn cancels_and_terminates_in_one_batch_share_one_log_flush() {
    const RUNS: usize = 64;
    let mut shard = Shard::boot("commit_batch_close", 0xC0_5162);
    shard.start_runs("wf", RUNS);

    let before = shard.log_flushes();
    let mut cancel_replies = Vec::new();
    let mut terminate_replies = Vec::new();
    for i in 0..RUNS {
        let workflow_execution = execution(&format!("wf-{i}"));
        if i % 2 == 0 {
            let (reply, rx) = oneshot::channel();
            let req = RequestCancelWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution,
                request_id: format!("cancel-{i}"),
                ..Default::default()
            };
            shard.process(ShardRpcCommand::RequestCancelWorkflow { req, reply });
            cancel_replies.push(rx);
        } else {
            let (reply, rx) = oneshot::channel();
            let req = TerminateWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution,
                reason: "batch".to_string(),
                ..Default::default()
            };
            shard.process(ShardRpcCommand::TerminateWorkflow { req, reply });
            terminate_replies.push(rx);
        }
    }

    assert_eq!(shard.log_flushes(), before, "a cancel or terminate flushed the log on its own");
    assert_unanswered("cancels", &mut cancel_replies);
    assert_unanswered("terminates", &mut terminate_replies);

    shard.commit();
    assert_eq!(shard.log_flushes() - before, 1, "{RUNS} cancels and terminates in one batch");
    shard.assert_log_is_durable();
    for mut rx in cancel_replies {
        rx.try_recv().unwrap().unwrap();
    }
    for mut rx in terminate_replies {
        rx.try_recv().unwrap().unwrap();
    }
    for i in 0..RUNS {
        let types = shard.event_types(&format!("wf-{i}"));
        let expected = if i % 2 == 0 {
            EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED
        } else {
            EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED
        };
        assert_eq!(count(&types, expected), 1, "wf-{i}: {types:?}");
    }
}

/// A parent that starts many children in one task: each child start and each report back to
/// the parent used to be its own flush, which made fan-out cost grow with the number of
/// children times the device's flush time.
#[test]
fn child_fan_out_shares_log_flushes() {
    const CHILDREN: usize = 32;
    let mut shard = Shard::boot("commit_batch_children", 0xC0_5163);

    let (reply, mut started) = oneshot::channel();
    shard.process(ShardRpcCommand::StartWorkflow {
        req: start_req("wf-parent", "q-parent"),
        reply,
    });
    shard.commit();
    started.try_recv().unwrap().unwrap();

    let (reply, mut polled) = oneshot::channel();
    shard.process(ShardRpcCommand::TryPollWorkflowTask {
        namespace: NS.to_string(),
        task_queue: "q-parent".to_string(),
        sticky_queue: None,
        identity: "worker".to_string(),
        worker_version: None,
        reply,
    });
    shard.commit();
    let task = polled.try_recv().unwrap().unwrap().expect("the parent's first task");

    let before = shard.log_flushes();
    let commands = (0..CHILDREN)
        .map(|i| Command {
            command_type: COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
            attributes: Some(command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: format!("wf-child-{i}"),
                    workflow_type: Some(WorkflowType {
                        name: "Child".to_string(),
                    }),
                    task_queue: Some(TaskQueue {
                        name: "q-child".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        })
        .collect();
    let (reply, mut completed) = oneshot::channel();
    shard.process(ShardRpcCommand::CompleteWorkflowTask {
        scope_ns: None,
        req: RespondWorkflowTaskCompletedRequest {
            task_token: task.task_token,
            commands,
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        },
        reply,
    });
    shard.commit();
    completed.try_recv().unwrap().unwrap();

    let ran = shard.run_own_queue_to_quiescence();
    let flushes = shard.log_flushes() - before;
    shard.assert_log_is_durable();

    // Starting a child and telling the parent are two commits per child. Unshared, that is
    // at least one flush per child; shared, it is one per round the shard needs.
    assert!(ran >= 2 * CHILDREN, "only {ran} commands ran for {CHILDREN} children");
    assert!(
        flushes < (CHILDREN / 2) as u64,
        "starting {CHILDREN} children from one task took {flushes} log flushes"
    );
    let types = shard.event_types("wf-parent");
    assert_eq!(
        count(&types, EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED),
        CHILDREN,
        "the parent never learned that all its children started: {types:?}"
    );
    for i in 0..CHILDREN {
        let child = format!("wf-child-{i}");
        let types = shard.event_types(&child);
        assert_eq!(count(&types, EVENT_TYPE_WORKFLOW_EXECUTION_STARTED), 1, "{child}: {types:?}");
    }
}

fn open_journal<D: IoDriver>(driver: &D, dir: &std::path::Path) -> MetaJournal {
    MetaJournal::open_for_shard(
        driver,
        dir,
        0,
        0,
        &mut HashMap::new(),
        &mut HashMap::new(),
        &mut HashMap::new(),
    )
    .unwrap()
}

#[test]
fn metadata_journal_is_strict_unless_the_log_driver_is_not() {
    let dir = ScopedTestDir::new("commit_journal_strict");
    let journal = open_journal(&SimDriver::new(0xC0_5164), &dir.0);
    assert_eq!(journal.durability, DurabilityMode::StrictFua);
}

/// `fluxd dev` on macOS writes log sectors without the drive-cache flush. The journal used to
/// issue that flush anyway on every commit, so each commit waited several milliseconds for a
/// guarantee the log beside it did not give.
#[cfg(target_os = "macos")]
#[test]
fn metadata_journal_takes_the_durability_of_the_log_driver() {
    use flux_io::DarwinDriver;

    for mode in [DurabilityMode::DirectNoCacheOnly, DurabilityMode::StrictFua] {
        let dir = ScopedTestDir::new("commit_journal_mode");
        let mut journal = open_journal(&DarwinDriver::new(mode, 8), &dir.0);
        assert_eq!(journal.durability, mode);

        journal.append_signal_meta(7, 1, "go");
        assert!(journal.unsynced_writes);
        journal.sync_if_dirty().unwrap();
        assert!(!journal.unsynced_writes);
        let written = journal.file_len();
        assert!(written > 0);
        drop(journal);

        let reopened = open_journal(&DarwinDriver::new(mode, 8), &dir.0);
        assert_eq!(reopened.file_len(), written, "{mode:?}: the synced frame must be in the file");
    }
}
