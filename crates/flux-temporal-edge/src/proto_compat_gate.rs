//! Compiler-enforced Temporal protobuf compatibility gate and descriptor ledger.
//!
//! Whenever `crates/flux-proto/proto/temporal/api` is updated via `./scripts/sync-temporal-protos.sh`:
//! 1. **Compile-time exhaustive struct destructuring** (no `..` rest patterns) fails `cargo check`
//!    on any new field added to core request, command, poll, or capability messages until it is
//!    classified into one of three dispositions:
//!    - `implemented!`: read and acted on by Flux.
//!    - `ignore_safe!`: benign SDK telemetry, hint, or default metadata (`sdk_metadata`,
//!      `metering_metadata`, `worker_version_capabilities`, unversioned `deployment_options`,
//!      `links`, `priority`), accepted silently so routine `pip`/`npm`/`go get` SDK upgrades
//!      never break customers.
//!    - `reject_if`: unbuilt semantic fields that would alter execution correctness if silently
//!      dropped (`completion_callbacks`, active `versioning_override`, `on_conflict_options`
//!      callback attachment, `time_skipping_config`, `WorkerVersioningMode::Versioned` deployment
//!      routing, or chunked `intermediate_page` WFT completions).
//! 2. **Response-shape invariant helper** (`ensure_workflow_execution_info_shape`) guarantees
//!    sub-messages that Temporal SDKs dereference without nil checks (`execution`, `r#type`,
//!    `start_time`, `memo`, `search_attributes`) are never `None`.
//! 3. **Descriptor ledger unit tests** over `flux_proto::FILE_DESCRIPTOR_SET` verify every
//!    `WorkflowService` RPC, `OperatorService` RPC, `CommandType` enum variant, and
//!    `GetSystemInfoResponse.Capabilities` flag is explicitly accounted for.

#![allow(clippy::result_large_err, deprecated)]

use crate::temporal_proto::{
    Memo, ProtoTimestamp, SearchAttributes, WorkflowExecution, WorkflowExecutionInfo, WorkflowType,
};
use flux_proto::temporal::api::command::v1::{
    self as cmd_pb, command::Attributes as CmdAttrs, Command,
};
use flux_proto::temporal::api::common::v1::TimeSkippingConfig;
use flux_proto::temporal::api::deployment::v1::WorkerDeploymentOptions;
use flux_proto::temporal::api::enums::v1::{VersioningBehavior, WorkerVersioningMode};
use flux_proto::temporal::api::namespace::v1::namespace_info::{
    Capabilities as NamespaceCapabilities, Limits as NamespaceLimits,
};
use flux_proto::temporal::api::worker::v1 as worker_pb;
use flux_proto::temporal::api::workflow::v1::{
    NewWorkflowExecutionInfo, OnConflictOptions, VersioningOverride,
};
use flux_proto::temporal::api::workflowservice::v1::{
    self as ws, execute_multi_operation_request, get_system_info_response::Capabilities,
};
use tonic::Status;

macro_rules! implemented {
    ($($field:ident),* $(,)?) => {
        $( let _ = $field; )*
    };
}

macro_rules! ignore_safe {
    ($($field:ident => $reason:literal),* $(,)?) => {
        $(
            let _ = $field;
            let _: &'static str = $reason;
        )*
    };
}

/// Single authoritative constructor for `GetSystemInfoResponse.Capabilities`.
/// Constructed without `..Default::default()` so adding any new capability boolean upstream
/// fails compilation until explicitly reviewed and set here.
pub fn system_info_capabilities() -> Capabilities {
    Capabilities {
        signal_and_query_header: true,
        internal_error_differentiation: true,
        activity_failure_include_heartbeat: true,
        supports_schedules: true,
        encoded_failure_attributes: true,
        build_id_based_versioning: true,
        upsert_memo: true,
        eager_workflow_start: true,
        sdk_metadata: true,
        count_group_by_execution_status: true,
        nexus: false,
        server_scaled_deployments: false,
        server_scaled_provider_cloud_run: false,
    }
}

/// Single authoritative constructor for `DescribeNamespaceResponse.namespace_info.capabilities`.
/// Constructed without `..Default::default()` so adding any new namespace capability boolean
/// upstream fails compilation until explicitly reviewed and set here.
pub fn namespace_info_capabilities() -> NamespaceCapabilities {
    NamespaceCapabilities {
        eager_workflow_start: true,
        sync_update: true,
        async_update: true,
        worker_heartbeats: true,
        reported_problems_search_attribute: false,
        workflow_pause: true,
        standalone_activities: true,
        worker_poll_complete_on_shutdown: false,
        poller_autoscaling: false,
        worker_commands: false,
        standalone_nexus_operation: false,
        workflow_update_callbacks: false,
        poller_autoscaling_auto_enroll: false,
        workflow_task_completion_pagination: false,
        standalone_activity_start_delay: false,
        standalone_activity_batch_operations: false,
        standalone_activity_operator_commands: false,
        standalone_nexus_operation_batch_operations: false,
        standalone_nexus_operation_nexus_handler_callbacks: false,
    }
}

/// Single authoritative constructor for `DescribeNamespaceResponse.namespace_info.limits`.
/// Constructed without `..Default::default()` so adding any new limit field upstream fails
/// compilation until explicitly reviewed and set here.
pub fn namespace_info_limits(blob_size_limit_bytes: usize) -> NamespaceLimits {
    NamespaceLimits {
        blob_size_limit_error: blob_size_limit_bytes.min(i64::MAX as usize) as i64,
        memo_size_limit_error: 2 * 1024 * 1024,
        workflow_task_completion_size_limit_error: 0,
    }
}

/// Ensures sub-messages on `WorkflowExecutionInfo` that Go/Java/Core SDKs dereference directly
/// are always populated, while exhaustively binding `WorkflowExecutionInfo` fields so new
/// visibility/describe response fields are audited at compile time.
pub fn ensure_workflow_execution_info_shape(info: &mut WorkflowExecutionInfo) {
    let WorkflowExecutionInfo {
        execution,
        r#type,
        start_time,
        close_time,
        status,
        history_length,
        parent_namespace_id,
        parent_execution,
        execution_time,
        memo,
        search_attributes,
        auto_reset_points,
        task_queue,
        state_transition_count,
        history_size_bytes,
        most_recent_worker_version_stamp,
        execution_duration,
        root_execution,
        assigned_build_id,
        inherited_build_id,
        first_run_id,
        versioning_info,
        worker_deployment_name,
        priority,
        external_payload_size_bytes,
        external_payload_count,
    } = info;

    if execution.is_none() {
        *execution = Some(WorkflowExecution::default());
    }
    if r#type.is_none() {
        *r#type = Some(WorkflowType::default());
    }
    if start_time.is_none() {
        *start_time = Some(ProtoTimestamp::default());
    }
    if memo.is_none() {
        *memo = Some(Memo::default());
    }
    if search_attributes.is_none() {
        *search_attributes = Some(SearchAttributes::default());
    }

    implemented!(
        close_time,
        status,
        history_length,
        parent_namespace_id,
        parent_execution,
        execution_time,
        task_queue,
        state_transition_count,
        history_size_bytes,
        most_recent_worker_version_stamp,
        execution_duration,
        root_execution,
        first_run_id,
        priority,
    );
    ignore_safe!(
        auto_reset_points => "optional reset points list",
        assigned_build_id => "worker versioning v1 optional string",
        inherited_build_id => "worker versioning v1 optional string",
        versioning_info => "worker deployment routing info unset when unversioned",
        worker_deployment_name => "worker deployment name unset when unversioned",
        external_payload_size_bytes => "claim-check accounting optional stat",
        external_payload_count => "claim-check accounting optional stat",
    );
}

fn has_active_versioning_override(vo: Option<&VersioningOverride>) -> bool {
    let Some(vo) = vo else {
        return false;
    };
    let VersioningOverride {
        behavior,
        deployment,
        pinned_version,
        r#override,
    } = vo;
    *behavior != VersioningBehavior::Unspecified as i32
        || deployment.is_some()
        || !pinned_version.is_empty()
        || r#override.is_some()
}

fn has_active_on_conflict_options(oco: Option<&OnConflictOptions>) -> bool {
    let Some(oco) = oco else {
        return false;
    };
    let OnConflictOptions {
        attach_request_id,
        attach_completion_callbacks,
        attach_links,
    } = oco;
    *attach_request_id || *attach_completion_callbacks || *attach_links
}

fn has_active_time_skipping(cfg: Option<&TimeSkippingConfig>) -> bool {
    let Some(cfg) = cfg else {
        return false;
    };
    let TimeSkippingConfig {
        enabled,
        fast_forward_config,
        disable_propagation,
        max_session_skip_count,
    } = cfg;
    let _ = (disable_propagation, max_session_skip_count);
    *enabled || fast_forward_config.is_some()
}

fn requests_versioned_deployment_routing(opts: Option<&WorkerDeploymentOptions>) -> bool {
    let Some(opts) = opts else {
        return false;
    };
    let WorkerDeploymentOptions {
        deployment_name,
        build_id,
        worker_versioning_mode,
    } = opts;
    implemented!(deployment_name, build_id);
    *worker_versioning_mode == WorkerVersioningMode::Versioned as i32
}

pub(crate) fn check_start_workflow_request(
    req: &ws::StartWorkflowExecutionRequest,
) -> Result<(), Status> {
    let ws::StartWorkflowExecutionRequest {
        namespace,
        workflow_id,
        workflow_type,
        task_queue,
        input,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        identity,
        request_id,
        workflow_id_reuse_policy,
        workflow_id_conflict_policy,
        retry_policy,
        cron_schedule,
        memo,
        search_attributes,
        header,
        request_eager_execution,
        continued_failure,
        last_completion_result,
        workflow_start_delay,
        completion_callbacks,
        user_metadata,
        links,
        versioning_override,
        on_conflict_options,
        priority,
        eager_worker_deployment_options,
        time_skipping_config,
        propagated_nexus_serialization_context,
        time_skipping_state_propagation,
        eager_worker_control_task_queue,
        eager_worker_capabilities,
    } = req;

    implemented!(
        namespace,
        workflow_id,
        workflow_type,
        task_queue,
        input,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        identity,
        request_id,
        workflow_id_reuse_policy,
        workflow_id_conflict_policy,
        retry_policy,
        cron_schedule,
        memo,
        search_attributes,
        header,
        request_eager_execution,
        continued_failure,
        last_completion_result,
        workflow_start_delay,
        user_metadata,
        priority,
    );
    ignore_safe!(
        links => "optional trace/nexus links metadata",
        eager_worker_deployment_options => "eager start hint; checked if versioned",
        propagated_nexus_serialization_context => "optional header context metadata",
        time_skipping_state_propagation => "default enum 0 when time skipping off",
        eager_worker_control_task_queue => "optional internal worker-control queue hint",
        eager_worker_capabilities => "optional eager poller capability hint",
    );

    if !completion_callbacks.is_empty() {
        return Err(Status::invalid_argument(
            "StartWorkflowExecution.completion_callbacks (Nexus completion callbacks) are not supported on this cluster.",
        ));
    }
    if has_active_versioning_override(versioning_override.as_ref()) {
        return Err(Status::invalid_argument(
            "StartWorkflowExecution.versioning_override (Worker Deployment routing) is not supported on this cluster.",
        ));
    }
    if has_active_on_conflict_options(on_conflict_options.as_ref()) {
        return Err(Status::invalid_argument(
            "StartWorkflowExecution.on_conflict_options attachment is not supported on this cluster.",
        ));
    }
    if has_active_time_skipping(time_skipping_config.as_ref()) {
        return Err(Status::invalid_argument(
            "StartWorkflowExecution.time_skipping_config is not supported on production clusters.",
        ));
    }
    if requests_versioned_deployment_routing(eager_worker_deployment_options.as_ref()) {
        return Err(Status::invalid_argument(
            "WorkerDeploymentOptions with VERSIONED mode is not supported on this cluster.",
        ));
    }
    Ok(())
}

pub(crate) fn check_new_workflow_execution_info(
    info: &NewWorkflowExecutionInfo,
) -> Result<(), Status> {
    let NewWorkflowExecutionInfo {
        workflow_id,
        workflow_type,
        task_queue,
        input,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        workflow_id_reuse_policy,
        retry_policy,
        cron_schedule,
        memo,
        search_attributes,
        header,
        user_metadata,
        versioning_override,
        priority,
    } = info;

    implemented!(
        workflow_id,
        workflow_type,
        task_queue,
        input,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        workflow_id_reuse_policy,
        retry_policy,
        cron_schedule,
        memo,
        search_attributes,
        header,
        user_metadata,
        priority,
    );

    if has_active_versioning_override(versioning_override.as_ref()) {
        return Err(Status::invalid_argument(
            "NewWorkflowExecutionInfo.versioning_override (Worker Deployment routing) is not supported on this cluster.",
        ));
    }
    Ok(())
}

pub(crate) fn check_signal_with_start_request(
    req: &ws::SignalWithStartWorkflowExecutionRequest,
) -> Result<(), Status> {
    let ws::SignalWithStartWorkflowExecutionRequest {
        namespace,
        workflow_id,
        workflow_type,
        task_queue,
        input,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        identity,
        request_id,
        workflow_id_reuse_policy,
        workflow_id_conflict_policy,
        signal_name,
        signal_input,
        control,
        retry_policy,
        cron_schedule,
        memo,
        search_attributes,
        header,
        workflow_start_delay,
        user_metadata,
        links,
        versioning_override,
        priority,
        time_skipping_config,
    } = req;

    implemented!(
        namespace,
        workflow_id,
        workflow_type,
        task_queue,
        input,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        identity,
        request_id,
        workflow_id_reuse_policy,
        workflow_id_conflict_policy,
        signal_name,
        signal_input,
        control,
        retry_policy,
        cron_schedule,
        memo,
        search_attributes,
        header,
        workflow_start_delay,
        user_metadata,
        priority,
    );
    ignore_safe!(
        links => "optional trace/nexus links metadata",
    );

    if has_active_versioning_override(versioning_override.as_ref()) {
        return Err(Status::invalid_argument(
            "SignalWithStartWorkflowExecution.versioning_override (Worker Deployment routing) is not supported on this cluster.",
        ));
    }
    if has_active_time_skipping(time_skipping_config.as_ref()) {
        return Err(Status::invalid_argument(
            "SignalWithStartWorkflowExecution.time_skipping_config is not supported on production clusters.",
        ));
    }
    Ok(())
}

pub(crate) fn check_signal_request(req: &ws::SignalWorkflowExecutionRequest) -> Result<(), Status> {
    let ws::SignalWorkflowExecutionRequest {
        namespace,
        workflow_execution,
        signal_name,
        input,
        identity,
        request_id,
        control,
        header,
        links,
    } = req;
    implemented!(
        namespace,
        workflow_execution,
        signal_name,
        input,
        identity,
        request_id,
        control,
        header,
    );
    ignore_safe!(links => "optional trace/nexus links metadata");
    Ok(())
}

pub(crate) fn check_update_request(req: &ws::UpdateWorkflowExecutionRequest) -> Result<(), Status> {
    let ws::UpdateWorkflowExecutionRequest {
        namespace,
        workflow_execution,
        first_execution_run_id,
        wait_policy,
        request,
    } = req;
    implemented!(
        namespace,
        workflow_execution,
        first_execution_run_id,
        wait_policy,
        request,
    );
    Ok(())
}

pub(crate) fn check_multi_operation_request(
    req: &ws::ExecuteMultiOperationRequest,
) -> Result<(), Status> {
    let ws::ExecuteMultiOperationRequest {
        namespace,
        operations,
        resource_id,
    } = req;
    implemented!(namespace, operations);
    ignore_safe!(resource_id => "optional server routing hint");
    for op in operations {
        let execute_multi_operation_request::Operation { operation } = op;
        match operation {
            Some(execute_multi_operation_request::operation::Operation::StartWorkflow(start)) => {
                check_start_workflow_request(start)?;
            }
            Some(execute_multi_operation_request::operation::Operation::UpdateWorkflow(upd)) => {
                check_update_request(upd)?;
            }
            None => {}
        }
    }
    Ok(())
}

pub(crate) fn check_poll_wft_request(req: &ws::PollWorkflowTaskQueueRequest) -> Result<(), Status> {
    let ws::PollWorkflowTaskQueueRequest {
        namespace,
        task_queue,
        poller_group_id,
        identity,
        worker_instance_key,
        worker_control_task_queue,
        capabilities,
        binary_checksum,
        worker_version_capabilities,
        deployment_options,
        poller_pool_info,
        session_options,
    } = req;

    implemented!(
        namespace,
        task_queue,
        identity,
        worker_instance_key,
        binary_checksum,
        worker_version_capabilities,
        deployment_options,
    );
    ignore_safe!(
        poller_group_id => "optional SDK autoscaler poller group telemetry",
        worker_control_task_queue => "optional worker notification queue hint",
        capabilities => "worker poller capabilities hint",
        poller_pool_info => "SDK poller autoscaling telemetry",
        session_options => "optional session poller metadata",
    );

    if requests_versioned_deployment_routing(deployment_options.as_ref()) {
        return Err(Status::invalid_argument(
            "WorkerDeploymentOptions with VERSIONED mode requires deployment_based_versioning; set use_worker_versioning=false.",
        ));
    }
    Ok(())
}

pub(crate) fn check_poll_activity_request(
    req: &ws::PollActivityTaskQueueRequest,
) -> Result<(), Status> {
    let ws::PollActivityTaskQueueRequest {
        namespace,
        task_queue,
        poller_group_id,
        identity,
        worker_instance_key,
        worker_control_task_queue,
        task_queue_metadata,
        worker_version_capabilities,
        deployment_options,
        poller_pool_info,
        session_options,
    } = req;

    implemented!(
        namespace,
        task_queue,
        identity,
        worker_instance_key,
        worker_version_capabilities,
        deployment_options,
    );
    ignore_safe!(
        poller_group_id => "optional SDK autoscaler poller group telemetry",
        worker_control_task_queue => "optional worker notification queue hint",
        task_queue_metadata => "optional client-side rate-limit hint",
        poller_pool_info => "SDK poller autoscaling telemetry",
        session_options => "optional session poller metadata",
    );

    if requests_versioned_deployment_routing(deployment_options.as_ref()) {
        return Err(Status::invalid_argument(
            "WorkerDeploymentOptions with VERSIONED mode requires deployment_based_versioning; set use_worker_versioning=false.",
        ));
    }
    Ok(())
}

fn audit_command_fields(cmd: &Command) {
    let Command {
        command_type,
        user_metadata,
        event_group_markers,
        attributes,
    } = cmd;
    implemented!(command_type, user_metadata, event_group_markers);

    let Some(attrs) = attributes else {
        return;
    };
    match attrs {
        CmdAttrs::ScheduleActivityTaskCommandAttributes(a) => {
            let cmd_pb::ScheduleActivityTaskCommandAttributes {
                activity_id,
                activity_type,
                task_queue,
                header,
                input,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
                retry_policy,
                request_eager_execution,
                use_workflow_build_id,
                priority,
                session_options,
            } = a;
            implemented!(
                activity_id,
                activity_type,
                task_queue,
                header,
                input,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
                retry_policy,
                request_eager_execution,
                use_workflow_build_id,
                priority,
            );
            ignore_safe!(session_options => "optional SDK session metadata");
        }
        CmdAttrs::RequestCancelActivityTaskCommandAttributes(a) => {
            let cmd_pb::RequestCancelActivityTaskCommandAttributes { scheduled_event_id } = a;
            implemented!(scheduled_event_id);
        }
        CmdAttrs::StartTimerCommandAttributes(a) => {
            let cmd_pb::StartTimerCommandAttributes {
                timer_id,
                start_to_fire_timeout,
            } = a;
            implemented!(timer_id, start_to_fire_timeout);
        }
        CmdAttrs::CompleteWorkflowExecutionCommandAttributes(a) => {
            let cmd_pb::CompleteWorkflowExecutionCommandAttributes { result } = a;
            implemented!(result);
        }
        CmdAttrs::FailWorkflowExecutionCommandAttributes(a) => {
            let cmd_pb::FailWorkflowExecutionCommandAttributes { failure } = a;
            implemented!(failure);
        }
        CmdAttrs::CancelTimerCommandAttributes(a) => {
            let cmd_pb::CancelTimerCommandAttributes { timer_id } = a;
            implemented!(timer_id);
        }
        CmdAttrs::CancelWorkflowExecutionCommandAttributes(a) => {
            let cmd_pb::CancelWorkflowExecutionCommandAttributes { details } = a;
            implemented!(details);
        }
        CmdAttrs::RequestCancelExternalWorkflowExecutionCommandAttributes(a) => {
            let cmd_pb::RequestCancelExternalWorkflowExecutionCommandAttributes {
                namespace,
                workflow_id,
                run_id,
                control,
                child_workflow_only,
                reason,
            } = a;
            implemented!(
                namespace,
                workflow_id,
                run_id,
                control,
                child_workflow_only,
                reason,
            );
        }
        CmdAttrs::RecordMarkerCommandAttributes(a) => {
            let cmd_pb::RecordMarkerCommandAttributes {
                marker_name,
                details,
                header,
                failure,
            } = a;
            implemented!(marker_name, details, header, failure);
        }
        CmdAttrs::ContinueAsNewWorkflowExecutionCommandAttributes(a) => {
            let cmd_pb::ContinueAsNewWorkflowExecutionCommandAttributes {
                workflow_type,
                task_queue,
                input,
                workflow_run_timeout,
                workflow_task_timeout,
                backoff_start_interval,
                retry_policy,
                initiator,
                failure,
                last_completion_result,
                cron_schedule,
                header,
                memo,
                search_attributes,
                inherit_build_id,
                initial_versioning_behavior,
            } = a;
            implemented!(
                workflow_type,
                task_queue,
                input,
                workflow_run_timeout,
                workflow_task_timeout,
                backoff_start_interval,
                retry_policy,
                initiator,
                failure,
                last_completion_result,
                cron_schedule,
                header,
                memo,
                search_attributes,
            );
            ignore_safe!(
                inherit_build_id => "unversioned build_id hint",
                initial_versioning_behavior => "default enum 0 when deployment routing off",
            );
        }
        CmdAttrs::StartChildWorkflowExecutionCommandAttributes(a) => {
            let cmd_pb::StartChildWorkflowExecutionCommandAttributes {
                namespace,
                workflow_id,
                workflow_type,
                task_queue,
                input,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                parent_close_policy,
                control,
                workflow_id_reuse_policy,
                retry_policy,
                cron_schedule,
                header,
                memo,
                search_attributes,
                inherit_build_id,
                priority,
                versioning_override,
            } = a;
            implemented!(
                namespace,
                workflow_id,
                workflow_type,
                task_queue,
                input,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                parent_close_policy,
                control,
                workflow_id_reuse_policy,
                retry_policy,
                cron_schedule,
                header,
                memo,
                search_attributes,
                priority,
            );
            ignore_safe!(
                inherit_build_id => "unversioned build_id hint",
                versioning_override => "validated in shard WFT command pipeline",
            );
        }
        CmdAttrs::SignalExternalWorkflowExecutionCommandAttributes(a) => {
            let cmd_pb::SignalExternalWorkflowExecutionCommandAttributes {
                namespace,
                execution,
                signal_name,
                input,
                control,
                child_workflow_only,
                header,
            } = a;
            implemented!(
                namespace,
                execution,
                signal_name,
                input,
                control,
                child_workflow_only,
                header,
            );
        }
        CmdAttrs::UpsertWorkflowSearchAttributesCommandAttributes(a) => {
            let cmd_pb::UpsertWorkflowSearchAttributesCommandAttributes { search_attributes } = a;
            implemented!(search_attributes);
        }
        CmdAttrs::ModifyWorkflowPropertiesCommandAttributes(a) => {
            let cmd_pb::ModifyWorkflowPropertiesCommandAttributes { upserted_memo } = a;
            implemented!(upserted_memo);
        }
        CmdAttrs::ProtocolMessageCommandAttributes(a) => {
            let cmd_pb::ProtocolMessageCommandAttributes { message_id } = a;
            implemented!(message_id);
        }
        CmdAttrs::ScheduleNexusOperationCommandAttributes(a) => {
            let cmd_pb::ScheduleNexusOperationCommandAttributes {
                endpoint,
                service,
                operation,
                input,
                schedule_to_close_timeout,
                nexus_header,
                schedule_to_start_timeout,
                start_to_close_timeout,
            } = a;
            implemented!(
                endpoint,
                service,
                operation,
                input,
                schedule_to_close_timeout,
                nexus_header,
                schedule_to_start_timeout,
                start_to_close_timeout,
            );
        }
        CmdAttrs::RequestCancelNexusOperationCommandAttributes(a) => {
            let cmd_pb::RequestCancelNexusOperationCommandAttributes { scheduled_event_id } = a;
            implemented!(scheduled_event_id);
        }
    }
}

pub(crate) fn check_respond_wft_completed_request(
    req: &ws::RespondWorkflowTaskCompletedRequest,
) -> Result<(), Status> {
    let ws::RespondWorkflowTaskCompletedRequest {
        task_token,
        commands,
        identity,
        sticky_attributes,
        return_new_workflow_task,
        force_create_new_workflow_task,
        binary_checksum,
        query_results,
        namespace,
        resource_id,
        worker_version_stamp,
        messages,
        sdk_metadata,
        metering_metadata,
        capabilities,
        deployment,
        versioning_behavior,
        deployment_options,
        worker_instance_key,
        worker_control_task_queue,
        page_number,
        intermediate_page,
        notification_triggered_heartbeat,
    } = req;

    implemented!(
        task_token,
        commands,
        identity,
        sticky_attributes,
        return_new_workflow_task,
        force_create_new_workflow_task,
        binary_checksum,
        query_results,
        namespace,
        worker_version_stamp,
        messages,
        sdk_metadata,
        metering_metadata,
        deployment,
        deployment_options,
    );
    ignore_safe!(
        resource_id => "optional server routing hint",
        capabilities => "worker task completion capabilities hint",
        versioning_behavior => "default UNSPECIFIED unless deployment routing active",
        worker_instance_key => "worker registry telemetry key",
        worker_control_task_queue => "worker notification queue hint",
        page_number => "0/1 on single-shot WFT completion",
        notification_triggered_heartbeat => "telemetry boolean on WFT heartbeat",
    );

    if *intermediate_page {
        return Err(Status::unimplemented(
            "Chunked RespondWorkflowTaskCompleted (intermediate_page=true) is not supported.",
        ));
    }
    if requests_versioned_deployment_routing(deployment_options.as_ref()) {
        return Err(Status::invalid_argument(
            "WorkerDeploymentOptions with VERSIONED mode requires deployment_based_versioning; set use_worker_versioning=false.",
        ));
    }
    for cmd in commands {
        audit_command_fields(cmd);
    }
    Ok(())
}

pub(crate) fn check_respond_wft_failed_request(
    req: &ws::RespondWorkflowTaskFailedRequest,
) -> Result<(), Status> {
    let ws::RespondWorkflowTaskFailedRequest {
        task_token,
        cause,
        failure,
        identity,
        binary_checksum,
        namespace,
        resource_id,
        messages,
        worker_version,
        deployment,
        deployment_options,
    } = req;
    implemented!(
        task_token,
        cause,
        failure,
        identity,
        binary_checksum,
        namespace,
        messages,
        worker_version,
        deployment,
        deployment_options,
    );
    ignore_safe!(resource_id => "optional server routing hint");
    Ok(())
}

pub(crate) fn check_respond_activity_completed_request(
    req: &ws::RespondActivityTaskCompletedRequest,
) -> Result<(), Status> {
    let ws::RespondActivityTaskCompletedRequest {
        task_token,
        result,
        identity,
        namespace,
        resource_id,
        worker_version,
        deployment,
        deployment_options,
    } = req;
    implemented!(
        task_token,
        result,
        identity,
        namespace,
        worker_version,
        deployment,
        deployment_options,
    );
    ignore_safe!(resource_id => "optional server routing hint");
    Ok(())
}

pub(crate) fn check_respond_activity_failed_request(
    req: &ws::RespondActivityTaskFailedRequest,
) -> Result<(), Status> {
    let ws::RespondActivityTaskFailedRequest {
        task_token,
        failure,
        identity,
        namespace,
        resource_id,
        last_heartbeat_details,
        worker_version,
        deployment,
        deployment_options,
        cause,
    } = req;
    implemented!(
        task_token,
        failure,
        identity,
        namespace,
        last_heartbeat_details,
        worker_version,
        deployment,
        deployment_options,
    );
    ignore_safe!(
        resource_id => "optional server routing hint",
        cause => "optional SDK activity failure cause metadata",
    );
    Ok(())
}

pub(crate) fn check_respond_activity_canceled_request(
    req: &ws::RespondActivityTaskCanceledRequest,
) -> Result<(), Status> {
    let ws::RespondActivityTaskCanceledRequest {
        task_token,
        details,
        identity,
        namespace,
        resource_id,
        worker_version,
        deployment,
        deployment_options,
    } = req;
    implemented!(
        task_token,
        details,
        identity,
        namespace,
        worker_version,
        deployment,
        deployment_options,
    );
    ignore_safe!(resource_id => "optional server routing hint");
    Ok(())
}

pub(crate) fn check_record_activity_heartbeat_request(
    req: &ws::RecordActivityTaskHeartbeatRequest,
) -> Result<(), Status> {
    let ws::RecordActivityTaskHeartbeatRequest {
        task_token,
        details,
        identity,
        namespace,
        resource_id,
    } = req;
    implemented!(task_token, details, identity, namespace);
    ignore_safe!(resource_id => "optional server routing hint");
    Ok(())
}

pub(crate) fn check_query_workflow_request(req: &ws::QueryWorkflowRequest) -> Result<(), Status> {
    let ws::QueryWorkflowRequest {
        namespace,
        execution,
        query,
        query_reject_condition,
    } = req;
    implemented!(namespace, execution, query, query_reject_condition);
    Ok(())
}

pub(crate) fn check_reset_workflow_request(
    req: &ws::ResetWorkflowExecutionRequest,
) -> Result<(), Status> {
    let ws::ResetWorkflowExecutionRequest {
        namespace,
        workflow_execution,
        reason,
        workflow_task_finish_event_id,
        request_id,
        reset_reapply_type,
        reset_reapply_exclude_types,
        post_reset_operations,
        identity,
    } = req;
    implemented!(
        namespace,
        workflow_execution,
        reason,
        workflow_task_finish_event_id,
        request_id,
        reset_reapply_type,
        reset_reapply_exclude_types,
        post_reset_operations,
        identity,
    );
    Ok(())
}

pub(crate) fn check_terminate_workflow_request(
    req: &ws::TerminateWorkflowExecutionRequest,
) -> Result<(), Status> {
    let ws::TerminateWorkflowExecutionRequest {
        namespace,
        workflow_execution,
        reason,
        details,
        identity,
        first_execution_run_id,
        links,
    } = req;
    implemented!(
        namespace,
        workflow_execution,
        reason,
        details,
        identity,
        first_execution_run_id,
    );
    ignore_safe!(links => "optional trace/nexus links metadata");
    Ok(())
}

pub(crate) fn check_request_cancel_workflow_request(
    req: &ws::RequestCancelWorkflowExecutionRequest,
) -> Result<(), Status> {
    let ws::RequestCancelWorkflowExecutionRequest {
        namespace,
        workflow_execution,
        identity,
        request_id,
        first_execution_run_id,
        reason,
        links,
    } = req;
    implemented!(
        namespace,
        workflow_execution,
        identity,
        request_id,
        first_execution_run_id,
        reason,
    );
    ignore_safe!(links => "optional trace/nexus links metadata");
    Ok(())
}

fn audit_worker_slots_info(slots: &worker_pb::WorkerSlotsInfo) {
    let worker_pb::WorkerSlotsInfo {
        current_available_slots,
        current_used_slots,
        slot_supplier_kind,
        total_processed_tasks,
        total_failed_tasks,
        last_interval_processed_tasks,
        last_interval_failure_tasks,
    } = slots;
    implemented!(
        current_available_slots,
        current_used_slots,
        slot_supplier_kind,
        total_processed_tasks,
        total_failed_tasks,
        last_interval_processed_tasks,
        last_interval_failure_tasks,
    );
}

fn audit_worker_poller_info(poller: &worker_pb::WorkerPollerInfo) {
    let worker_pb::WorkerPollerInfo {
        current_pollers,
        last_successful_poll_time,
        is_autoscaling,
        target_pollers,
    } = poller;
    implemented!(
        current_pollers,
        last_successful_poll_time,
        is_autoscaling,
        target_pollers,
    );
}

pub(crate) fn audit_worker_heartbeat(hb: &worker_pb::WorkerHeartbeat) {
    let worker_pb::WorkerHeartbeat {
        worker_instance_key,
        worker_identity,
        host_info,
        task_queue,
        deployment_version,
        sdk_name,
        sdk_version,
        status,
        start_time,
        heartbeat_time,
        elapsed_since_last_heartbeat,
        workflow_task_slots_info,
        activity_task_slots_info,
        nexus_task_slots_info,
        local_activity_slots_info,
        workflow_poller_info,
        workflow_sticky_poller_info,
        activity_poller_info,
        nexus_poller_info,
        total_sticky_cache_hit,
        total_sticky_cache_miss,
        current_sticky_cache_size,
        plugins,
        drivers,
        environment,
        session_options,
    } = hb;

    implemented!(
        worker_instance_key,
        worker_identity,
        host_info,
        task_queue,
        deployment_version,
        sdk_name,
        sdk_version,
        status,
        start_time,
        heartbeat_time,
        elapsed_since_last_heartbeat,
        workflow_task_slots_info,
        activity_task_slots_info,
        nexus_task_slots_info,
        local_activity_slots_info,
        workflow_poller_info,
        workflow_sticky_poller_info,
        activity_poller_info,
        nexus_poller_info,
        total_sticky_cache_hit,
        total_sticky_cache_miss,
        current_sticky_cache_size,
        plugins,
        drivers,
        environment,
    );
    ignore_safe!(
        session_options => "preserved verbatim in WorkerHeartbeat; multi-session drain unset when unused",
    );

    if let Some(hi) = host_info {
        let worker_pb::WorkerHostInfo {
            host_name,
            worker_grouping_key,
            process_id,
            current_host_cpu_usage,
            current_host_mem_usage,
        } = hi;
        implemented!(
            host_name,
            worker_grouping_key,
            process_id,
            current_host_cpu_usage,
            current_host_mem_usage,
        );
    }
    for slots in [
        workflow_task_slots_info.as_ref(),
        activity_task_slots_info.as_ref(),
        nexus_task_slots_info.as_ref(),
        local_activity_slots_info.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        audit_worker_slots_info(slots);
    }
    for poller in [
        workflow_poller_info.as_ref(),
        workflow_sticky_poller_info.as_ref(),
        activity_poller_info.as_ref(),
        nexus_poller_info.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        audit_worker_poller_info(poller);
    }
    for p in plugins {
        let worker_pb::PluginInfo { name, version } = p;
        implemented!(name, version);
    }
    for d in drivers {
        let worker_pb::StorageDriverInfo { r#type } = d;
        implemented!(r#type);
    }
    if let Some(env) = environment {
        let worker_pb::EnvironmentInfo {
            runtimes,
            hosting_environments,
            platform,
        } = env;
        implemented!(runtimes, hosting_environments, platform);
    }
}

pub(crate) fn check_record_worker_heartbeat_request(
    req: &ws::RecordWorkerHeartbeatRequest,
) -> Result<(), Status> {
    let ws::RecordWorkerHeartbeatRequest {
        namespace,
        identity,
        worker_heartbeat,
        resource_id,
    } = req;
    implemented!(namespace, identity, worker_heartbeat);
    ignore_safe!(resource_id => "worker grouping routing hint");
    for hb in worker_heartbeat {
        audit_worker_heartbeat(hb);
    }
    Ok(())
}

pub(crate) fn check_shutdown_worker_request(
    req: &ws::ShutdownWorkerRequest,
) -> Result<(), Status> {
    let ws::ShutdownWorkerRequest {
        namespace,
        sticky_task_queue,
        identity,
        reason,
        worker_heartbeat,
        worker_instance_key,
        task_queue,
        task_queue_types,
    } = req;
    implemented!(
        namespace,
        sticky_task_queue,
        identity,
        worker_heartbeat,
        worker_instance_key,
        task_queue,
    );
    ignore_safe!(
        reason => "human-readable worker shutdown reason",
        task_queue_types => "poller cancellation task queue type hints",
    );
    if let Some(hb) = worker_heartbeat {
        audit_worker_heartbeat(hb);
    }
    Ok(())
}

pub(crate) fn check_pause_workflow_request(
    req: &ws::PauseWorkflowExecutionRequest,
) -> Result<(), Status> {
    let ws::PauseWorkflowExecutionRequest {
        namespace,
        workflow_id,
        run_id,
        identity,
        reason,
        request_id,
    } = req;
    implemented!(
        namespace,
        workflow_id,
        run_id,
        identity,
        reason,
        request_id,
    );
    Ok(())
}

pub(crate) fn check_unpause_workflow_request(
    req: &ws::UnpauseWorkflowExecutionRequest,
) -> Result<(), Status> {
    let ws::UnpauseWorkflowExecutionRequest {
        namespace,
        workflow_id,
        run_id,
        identity,
        reason,
        request_id,
    } = req;
    implemented!(
        namespace,
        workflow_id,
        run_id,
        identity,
        reason,
        request_id,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flux_proto::temporal::api::common::v1::Callback;
    use prost::Message as _;
    use prost_types::FileDescriptorSet;
    use std::collections::{BTreeMap, BTreeSet};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RpcDisposition {
        Implemented,
        UnimplementedExplicit,
    }

    const WORKFLOW_SERVICE_RPC_LEDGER: &[(&str, RpcDisposition)] = &[
        ("CountActivityExecutions", RpcDisposition::Implemented),
        ("CountNexusOperationExecutions", RpcDisposition::UnimplementedExplicit),
        ("CountSchedules", RpcDisposition::Implemented),
        ("CountWorkers", RpcDisposition::Implemented),
        ("CountWorkflowExecutions", RpcDisposition::Implemented),
        ("CreateSchedule", RpcDisposition::Implemented),
        ("CreateWorkerDeployment", RpcDisposition::UnimplementedExplicit),
        ("CreateWorkerDeploymentVersion", RpcDisposition::UnimplementedExplicit),
        ("CreateWorkflowRule", RpcDisposition::UnimplementedExplicit),
        ("DeleteActivityExecution", RpcDisposition::Implemented),
        ("DeleteNexusOperationExecution", RpcDisposition::UnimplementedExplicit),
        ("DeleteSchedule", RpcDisposition::Implemented),
        ("DeleteWorkerDeployment", RpcDisposition::UnimplementedExplicit),
        ("DeleteWorkerDeploymentVersion", RpcDisposition::UnimplementedExplicit),
        ("DeleteWorkflowExecution", RpcDisposition::Implemented),
        ("DeleteWorkflowRule", RpcDisposition::UnimplementedExplicit),
        ("DeprecateNamespace", RpcDisposition::UnimplementedExplicit),
        ("DescribeActivityExecution", RpcDisposition::Implemented),
        ("DescribeBatchOperation", RpcDisposition::Implemented),
        ("DescribeDeployment", RpcDisposition::UnimplementedExplicit),
        ("DescribeNamespace", RpcDisposition::Implemented),
        ("DescribeNexusOperationExecution", RpcDisposition::UnimplementedExplicit),
        ("DescribeSchedule", RpcDisposition::Implemented),
        ("DescribeTaskQueue", RpcDisposition::Implemented),
        ("DescribeWorker", RpcDisposition::Implemented),
        ("DescribeWorkerDeployment", RpcDisposition::Implemented),
        ("DescribeWorkerDeploymentVersion", RpcDisposition::UnimplementedExplicit),
        ("DescribeWorkflowExecution", RpcDisposition::Implemented),
        ("DescribeWorkflowRule", RpcDisposition::UnimplementedExplicit),
        ("ExecuteMultiOperation", RpcDisposition::Implemented),
        ("FetchWorkerConfig", RpcDisposition::UnimplementedExplicit),
        ("GetClusterInfo", RpcDisposition::Implemented),
        ("GetCurrentDeployment", RpcDisposition::UnimplementedExplicit),
        ("GetDeploymentReachability", RpcDisposition::UnimplementedExplicit),
        ("GetSearchAttributes", RpcDisposition::Implemented),
        ("GetSystemInfo", RpcDisposition::Implemented),
        ("GetWorkerBuildIdCompatibility", RpcDisposition::Implemented),
        ("GetWorkerTaskReachability", RpcDisposition::UnimplementedExplicit),
        ("GetWorkerVersioningRules", RpcDisposition::Implemented),
        ("GetWorkflowExecutionHistory", RpcDisposition::Implemented),
        ("GetWorkflowExecutionHistoryReverse", RpcDisposition::Implemented),
        ("ListActivityExecutions", RpcDisposition::Implemented),
        ("ListArchivedWorkflowExecutions", RpcDisposition::Implemented),
        ("ListBatchOperations", RpcDisposition::Implemented),
        ("ListClosedWorkflowExecutions", RpcDisposition::Implemented),
        ("ListDeployments", RpcDisposition::UnimplementedExplicit),
        ("ListNamespaces", RpcDisposition::Implemented),
        ("ListNexusOperationExecutions", RpcDisposition::UnimplementedExplicit),
        ("ListOpenWorkflowExecutions", RpcDisposition::Implemented),
        ("ListScheduleMatchingTimes", RpcDisposition::Implemented),
        ("ListSchedules", RpcDisposition::Implemented),
        ("ListTaskQueuePartitions", RpcDisposition::Implemented),
        ("ListWorkerDeployments", RpcDisposition::Implemented),
        ("ListWorkers", RpcDisposition::Implemented),
        ("ListWorkflowExecutions", RpcDisposition::Implemented),
        ("ListWorkflowRules", RpcDisposition::UnimplementedExplicit),
        ("PatchSchedule", RpcDisposition::Implemented),
        ("PauseActivity", RpcDisposition::Implemented),
        ("PauseActivityExecution", RpcDisposition::Implemented),
        ("PauseWorkflowExecution", RpcDisposition::Implemented),
        ("PollActivityExecution", RpcDisposition::Implemented),
        ("PollActivityTaskQueue", RpcDisposition::Implemented),
        ("PollNexusOperationExecution", RpcDisposition::UnimplementedExplicit),
        ("PollNexusTaskQueue", RpcDisposition::UnimplementedExplicit),
        ("PollWorkflowExecutionTimeSkipping", RpcDisposition::UnimplementedExplicit),
        ("PollWorkflowExecutionUpdate", RpcDisposition::Implemented),
        ("PollWorkflowTaskQueue", RpcDisposition::Implemented),
        ("QueryWorkflow", RpcDisposition::Implemented),
        ("RecordActivityTaskHeartbeat", RpcDisposition::Implemented),
        ("RecordActivityTaskHeartbeatById", RpcDisposition::Implemented),
        ("RecordWorkerHeartbeat", RpcDisposition::Implemented),
        ("RegisterNamespace", RpcDisposition::Implemented),
        ("RequestCancelActivityExecution", RpcDisposition::Implemented),
        ("RequestCancelNexusOperationExecution", RpcDisposition::UnimplementedExplicit),
        ("RequestCancelWorkflowExecution", RpcDisposition::Implemented),
        ("ResetActivity", RpcDisposition::Implemented),
        ("ResetActivityExecution", RpcDisposition::Implemented),
        ("ResetStickyTaskQueue", RpcDisposition::Implemented),
        ("ResetWorkflowExecution", RpcDisposition::Implemented),
        ("RespondActivityTaskCanceled", RpcDisposition::Implemented),
        ("RespondActivityTaskCanceledById", RpcDisposition::Implemented),
        ("RespondActivityTaskCompleted", RpcDisposition::Implemented),
        ("RespondActivityTaskCompletedById", RpcDisposition::Implemented),
        ("RespondActivityTaskFailed", RpcDisposition::Implemented),
        ("RespondActivityTaskFailedById", RpcDisposition::Implemented),
        ("RespondNexusTaskCompleted", RpcDisposition::UnimplementedExplicit),
        ("RespondNexusTaskFailed", RpcDisposition::UnimplementedExplicit),
        ("RespondQueryTaskCompleted", RpcDisposition::Implemented),
        ("RespondWorkflowTaskCompleted", RpcDisposition::Implemented),
        ("RespondWorkflowTaskFailed", RpcDisposition::Implemented),
        ("ScanWorkflowExecutions", RpcDisposition::Implemented),
        ("SetCurrentDeployment", RpcDisposition::UnimplementedExplicit),
        ("SetWorkerDeploymentCurrentVersion", RpcDisposition::UnimplementedExplicit),
        ("SetWorkerDeploymentManager", RpcDisposition::UnimplementedExplicit),
        ("SetWorkerDeploymentRampingVersion", RpcDisposition::UnimplementedExplicit),
        ("ShutdownWorker", RpcDisposition::Implemented),
        ("SignalWithStartWorkflowExecution", RpcDisposition::Implemented),
        ("SignalWorkflowExecution", RpcDisposition::Implemented),
        ("StartActivityExecution", RpcDisposition::Implemented),
        ("StartBatchOperation", RpcDisposition::Implemented),
        ("StartNexusOperationExecution", RpcDisposition::UnimplementedExplicit),
        ("StartWorkflowExecution", RpcDisposition::Implemented),
        ("StopBatchOperation", RpcDisposition::Implemented),
        ("TerminateActivityExecution", RpcDisposition::Implemented),
        ("TerminateNexusOperationExecution", RpcDisposition::UnimplementedExplicit),
        ("TerminateWorkflowExecution", RpcDisposition::Implemented),
        ("TriggerWorkflowRule", RpcDisposition::UnimplementedExplicit),
        ("UnpauseActivity", RpcDisposition::Implemented),
        ("UnpauseActivityExecution", RpcDisposition::Implemented),
        ("UnpauseWorkflowExecution", RpcDisposition::Implemented),
        ("UpdateActivityExecutionOptions", RpcDisposition::Implemented),
        ("UpdateActivityOptions", RpcDisposition::Implemented),
        ("UpdateNamespace", RpcDisposition::UnimplementedExplicit),
        ("UpdateSchedule", RpcDisposition::Implemented),
        ("UpdateTaskQueueConfig", RpcDisposition::UnimplementedExplicit),
        ("UpdateWorkerBuildIdCompatibility", RpcDisposition::UnimplementedExplicit),
        ("UpdateWorkerConfig", RpcDisposition::UnimplementedExplicit),
        ("UpdateWorkerDeploymentVersionComputeConfig", RpcDisposition::UnimplementedExplicit),
        ("UpdateWorkerDeploymentVersionMetadata", RpcDisposition::UnimplementedExplicit),
        ("UpdateWorkerVersioningRules", RpcDisposition::UnimplementedExplicit),
        ("UpdateWorkflowExecution", RpcDisposition::Implemented),
        ("UpdateWorkflowExecutionOptions", RpcDisposition::Implemented),
        ("ValidateWorkerDeploymentVersionComputeConfig", RpcDisposition::UnimplementedExplicit),
    ];

    const OPERATOR_SERVICE_RPC_LEDGER: &[(&str, RpcDisposition)] = &[
        ("AddOrUpdateRemoteCluster", RpcDisposition::UnimplementedExplicit),
        ("AddSearchAttributes", RpcDisposition::UnimplementedExplicit),
        ("CreateNexusEndpoint", RpcDisposition::UnimplementedExplicit),
        ("DeleteNamespace", RpcDisposition::UnimplementedExplicit),
        ("DeleteNexusEndpoint", RpcDisposition::UnimplementedExplicit),
        ("DescribeNamespaceRestore", RpcDisposition::UnimplementedExplicit),
        ("GetNexusEndpoint", RpcDisposition::UnimplementedExplicit),
        ("ListClusters", RpcDisposition::Implemented),
        ("ListNexusEndpoints", RpcDisposition::UnimplementedExplicit),
        ("ListSearchAttributes", RpcDisposition::Implemented),
        ("RemoveRemoteCluster", RpcDisposition::UnimplementedExplicit),
        ("RemoveSearchAttributes", RpcDisposition::UnimplementedExplicit),
        ("RestoreNamespace", RpcDisposition::UnimplementedExplicit),
        ("SoftDeleteNamespace", RpcDisposition::UnimplementedExplicit),
        ("UpdateNexusEndpoint", RpcDisposition::UnimplementedExplicit),
    ];

    const COMMAND_TYPE_LEDGER: &[(&str, i32)] = &[
        ("COMMAND_TYPE_UNSPECIFIED", 0),
        ("COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK", 1),
        ("COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK", 2),
        ("COMMAND_TYPE_START_TIMER", 3),
        ("COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION", 4),
        ("COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION", 5),
        ("COMMAND_TYPE_CANCEL_TIMER", 6),
        ("COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION", 7),
        ("COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION", 8),
        ("COMMAND_TYPE_RECORD_MARKER", 9),
        ("COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION", 10),
        ("COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION", 11),
        ("COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION", 12),
        ("COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES", 13),
        ("COMMAND_TYPE_PROTOCOL_MESSAGE", 14),
        ("COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES", 16),
        ("COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION", 17),
        ("COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION", 18),
    ];

    const CAPABILITIES_LEDGER: &[(&str, bool)] = &[
        ("signal_and_query_header", true),
        ("internal_error_differentiation", true),
        ("activity_failure_include_heartbeat", true),
        ("supports_schedules", true),
        ("encoded_failure_attributes", true),
        ("build_id_based_versioning", true),
        ("upsert_memo", true),
        ("eager_workflow_start", true),
        ("sdk_metadata", true),
        ("count_group_by_execution_status", true),
        ("nexus", false),
        ("server_scaled_deployments", false),
        ("server_scaled_provider_cloud_run", false),
    ];

    const NAMESPACE_CAPABILITIES_LEDGER: &[(&str, bool)] = &[
        ("eager_workflow_start", true),
        ("sync_update", true),
        ("async_update", true),
        ("worker_heartbeats", true),
        ("reported_problems_search_attribute", false),
        ("workflow_pause", true),
        ("standalone_activities", true),
        ("worker_poll_complete_on_shutdown", false),
        ("poller_autoscaling", false),
        ("worker_commands", false),
        ("standalone_nexus_operation", false),
        ("workflow_update_callbacks", false),
        ("poller_autoscaling_auto_enroll", false),
        ("workflow_task_completion_pagination", false),
        ("standalone_activity_start_delay", false),
        ("standalone_activity_batch_operations", false),
        ("standalone_activity_operator_commands", false),
        ("standalone_nexus_operation_batch_operations", false),
        ("standalone_nexus_operation_nexus_handler_callbacks", false),
    ];

    const NAMESPACE_LIMITS_LEDGER: &[&str] = &[
        "blob_size_limit_error",
        "memo_size_limit_error",
        "workflow_task_completion_size_limit_error",
    ];

    #[test]
    fn proto_compat_gate_descriptor_ledger_is_complete() {
        let fds = FileDescriptorSet::decode(flux_proto::FILE_DESCRIPTOR_SET)
            .expect("decode flux_proto::FILE_DESCRIPTOR_SET");

        let mut ws_methods = BTreeSet::new();
        let mut op_methods = BTreeSet::new();
        let mut cmd_enum_vals = BTreeMap::new();
        let mut cap_fields = BTreeSet::new();
        let mut ns_cap_fields = BTreeSet::new();
        let mut ns_limit_fields = BTreeSet::new();

        for file in &fds.file {
            let pkg = file.package.as_deref().unwrap_or("");
            if pkg == "temporal.api.workflowservice.v1" {
                for svc in &file.service {
                    if svc.name.as_deref() == Some("WorkflowService") {
                        for m in &svc.method {
                            if let Some(name) = &m.name {
                                ws_methods.insert(name.clone());
                            }
                        }
                    }
                }
                for msg in &file.message_type {
                    if msg.name.as_deref() == Some("GetSystemInfoResponse") {
                        for nested in &msg.nested_type {
                            if nested.name.as_deref() == Some("Capabilities") {
                                for f in &nested.field {
                                    if let Some(name) = &f.name {
                                        cap_fields.insert(name.clone());
                                    }
                                }
                            }
                        }
                    }
                }
            } else if pkg == "temporal.api.operatorservice.v1" {
                for svc in &file.service {
                    if svc.name.as_deref() == Some("OperatorService") {
                        for m in &svc.method {
                            if let Some(name) = &m.name {
                                op_methods.insert(name.clone());
                            }
                        }
                    }
                }
            } else if pkg == "temporal.api.enums.v1" {
                for en in &file.enum_type {
                    if en.name.as_deref() == Some("CommandType") {
                        for v in &en.value {
                            if let (Some(name), Some(num)) = (&v.name, v.number) {
                                cmd_enum_vals.insert(name.clone(), num);
                            }
                        }
                    }
                }
            } else if pkg == "temporal.api.namespace.v1" {
                for msg in &file.message_type {
                    if msg.name.as_deref() == Some("NamespaceInfo") {
                        for nested in &msg.nested_type {
                            if nested.name.as_deref() == Some("Capabilities") {
                                for f in &nested.field {
                                    if let Some(name) = &f.name {
                                        ns_cap_fields.insert(name.clone());
                                    }
                                }
                            } else if nested.name.as_deref() == Some("Limits") {
                                for f in &nested.field {
                                    if let Some(name) = &f.name {
                                        ns_limit_fields.insert(name.clone());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let ledger_ws: BTreeSet<String> = WORKFLOW_SERVICE_RPC_LEDGER
            .iter()
            .map(|(n, _)| (*n).to_string())
            .collect();
        let missing_ws: Vec<_> = ws_methods.difference(&ledger_ws).collect();
        let stale_ws: Vec<_> = ledger_ws.difference(&ws_methods).collect();
        assert!(
            missing_ws.is_empty() && stale_ws.is_empty(),
            "WorkflowService RPC ledger drift! Unclassified upstream RPCs: {missing_ws:?}, stale ledger entries: {stale_ws:?}"
        );

        let ledger_op: BTreeSet<String> = OPERATOR_SERVICE_RPC_LEDGER
            .iter()
            .map(|(n, _)| (*n).to_string())
            .collect();
        let missing_op: Vec<_> = op_methods.difference(&ledger_op).collect();
        let stale_op: Vec<_> = ledger_op.difference(&op_methods).collect();
        assert!(
            missing_op.is_empty() && stale_op.is_empty(),
            "OperatorService RPC ledger drift! Unclassified upstream RPCs: {missing_op:?}, stale ledger entries: {stale_op:?}"
        );

        let expected_cmd: BTreeMap<String, i32> = COMMAND_TYPE_LEDGER
            .iter()
            .map(|(n, v)| ((*n).to_string(), *v))
            .collect();
        assert_eq!(
            cmd_enum_vals, expected_cmd,
            "CommandType enum ledger drift! Update COMMAND_TYPE_LEDGER and wft_lifecycle.rs."
        );

        let expected_caps: BTreeSet<String> = CAPABILITIES_LEDGER
            .iter()
            .map(|(n, _)| (*n).to_string())
            .collect();
        assert_eq!(
            cap_fields, expected_caps,
            "GetSystemInfoResponse.Capabilities proto fields changed! Update system_info_capabilities() and CAPABILITIES_LEDGER."
        );

        let live_caps = system_info_capabilities();
        assert!(!live_caps.nexus, "nexus capability must stay false while PollNexusTaskQueue is unimplemented");
        assert!(!live_caps.server_scaled_deployments);
        assert!(!live_caps.server_scaled_provider_cloud_run);

        let expected_ns_caps: BTreeSet<String> = NAMESPACE_CAPABILITIES_LEDGER
            .iter()
            .map(|(n, _)| (*n).to_string())
            .collect();
        assert_eq!(
            ns_cap_fields, expected_ns_caps,
            "NamespaceInfo.Capabilities proto fields changed! Update namespace_info_capabilities() and NAMESPACE_CAPABILITIES_LEDGER."
        );
        let live_ns_caps = namespace_info_capabilities();
        assert!(live_ns_caps.worker_heartbeats);
        assert!(live_ns_caps.workflow_pause);

        let expected_ns_limits: BTreeSet<String> = NAMESPACE_LIMITS_LEDGER
            .iter()
            .map(|n| (*n).to_string())
            .collect();
        assert_eq!(
            ns_limit_fields, expected_ns_limits,
            "NamespaceInfo.Limits proto fields changed! Update namespace_info_limits() and NAMESPACE_LIMITS_LEDGER."
        );
        let live_limits = namespace_info_limits(8 * 1024 * 1024);
        assert_eq!(live_limits.blob_size_limit_error, 8 * 1024 * 1024);
        assert_eq!(live_limits.memo_size_limit_error, 2 * 1024 * 1024);
        assert_eq!(live_limits.workflow_task_completion_size_limit_error, 0);
    }

    #[test]
    fn proto_compat_gate_accepts_benign_sdk_metadata_and_rejects_unbuilt_semantics() {
        // 1. Benign SDK defaults (unversioned deployment stamp, sdk_metadata, metering_metadata) pass!
        let poll_unversioned = ws::PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            identity: "worker-1".to_string(),
            deployment_options: Some(WorkerDeploymentOptions {
                deployment_name: "app".to_string(),
                build_id: "v1.2.3".to_string(),
                worker_versioning_mode: WorkerVersioningMode::Unversioned as i32,
            }),
            ..Default::default()
        };
        assert!(check_poll_wft_request(&poll_unversioned).is_ok());

        // 2. Versioned deployment routing is loudly rejected!
        let poll_versioned = ws::PollWorkflowTaskQueueRequest {
            deployment_options: Some(WorkerDeploymentOptions {
                deployment_name: "app".to_string(),
                build_id: "v1.2.3".to_string(),
                worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
            }),
            ..poll_unversioned
        };
        assert!(check_poll_wft_request(&poll_versioned).is_err());

        // 3. StartWorkflowExecution with Nexus completion_callbacks or active versioning_override fails loudly!
        let start_with_cb = ws::StartWorkflowExecutionRequest {
            completion_callbacks: vec![Callback::default()],
            ..Default::default()
        };
        assert!(check_start_workflow_request(&start_with_cb).is_err());

        let start_with_vo = ws::StartWorkflowExecutionRequest {
            versioning_override: Some(VersioningOverride {
                behavior: VersioningBehavior::Pinned as i32,
                pinned_version: "app.v1".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(check_start_workflow_request(&start_with_vo).is_err());

        // 4. Chunked WFT completion page fails loudly!
        let wft_chunked = ws::RespondWorkflowTaskCompletedRequest {
            intermediate_page: true,
            ..Default::default()
        };
        assert!(check_respond_wft_completed_request(&wft_chunked).is_err());

        // 5. Response-shape invariant fills nil sub-messages!
        let mut info = WorkflowExecutionInfo::default();
        ensure_workflow_execution_info_shape(&mut info);
        assert!(info.execution.is_some());
        assert!(info.r#type.is_some());
        assert!(info.start_time.is_some());
        assert!(info.memo.is_some());
        assert!(info.search_attributes.is_some());

        // 6. RecordWorkerHeartbeatRequest & ShutdownWorkerRequest exhaustive audit!
        let hb_req = ws::RecordWorkerHeartbeatRequest {
            namespace: "default".to_string(),
            identity: "sdk-worker-1".to_string(),
            worker_heartbeat: vec![worker_pb::WorkerHeartbeat {
                worker_instance_key: "wik-1".to_string(),
                task_queue: "tq-1".to_string(),
                ..Default::default()
            }],
            resource_id: "worker:grp-1".to_string(),
        };
        assert!(check_record_worker_heartbeat_request(&hb_req).is_ok());

        let shut_req = ws::ShutdownWorkerRequest {
            namespace: "default".to_string(),
            identity: "sdk-worker-1".to_string(),
            worker_heartbeat: hb_req.worker_heartbeat.into_iter().next(),
            worker_instance_key: "wik-1".to_string(),
            task_queue: "tq-1".to_string(),
            ..Default::default()
        };
        assert!(check_shutdown_worker_request(&shut_req).is_ok());
        assert!(namespace_info_capabilities().worker_heartbeats);
        assert!(namespace_info_capabilities().workflow_pause);

        // 7. PauseWorkflowExecutionRequest & UnpauseWorkflowExecutionRequest exhaustive audit!
        let pause_req = ws::PauseWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wf-pause-1".to_string(),
            run_id: String::new(),
            identity: "ops-cli".to_string(),
            reason: "maintenance".to_string(),
            request_id: "req-pause-1".to_string(),
        };
        assert!(check_pause_workflow_request(&pause_req).is_ok());
        let unpause_req = ws::UnpauseWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wf-pause-1".to_string(),
            run_id: String::new(),
            identity: "ops-cli".to_string(),
            reason: "resume".to_string(),
            request_id: "req-unpause-1".to_string(),
        };
        assert!(check_unpause_workflow_request(&unpause_req).is_ok());
    }
}
