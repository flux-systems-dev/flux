//! Official compiled `temporalio/api` protobuf re-exports (`flux-proto`), enum/type-URL constants,
//! compatibility extension traits, and generic `ProstWireCodec` for `tonic`.

use bytes::Buf;
use prost::Message;
use std::marker::PhantomData;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::Status;

// ============================================================================
// Re-exports from Official `flux-proto` (`temporal.api.*` & `flux.v1.*`)
// ============================================================================

pub use flux_proto::{
    flux, status_with_temporal_detail, temporal, DurationExt, PayloadsExt, ProtoAny, ProtoDuration,
    ProtoTimestamp, RetryPolicyExt, TimestampExt, FLUX_CAS_PREVIEW_V1_PREFIX,
    FLUX_MOD_PROPS_V1_PREFIX, MAX_PROTO_DURATION_MS,
};

pub use flux_proto::flux::v1::{
    ForkWorkflowExecutionRequest, ForkWorkflowExecutionResponse, PruneWorkflowBranchesRequest,
    PruneWorkflowBranchesResponse,
};

pub use flux_proto::temporal::api::command::v1::{
    command, CancelTimerCommandAttributes, CancelWorkflowExecutionCommandAttributes, Command,
    CompleteWorkflowExecutionCommandAttributes, ContinueAsNewWorkflowExecutionCommandAttributes,
    FailWorkflowExecutionCommandAttributes, ModifyWorkflowPropertiesCommandAttributes,
    ProtocolMessageCommandAttributes, RecordMarkerCommandAttributes,
    RequestCancelActivityTaskCommandAttributes,
    RequestCancelExternalWorkflowExecutionCommandAttributes,
    RequestCancelNexusOperationCommandAttributes, ScheduleActivityTaskCommandAttributes,
    ScheduleNexusOperationCommandAttributes, SignalExternalWorkflowExecutionCommandAttributes,
    StartChildWorkflowExecutionCommandAttributes, StartTimerCommandAttributes,
    UpsertWorkflowSearchAttributesCommandAttributes,
};

pub use flux_proto::temporal::api::common::v1::{
    payload, ActivityType, Header, Link, Memo, MeteringMetadata, Payload, Payloads, Priority,
    RetryPolicy,
    SearchAttributes, WorkerVersionCapabilities, WorkerVersionStamp, WorkflowExecution,
    WorkflowType,
};

pub use flux_proto::temporal::api::errordetails::v1::{
    multi_operation_execution_failure, CancellationAlreadyRequestedFailure,
    MultiOperationExecutionFailure, NamespaceAlreadyExistsFailure, NamespaceInvalidStateFailure,
    NamespaceNotActiveFailure, NamespaceNotFoundFailure, NamespaceUnavailableFailure,
    NotFoundFailure, PermissionDeniedFailure, QueryFailedFailure, ResourceExhaustedFailure,
    WorkflowExecutionAlreadyStartedFailure, WorkflowNotReadyFailure,
};

pub use flux_proto::temporal::api::failure::v1::{
    failure, ActivityFailureInfo, ApplicationFailureInfo, CanceledFailureInfo,
    ChildWorkflowExecutionFailureInfo, Failure, MultiOperationExecutionAborted,
    NexusHandlerFailureInfo, NexusOperationFailureInfo, ResetWorkflowFailureInfo,
    ServerFailureInfo, TerminatedFailureInfo, TimeoutFailureInfo,
};

pub use flux_proto::temporal::api::history::v1::{
    history_event, ActivityTaskCancelRequestedEventAttributes, ActivityTaskCanceledEventAttributes,
    ActivityTaskCompletedEventAttributes, ActivityTaskFailedEventAttributes,
    ActivityTaskScheduledEventAttributes, ActivityTaskStartedEventAttributes,
    ActivityTaskTimedOutEventAttributes, ChildWorkflowExecutionCanceledEventAttributes,
    ChildWorkflowExecutionCompletedEventAttributes, ChildWorkflowExecutionFailedEventAttributes,
    ChildWorkflowExecutionStartedEventAttributes, ChildWorkflowExecutionTerminatedEventAttributes,
    ChildWorkflowExecutionTimedOutEventAttributes,
    ExternalWorkflowExecutionCancelRequestedEventAttributes,
    ExternalWorkflowExecutionSignaledEventAttributes, History, HistoryEvent,
    MarkerRecordedEventAttributes, RequestCancelExternalWorkflowExecutionFailedEventAttributes,
    RequestCancelExternalWorkflowExecutionInitiatedEventAttributes,
    SignalExternalWorkflowExecutionFailedEventAttributes,
    SignalExternalWorkflowExecutionInitiatedEventAttributes,
    StartChildWorkflowExecutionFailedEventAttributes,
    StartChildWorkflowExecutionInitiatedEventAttributes, TimerCanceledEventAttributes,
    TimerFiredEventAttributes, TimerStartedEventAttributes,
    UpsertWorkflowSearchAttributesEventAttributes, WorkflowExecutionCancelRequestedEventAttributes,
    WorkflowExecutionCanceledEventAttributes, WorkflowExecutionCompletedEventAttributes,
    WorkflowExecutionContinuedAsNewEventAttributes, WorkflowExecutionFailedEventAttributes,
    WorkflowExecutionPausedEventAttributes, WorkflowExecutionSignaledEventAttributes,
    WorkflowExecutionStartedEventAttributes, WorkflowExecutionTerminatedEventAttributes,
    WorkflowExecutionTimedOutEventAttributes, WorkflowExecutionUnpausedEventAttributes,
    WorkflowExecutionUpdateAcceptedEventAttributes,
    WorkflowExecutionUpdateCompletedEventAttributes,
    WorkflowExecutionUpdateRejectedEventAttributes, WorkflowPropertiesModifiedEventAttributes,
    WorkflowTaskCompletedEventAttributes, WorkflowTaskFailedEventAttributes,
    WorkflowTaskScheduledEventAttributes, WorkflowTaskStartedEventAttributes,
    WorkflowTaskTimedOutEventAttributes,
};

pub use flux_proto::temporal::api::namespace::v1::{NamespaceConfig, NamespaceInfo};

pub use flux_proto::temporal::api::protocol::v1::{
    message::SequencingId as ProtocolSequencingId, Message as ProtocolMessage,
};

pub use flux_proto::temporal::api::query::v1::{QueryRejected, WorkflowQuery, WorkflowQueryResult};

pub use flux_proto::temporal::api::replication::v1::{
    ClusterReplicationConfig, NamespaceReplicationConfig,
};

pub use flux_proto::temporal::api::sdk::v1::{
    EventGroupMarker, UserMetadata, WorkflowTaskCompletedMetadata,
};

pub use flux_proto::temporal::api::taskqueue::v1::{
    PollerInfo, StickyExecutionAttributes, TaskQueue, TaskQueueStats, TaskQueueStatus,
    TaskQueueTypeInfo, TaskQueueVersionInfo,
};

pub use flux_proto::temporal::api::update;
pub use flux_proto::temporal::api::update::v1::{
    outcome, Acceptance as UpdateAcceptance, Input as UpdateInput, Meta as UpdateMeta,
    Outcome as UpdateOutcome, Rejection as UpdateRejection, Request as UpdateRequest,
    Response as UpdateResponse, UpdateRef, WaitPolicy as UpdateWaitPolicy,
};

pub use flux_proto::temporal::api::workflow::v1::{
    PendingActivityInfo, PendingChildExecutionInfo, PendingWorkflowTaskInfo, ResetPointInfo,
    ResetPoints, WorkflowExecutionConfig, WorkflowExecutionExtendedInfo, WorkflowExecutionInfo,
    WorkflowExecutionPauseInfo,
};

pub use flux_proto::temporal::api::workflowservice::v1::get_system_info_response::Capabilities;
pub use flux_proto::temporal::api::workflowservice::v1::{
    workflow_service_client, workflow_service_server, CountWorkflowExecutionsRequest,
    CountWorkflowExecutionsResponse, DeleteWorkflowExecutionRequest,
    DeleteWorkflowExecutionResponse, DescribeNamespaceRequest, DescribeNamespaceResponse,
    DescribeTaskQueueRequest, DescribeTaskQueueResponse, DescribeWorkflowExecutionRequest,
    DescribeWorkflowExecutionResponse, GetSystemInfoRequest, GetSystemInfoResponse,
    GetWorkflowExecutionHistoryRequest, GetWorkflowExecutionHistoryResponse,
    GetWorkflowExecutionHistoryReverseRequest, GetWorkflowExecutionHistoryReverseResponse,
    ListNamespacesRequest, ListNamespacesResponse, ListWorkflowExecutionsRequest,
    ListWorkflowExecutionsResponse, PauseWorkflowExecutionRequest, PauseWorkflowExecutionResponse,
    PollActivityTaskQueueRequest, PollActivityTaskQueueResponse,
    PollWorkflowExecutionUpdateRequest, PollWorkflowExecutionUpdateResponse,
    PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse, QueryWorkflowRequest,
    QueryWorkflowResponse, RecordActivityTaskHeartbeatByIdRequest,
    RecordActivityTaskHeartbeatByIdResponse, RecordActivityTaskHeartbeatRequest,
    RecordActivityTaskHeartbeatResponse, RegisterNamespaceRequest, RegisterNamespaceResponse,
    RequestCancelWorkflowExecutionRequest, RequestCancelWorkflowExecutionResponse,
    ResetStickyTaskQueueRequest, ResetStickyTaskQueueResponse,
    RespondActivityTaskCanceledByIdRequest, RespondActivityTaskCanceledByIdResponse,
    RespondActivityTaskCanceledRequest, RespondActivityTaskCanceledResponse,
    RespondActivityTaskCompletedByIdRequest, RespondActivityTaskCompletedByIdResponse,
    RespondActivityTaskCompletedRequest, RespondActivityTaskCompletedResponse,
    RespondActivityTaskFailedByIdRequest, RespondActivityTaskFailedByIdResponse,
    RespondActivityTaskFailedRequest, RespondActivityTaskFailedResponse,
    RespondQueryTaskCompletedRequest, RespondQueryTaskCompletedResponse,
    RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskCompletedResponse,
    RespondWorkflowTaskFailedRequest, RespondWorkflowTaskFailedResponse, ShutdownWorkerRequest,
    ShutdownWorkerResponse, SignalWithStartWorkflowExecutionRequest,
    SignalWithStartWorkflowExecutionResponse, SignalWorkflowExecutionRequest,
    SignalWorkflowExecutionResponse, StartWorkflowExecutionRequest, StartWorkflowExecutionResponse,
    TerminateWorkflowExecutionRequest, TerminateWorkflowExecutionResponse,
    UnpauseWorkflowExecutionRequest, UnpauseWorkflowExecutionResponse,
    UpdateWorkflowExecutionRequest, UpdateWorkflowExecutionResponse,
};

// ============================================================================
// Compatibility & Ergonomic Extension Traits
// ============================================================================

pub trait ProtoTimestampCompatExt {
    fn now() -> ProtoTimestamp;
}

impl ProtoTimestampCompatExt for ProtoTimestamp {
    #[inline]
    fn now() -> ProtoTimestamp {
        <ProtoTimestamp as TimestampExt>::now_utc()
    }
}

pub trait ProtoDurationCompatExt {
    fn from_millis(ms: u64) -> ProtoDuration;
    fn to_millis(&self) -> u64;
}

impl ProtoDurationCompatExt for ProtoDuration {
    #[inline]
    fn from_millis(ms: u64) -> ProtoDuration {
        <ProtoDuration as DurationExt>::from_millis_clamped(ms)
    }

    #[inline]
    fn to_millis(&self) -> u64 {
        <ProtoDuration as DurationExt>::to_millis_clamped(self)
    }
}

pub trait RetryPolicyCompatExt {
    #[allow(clippy::result_large_err)]
    fn validate(&self, field: &str) -> Result<(), Status>;
}

impl RetryPolicyCompatExt for RetryPolicy {
    #[inline]
    fn validate(&self, field: &str) -> Result<(), Status> {
        <RetryPolicy as RetryPolicyExt>::validate_policy(self, field)
    }
}

pub trait FailureCompatExt {
    fn application_failure_info_ref(&self) -> Option<&ApplicationFailureInfo>;
    #[inline]
    fn app_failure_info(&self) -> Option<&ApplicationFailureInfo> {
        self.application_failure_info_ref()
    }
    fn timeout_failure_info_ref(&self) -> Option<&TimeoutFailureInfo>;
    fn canceled_failure_info_ref(&self) -> Option<&CanceledFailureInfo>;
    fn terminated_failure_info_ref(&self) -> Option<&TerminatedFailureInfo>;
    fn server_failure_info_ref(&self) -> Option<&ServerFailureInfo>;
    fn reset_workflow_failure_info_ref(&self) -> Option<&ResetWorkflowFailureInfo>;
    fn activity_failure_info_ref(&self) -> Option<&ActivityFailureInfo>;
    fn child_workflow_execution_failure_info_ref(&self)
        -> Option<&ChildWorkflowExecutionFailureInfo>;
}

impl FailureCompatExt for Failure {
    #[inline]
    fn application_failure_info_ref(&self) -> Option<&ApplicationFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::ApplicationFailureInfo(v)) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn timeout_failure_info_ref(&self) -> Option<&TimeoutFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::TimeoutFailureInfo(v)) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn canceled_failure_info_ref(&self) -> Option<&CanceledFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::CanceledFailureInfo(v)) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn terminated_failure_info_ref(&self) -> Option<&TerminatedFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::TerminatedFailureInfo(v)) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn server_failure_info_ref(&self) -> Option<&ServerFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::ServerFailureInfo(v)) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn reset_workflow_failure_info_ref(&self) -> Option<&ResetWorkflowFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::ResetWorkflowFailureInfo(v)) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn activity_failure_info_ref(&self) -> Option<&ActivityFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::ActivityFailureInfo(v)) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn child_workflow_execution_failure_info_ref(
        &self,
    ) -> Option<&ChildWorkflowExecutionFailureInfo> {
        match self.failure_info.as_ref() {
            Some(failure::FailureInfo::ChildWorkflowExecutionFailureInfo(v)) => Some(v),
            _ => None,
        }
    }
}

pub trait UpdateOutcomeCompatExt {
    fn from_success(payloads: Option<Payloads>) -> UpdateOutcome;
    fn from_failure(failure: Failure) -> UpdateOutcome;
    fn success_ref(&self) -> Option<&Payloads>;
    fn failure_ref(&self) -> Option<&Failure>;
}

impl UpdateOutcomeCompatExt for UpdateOutcome {
    #[inline]
    fn from_success(payloads: Option<Payloads>) -> UpdateOutcome {
        UpdateOutcome {
            value: Some(outcome::Value::Success(payloads.unwrap_or_default())),
        }
    }

    #[inline]
    fn from_failure(failure: Failure) -> UpdateOutcome {
        UpdateOutcome {
            value: Some(outcome::Value::Failure(failure)),
        }
    }

    #[inline]
    fn success_ref(&self) -> Option<&Payloads> {
        match self.value.as_ref() {
            Some(outcome::Value::Success(p)) => Some(p),
            _ => None,
        }
    }

    #[inline]
    fn failure_ref(&self) -> Option<&Failure> {
        match self.value.as_ref() {
            Some(outcome::Value::Failure(f)) => Some(f),
            _ => None,
        }
    }
}

pub trait CommandCompatExt {
    fn schedule_activity_attrs(&self) -> Option<&ScheduleActivityTaskCommandAttributes>;
    #[inline]
    fn schedule_activity_task_attrs(&self) -> Option<&ScheduleActivityTaskCommandAttributes> {
        self.schedule_activity_attrs()
    }
    fn start_timer_attrs(&self) -> Option<&StartTimerCommandAttributes>;
    fn cancel_timer_attrs(&self) -> Option<&CancelTimerCommandAttributes>;
    fn request_cancel_activity_attrs(&self) -> Option<&RequestCancelActivityTaskCommandAttributes>;
    #[inline]
    fn request_cancel_activity_task_attrs(
        &self,
    ) -> Option<&RequestCancelActivityTaskCommandAttributes> {
        self.request_cancel_activity_attrs()
    }
    fn record_marker_attrs(&self) -> Option<&RecordMarkerCommandAttributes>;
    fn upsert_search_attributes_attrs(
        &self,
    ) -> Option<&UpsertWorkflowSearchAttributesCommandAttributes>;
    #[inline]
    fn upsert_workflow_search_attributes_attrs(
        &self,
    ) -> Option<&UpsertWorkflowSearchAttributesCommandAttributes> {
        self.upsert_search_attributes_attrs()
    }
    #[inline]
    fn upsert_sa_attrs(&self) -> Option<&UpsertWorkflowSearchAttributesCommandAttributes> {
        self.upsert_search_attributes_attrs()
    }
    fn modify_workflow_properties_attrs(
        &self,
    ) -> Option<&ModifyWorkflowPropertiesCommandAttributes>;
    #[inline]
    fn modify_props_attrs(&self) -> Option<&ModifyWorkflowPropertiesCommandAttributes> {
        self.modify_workflow_properties_attrs()
    }
    fn start_child_workflow_attrs(&self) -> Option<&StartChildWorkflowExecutionCommandAttributes>;
    #[inline]
    fn start_child_workflow_execution_attrs(
        &self,
    ) -> Option<&StartChildWorkflowExecutionCommandAttributes> {
        self.start_child_workflow_attrs()
    }
    #[inline]
    fn start_child_attrs(&self) -> Option<&StartChildWorkflowExecutionCommandAttributes> {
        self.start_child_workflow_attrs()
    }
    fn request_cancel_external_workflow_attrs(
        &self,
    ) -> Option<&RequestCancelExternalWorkflowExecutionCommandAttributes>;
    #[inline]
    fn request_cancel_external_workflow_execution_attrs(
        &self,
    ) -> Option<&RequestCancelExternalWorkflowExecutionCommandAttributes> {
        self.request_cancel_external_workflow_attrs()
    }
    #[inline]
    fn cancel_external_attrs(
        &self,
    ) -> Option<&RequestCancelExternalWorkflowExecutionCommandAttributes> {
        self.request_cancel_external_workflow_attrs()
    }
    fn signal_external_workflow_attrs(
        &self,
    ) -> Option<&SignalExternalWorkflowExecutionCommandAttributes>;
    #[inline]
    fn signal_external_workflow_execution_attrs(
        &self,
    ) -> Option<&SignalExternalWorkflowExecutionCommandAttributes> {
        self.signal_external_workflow_attrs()
    }
    #[inline]
    fn signal_external_attrs(
        &self,
    ) -> Option<&SignalExternalWorkflowExecutionCommandAttributes> {
        self.signal_external_workflow_attrs()
    }
    fn complete_workflow_attrs(&self) -> Option<&CompleteWorkflowExecutionCommandAttributes>;
    #[inline]
    fn complete_workflow_execution_attrs(
        &self,
    ) -> Option<&CompleteWorkflowExecutionCommandAttributes> {
        self.complete_workflow_attrs()
    }
    fn fail_workflow_attrs(&self) -> Option<&FailWorkflowExecutionCommandAttributes>;
    #[inline]
    fn fail_workflow_execution_attrs(&self) -> Option<&FailWorkflowExecutionCommandAttributes> {
        self.fail_workflow_attrs()
    }
    fn cancel_workflow_attrs(&self) -> Option<&CancelWorkflowExecutionCommandAttributes>;
    #[inline]
    fn cancel_workflow_execution_attrs(
        &self,
    ) -> Option<&CancelWorkflowExecutionCommandAttributes> {
        self.cancel_workflow_attrs()
    }
    fn continue_as_new_attrs(&self) -> Option<&ContinueAsNewWorkflowExecutionCommandAttributes>;
    #[inline]
    fn continue_as_new_workflow_execution_attrs(
        &self,
    ) -> Option<&ContinueAsNewWorkflowExecutionCommandAttributes> {
        self.continue_as_new_attrs()
    }
    fn protocol_message_attrs(&self) -> Option<&ProtocolMessageCommandAttributes>;
    #[inline]
    fn protocol_msg_attrs(&self) -> Option<&ProtocolMessageCommandAttributes> {
        self.protocol_message_attrs()
    }
}

impl CommandCompatExt for Command {
    #[inline]
    fn schedule_activity_attrs(&self) -> Option<&ScheduleActivityTaskCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::ScheduleActivityTaskCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn start_timer_attrs(&self) -> Option<&StartTimerCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::StartTimerCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn cancel_timer_attrs(&self) -> Option<&CancelTimerCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::CancelTimerCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn request_cancel_activity_attrs(&self) -> Option<&RequestCancelActivityTaskCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::RequestCancelActivityTaskCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn record_marker_attrs(&self) -> Option<&RecordMarkerCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::RecordMarkerCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn upsert_search_attributes_attrs(
        &self,
    ) -> Option<&UpsertWorkflowSearchAttributesCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(a)) => {
                Some(a)
            }
            _ => None,
        }
    }
    #[inline]
    fn modify_workflow_properties_attrs(
        &self,
    ) -> Option<&ModifyWorkflowPropertiesCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::ModifyWorkflowPropertiesCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn start_child_workflow_attrs(&self) -> Option<&StartChildWorkflowExecutionCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::StartChildWorkflowExecutionCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn request_cancel_external_workflow_attrs(
        &self,
    ) -> Option<&RequestCancelExternalWorkflowExecutionCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                a,
            )) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn signal_external_workflow_attrs(
        &self,
    ) -> Option<&SignalExternalWorkflowExecutionCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a)) => {
                Some(a)
            }
            _ => None,
        }
    }
    #[inline]
    fn complete_workflow_attrs(&self) -> Option<&CompleteWorkflowExecutionCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn fail_workflow_attrs(&self) -> Option<&FailWorkflowExecutionCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::FailWorkflowExecutionCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn cancel_workflow_attrs(&self) -> Option<&CancelWorkflowExecutionCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::CancelWorkflowExecutionCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn continue_as_new_attrs(&self) -> Option<&ContinueAsNewWorkflowExecutionCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(a)) => {
                Some(a)
            }
            _ => None,
        }
    }
    #[inline]
    fn protocol_message_attrs(&self) -> Option<&ProtocolMessageCommandAttributes> {
        match self.attributes.as_ref() {
            Some(command::Attributes::ProtocolMessageCommandAttributes(a)) => Some(a),
            _ => None,
        }
    }
}

pub trait HistoryEventCompatExt {
    fn workflow_task_scheduled_attrs_mut(
        &mut self,
    ) -> Option<&mut WorkflowTaskScheduledEventAttributes>;
    fn continued_as_new_attrs_mut(
        &mut self,
    ) -> Option<&mut WorkflowExecutionContinuedAsNewEventAttributes>;
    fn workflow_execution_started_attrs(&self)
        -> Option<&WorkflowExecutionStartedEventAttributes>;
    fn activity_task_scheduled_attrs(&self) -> Option<&ActivityTaskScheduledEventAttributes>;
    fn timer_canceled_attrs(&self) -> Option<&TimerCanceledEventAttributes>;
    fn request_cancel_external_workflow_execution_failed_attrs(
        &self,
    ) -> Option<&RequestCancelExternalWorkflowExecutionFailedEventAttributes>;
    fn start_child_workflow_execution_initiated_attrs(
        &self,
    ) -> Option<&StartChildWorkflowExecutionInitiatedEventAttributes>;
    fn child_workflow_execution_completed_attrs(
        &self,
    ) -> Option<&ChildWorkflowExecutionCompletedEventAttributes>;
    fn workflow_execution_update_completed_attrs(
        &self,
    ) -> Option<&WorkflowExecutionUpdateCompletedEventAttributes>;
    fn workflow_properties_modified_attrs(
        &self,
    ) -> Option<&WorkflowPropertiesModifiedEventAttributes>;
}

impl HistoryEventCompatExt for HistoryEvent {
    #[inline]
    fn workflow_task_scheduled_attrs_mut(
        &mut self,
    ) -> Option<&mut WorkflowTaskScheduledEventAttributes> {
        match self.attributes.as_mut() {
            Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn continued_as_new_attrs_mut(
        &mut self,
    ) -> Option<&mut WorkflowExecutionContinuedAsNewEventAttributes> {
        match self.attributes.as_mut() {
            Some(history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a)) => {
                Some(a)
            }
            _ => None,
        }
    }
    #[inline]
    fn workflow_execution_started_attrs(
        &self,
    ) -> Option<&WorkflowExecutionStartedEventAttributes> {
        match self.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn activity_task_scheduled_attrs(&self) -> Option<&ActivityTaskScheduledEventAttributes> {
        match self.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskScheduledEventAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn timer_canceled_attrs(&self) -> Option<&TimerCanceledEventAttributes> {
        match self.attributes.as_ref() {
            Some(history_event::Attributes::TimerCanceledEventAttributes(a)) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn request_cancel_external_workflow_execution_failed_attrs(
        &self,
    ) -> Option<&RequestCancelExternalWorkflowExecutionFailedEventAttributes> {
        match self.attributes.as_ref() {
            Some(
                history_event::Attributes::RequestCancelExternalWorkflowExecutionFailedEventAttributes(
                    a,
                ),
            ) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn start_child_workflow_execution_initiated_attrs(
        &self,
    ) -> Option<&StartChildWorkflowExecutionInitiatedEventAttributes> {
        match self.attributes.as_ref() {
            Some(history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(
                a,
            )) => Some(a),
            _ => None,
        }
    }
    #[inline]
    fn child_workflow_execution_completed_attrs(
        &self,
    ) -> Option<&ChildWorkflowExecutionCompletedEventAttributes> {
        match self.attributes.as_ref() {
            Some(history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(a)) => {
                Some(a)
            }
            _ => None,
        }
    }
    #[inline]
    fn workflow_execution_update_completed_attrs(
        &self,
    ) -> Option<&WorkflowExecutionUpdateCompletedEventAttributes> {
        match self.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionUpdateCompletedEventAttributes(a)) => {
                Some(a)
            }
            _ => None,
        }
    }
    #[inline]
    fn workflow_properties_modified_attrs(
        &self,
    ) -> Option<&WorkflowPropertiesModifiedEventAttributes> {
        match self.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowPropertiesModifiedEventAttributes(a)) => {
                Some(a)
            }
            _ => None,
        }
    }
}

#[inline]
pub fn make_history_event(
    event_id: i64,
    event_time: Option<ProtoTimestamp>,
    event_type: i32,
    attributes: history_event::Attributes,
) -> HistoryEvent {
    HistoryEvent {
        event_id,
        event_time,
        event_type,
        version: 1,
        task_id: event_id,
        worker_may_ignore: false,
        user_metadata: None,
        links: Vec::new(),
        principal: None,
        event_group_markers: Vec::new(),
        attributes: Some(attributes),
    }
}

// ============================================================================
// Upstream `temporal.api.enums.v1` & Error Detail Type URL Constants
// ============================================================================

pub const EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: i32 = 1;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: i32 = 2;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_FAILED: i32 = 3;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT: i32 = 4;
pub const EVENT_TYPE_WORKFLOW_TASK_SCHEDULED: i32 = 5;
pub const EVENT_TYPE_WORKFLOW_TASK_STARTED: i32 = 6;
pub const EVENT_TYPE_WORKFLOW_TASK_COMPLETED: i32 = 7;
pub const EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT: i32 = 8;
pub const EVENT_TYPE_WORKFLOW_TASK_FAILED: i32 = 9;
pub const EVENT_TYPE_ACTIVITY_TASK_SCHEDULED: i32 = 10;
pub const EVENT_TYPE_ACTIVITY_TASK_STARTED: i32 = 11;
pub const EVENT_TYPE_ACTIVITY_TASK_COMPLETED: i32 = 12;
pub const EVENT_TYPE_ACTIVITY_TASK_FAILED: i32 = 13;
pub const EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT: i32 = 14;
pub const EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED: i32 = 15;
pub const EVENT_TYPE_ACTIVITY_TASK_CANCELED: i32 = 16;
pub const EVENT_TYPE_TIMER_STARTED: i32 = 17;
pub const EVENT_TYPE_TIMER_FIRED: i32 = 18;
pub const EVENT_TYPE_TIMER_CANCELED: i32 = 19;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED: i32 = 20;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED: i32 = 21;
pub const EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED: i32 = 22;
pub const EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED: i32 = 23;
pub const EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED: i32 = 24;
pub const EVENT_TYPE_MARKER_RECORDED: i32 = 25;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED: i32 = 26;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED: i32 = 27;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW: i32 = 28;
pub const EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED: i32 = 29;
pub const EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED: i32 = 30;
pub const EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED: i32 = 31;
pub const EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED: i32 = 32;
pub const EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED: i32 = 33;
pub const EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED: i32 = 34;
pub const EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT: i32 = 35;
pub const EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED: i32 = 36;
pub const EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED: i32 = 37;
pub const EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED: i32 = 38;
pub const EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED: i32 = 39;
pub const EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES: i32 = 40;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED: i32 = 41;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED: i32 = 42;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED: i32 = 43;
pub const EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED_EXTERNALLY: i32 = 44;
pub const EVENT_TYPE_ACTIVITY_PROPERTIES_MODIFIED_EXTERNALLY: i32 = 45;
pub const EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED: i32 = 46;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED: i32 =
    flux_proto::temporal::api::enums::v1::EventType::WorkflowExecutionPaused as i32;
pub const EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED: i32 =
    flux_proto::temporal::api::enums::v1::EventType::WorkflowExecutionUnpaused as i32;

pub const WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED: i32 =
    flux_proto::temporal::api::enums::v1::WorkflowTaskFailedCause::WorkflowPauseRequestedBeforeTaskStarted as i32;

pub const COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK: i32 = 1;
pub const COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK: i32 = 2;
pub const COMMAND_TYPE_START_TIMER: i32 = 3;
pub const COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION: i32 = 4;
pub const COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION: i32 = 5;
pub const COMMAND_TYPE_CANCEL_TIMER: i32 = 6;
pub const COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION: i32 = 7;
pub const COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION: i32 = 8;
pub const COMMAND_TYPE_RECORD_MARKER: i32 = 9;
pub const COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION: i32 = 10;
pub const COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION: i32 = 11;
pub const COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION: i32 = 12;
pub const COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES: i32 = 13;
pub const COMMAND_TYPE_PROTOCOL_MESSAGE: i32 = 14;
pub const COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES: i32 = 16;
pub const COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION: i32 = 17;
pub const COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION: i32 = 18;

pub const UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED: i32 = 0;
pub const UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED: i32 = 1;
pub const UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED: i32 = 2;
pub const UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED: i32 = 3;

pub const TYPE_URL_UPDATE_REQUEST: &str = "type.googleapis.com/temporal.api.update.v1.Request";
pub const TYPE_URL_UPDATE_ACCEPTANCE: &str =
    "type.googleapis.com/temporal.api.update.v1.Acceptance";
pub const TYPE_URL_UPDATE_REJECTION: &str = "type.googleapis.com/temporal.api.update.v1.Rejection";
pub const TYPE_URL_UPDATE_RESPONSE: &str = "type.googleapis.com/temporal.api.update.v1.Response";

pub const TYPE_URL_WORKFLOW_EXECUTION_ALREADY_STARTED_FAILURE: &str =
    "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure";
pub const TYPE_URL_NAMESPACE_NOT_FOUND_FAILURE: &str =
    "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure";
pub const TYPE_URL_QUERY_FAILED_FAILURE: &str =
    "type.googleapis.com/temporal.api.errordetails.v1.QueryFailedFailure";
pub const TYPE_URL_NOT_FOUND_FAILURE: &str =
    "type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure";

pub const RETRY_STATE_UNSPECIFIED: i32 = 0;
pub const RETRY_STATE_IN_PROGRESS: i32 = 1;
pub const RETRY_STATE_NON_RETRYABLE_FAILURE: i32 = 2;
pub const RETRY_STATE_TIMEOUT: i32 = 3;
pub const RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED: i32 = 4;
pub const RETRY_STATE_RETRY_POLICY_NOT_SET: i32 = 5;
pub const RETRY_STATE_CANCEL_REQUESTED: i32 = 7;

pub const CONTINUE_AS_NEW_INITIATOR_WORKFLOW: i32 = 1;
pub const CONTINUE_AS_NEW_INITIATOR_RETRY: i32 = 2;
pub const CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE: i32 = 3;

pub const TIMEOUT_TYPE_START_TO_CLOSE: i32 = 1;
pub const TIMEOUT_TYPE_SCHEDULE_TO_START: i32 = 2;
pub const TIMEOUT_TYPE_SCHEDULE_TO_CLOSE: i32 = 3;
pub const TIMEOUT_TYPE_HEARTBEAT: i32 = 4;

pub const WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE: i32 = 1;
pub const WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY: i32 = 2;
pub const WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE: i32 = 3;
pub const WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING: i32 = 4;

pub const WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED: i32 = 0;
pub const WORKFLOW_ID_CONFLICT_POLICY_FAIL: i32 = 1;
pub const WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING: i32 = 2;
pub const WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING: i32 = 3;

pub const QUERY_RESULT_TYPE_ANSWERED: i32 = 1;
pub const QUERY_RESULT_TYPE_FAILED: i32 = 2;

pub const QUERY_REJECT_CONDITION_UNSPECIFIED: i32 = 0;
pub const QUERY_REJECT_CONDITION_NONE: i32 = 1;
pub const QUERY_REJECT_CONDITION_NOT_OPEN: i32 = 2;
pub const QUERY_REJECT_CONDITION_NOT_COMPLETED_CLEANLY: i32 = 3;

pub const TASK_QUEUE_KIND_NORMAL: i32 = 1;
pub const TASK_QUEUE_KIND_STICKY: i32 = 2;

pub const HISTORY_EVENT_FILTER_TYPE_ALL_EVENT: i32 = 1;
pub const HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT: i32 = 2;

pub const WORKFLOW_EXECUTION_STATUS_RUNNING: i32 = 1;
pub const WORKFLOW_EXECUTION_STATUS_COMPLETED: i32 = 2;
pub const WORKFLOW_EXECUTION_STATUS_FAILED: i32 = 3;
pub const WORKFLOW_EXECUTION_STATUS_CANCELED: i32 = 4;
pub const WORKFLOW_EXECUTION_STATUS_TERMINATED: i32 = 5;
pub const WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW: i32 = 6;
pub const WORKFLOW_EXECUTION_STATUS_TIMED_OUT: i32 = 7;
pub const WORKFLOW_EXECUTION_STATUS_PAUSED: i32 =
    flux_proto::temporal::api::enums::v1::WorkflowExecutionStatus::Paused as i32;

pub const PENDING_ACTIVITY_STATE_SCHEDULED: i32 = 1;
pub const PENDING_ACTIVITY_STATE_STARTED: i32 = 2;
pub const PENDING_ACTIVITY_STATE_CANCEL_REQUESTED: i32 = 3;

pub const PARENT_CLOSE_POLICY_UNSPECIFIED: i32 = 0;
pub const PARENT_CLOSE_POLICY_TERMINATE: i32 = 1;
pub const PARENT_CLOSE_POLICY_ABANDON: i32 = 2;
pub const PARENT_CLOSE_POLICY_REQUEST_CANCEL: i32 = 3;

pub const SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_NOT_FOUND: i32 = 1;
pub const CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND:
    i32 = 1;

// ============================================================================
// Generic Prost Codec for `tonic`
// ============================================================================

#[derive(Debug, Clone)]
pub struct ProstWireCodec<T, U>(PhantomData<(T, U)>);

impl<T, U> Default for ProstWireCodec<T, U> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

#[derive(Debug, Clone)]
pub struct ProstWireEncoder<T>(PhantomData<T>);

#[derive(Debug, Clone)]
pub struct ProstWireDecoder<U>(PhantomData<U>);

impl<T, U> Codec for ProstWireCodec<T, U>
where
    T: Message + Send + 'static,
    U: Message + Default + Send + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = ProstWireEncoder<T>;
    type Decoder = ProstWireDecoder<U>;

    fn encoder(&mut self) -> Self::Encoder {
        ProstWireEncoder(PhantomData)
    }

    fn decoder(&mut self) -> Self::Decoder {
        ProstWireDecoder(PhantomData)
    }
}

impl<T: Message> Encoder for ProstWireEncoder<T> {
    type Item = T;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, buf: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        let len = item.encoded_len();
        buf.reserve(len);
        item.encode(buf)
            .map_err(|e| Status::internal(format!("prost encode error: {e}")))
    }
}

impl<U: Message + Default> Decoder for ProstWireDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let remaining = buf.remaining();
        let bytes = buf.copy_to_bytes(remaining);
        U::decode(bytes)
            .map(Some)
            .map_err(|e| Status::internal(format!("prost decode error: {e}")))
    }
}
