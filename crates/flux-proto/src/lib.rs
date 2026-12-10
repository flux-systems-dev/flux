//! Official compiled `temporalio/api` protobuf and gRPC definitions + Flux extension messages.
//! Built from upstream `.proto` sources via `protox` + `tonic-build` (zero `protoc` dependency).

#![allow(clippy::all, dead_code, non_camel_case_types)]

/// Compiled protobuf `FileDescriptorSet` covering `temporal.api.*` and `flux.v1.*`.
/// Used by `flux_temporal_edge::proto_compat_gate` to detect newly added upstream RPCs,
/// enum variants, and capability flags whenever `temporalio/api` is updated.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.bin"));

pub mod google {
    pub mod api {
        tonic::include_proto!("google.api");
    }
}

pub mod temporal {
    pub mod api {
        pub mod activity {
            pub mod v1 {
                tonic::include_proto!("temporal.api.activity.v1");
            }
        }
        pub mod batch {
            pub mod v1 {
                tonic::include_proto!("temporal.api.batch.v1");
            }
        }
        pub mod callback {
            pub mod v1 {
                tonic::include_proto!("temporal.api.callback.v1");
            }
        }
        pub mod command {
            pub mod v1 {
                tonic::include_proto!("temporal.api.command.v1");
            }
        }
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("temporal.api.common.v1");
            }
        }
        pub mod compute {
            pub mod v1 {
                tonic::include_proto!("temporal.api.compute.v1");
            }
        }
        pub mod deployment {
            pub mod v1 {
                tonic::include_proto!("temporal.api.deployment.v1");
            }
        }
        pub mod enums {
            pub mod v1 {
                tonic::include_proto!("temporal.api.enums.v1");
            }
        }
        pub mod errordetails {
            pub mod v1 {
                tonic::include_proto!("temporal.api.errordetails.v1");
            }
        }
        pub mod export {
            pub mod v1 {
                tonic::include_proto!("temporal.api.export.v1");
            }
        }
        pub mod failure {
            pub mod v1 {
                tonic::include_proto!("temporal.api.failure.v1");
            }
        }
        pub mod filter {
            pub mod v1 {
                tonic::include_proto!("temporal.api.filter.v1");
            }
        }
        pub mod history {
            pub mod v1 {
                tonic::include_proto!("temporal.api.history.v1");
            }
        }
        pub mod namespace {
            pub mod v1 {
                tonic::include_proto!("temporal.api.namespace.v1");
            }
        }
        pub mod nexus {
            pub mod v1 {
                tonic::include_proto!("temporal.api.nexus.v1");
            }
        }
        pub mod nexusoperation {
            pub mod v1 {
                tonic::include_proto!("temporal.api.nexusoperation.v1");
            }
        }
        pub mod operatorservice {
            pub mod v1 {
                tonic::include_proto!("temporal.api.operatorservice.v1");
            }
        }
        pub mod protocol {
            pub mod v1 {
                tonic::include_proto!("temporal.api.protocol.v1");
            }
        }
        pub mod query {
            pub mod v1 {
                tonic::include_proto!("temporal.api.query.v1");
            }
        }
        pub mod replication {
            pub mod v1 {
                tonic::include_proto!("temporal.api.replication.v1");
            }
        }
        pub mod rules {
            pub mod v1 {
                tonic::include_proto!("temporal.api.rules.v1");
            }
        }
        pub mod schedule {
            pub mod v1 {
                tonic::include_proto!("temporal.api.schedule.v1");
            }
        }
        pub mod sdk {
            pub mod v1 {
                tonic::include_proto!("temporal.api.sdk.v1");
            }
        }
        pub mod session {
            pub mod v1 {
                tonic::include_proto!("temporal.api.session.v1");
            }
        }
        pub mod taskqueue {
            pub mod v1 {
                tonic::include_proto!("temporal.api.taskqueue.v1");
            }
        }
        pub mod update {
            pub mod v1 {
                tonic::include_proto!("temporal.api.update.v1");
            }
        }
        pub mod version {
            pub mod v1 {
                tonic::include_proto!("temporal.api.version.v1");
            }
        }
        pub mod worker {
            pub mod v1 {
                tonic::include_proto!("temporal.api.worker.v1");
            }
        }
        pub mod workflow {
            pub mod v1 {
                tonic::include_proto!("temporal.api.workflow.v1");
            }
        }
        pub mod workflowservice {
            pub mod v1 {
                tonic::include_proto!("temporal.api.workflowservice.v1");
            }
        }
    }
}

pub mod flux {
    pub mod v1 {
        tonic::include_proto!("flux.v1");
    }
}

pub use prost_types::{Any as ProtoAny, Duration as ProtoDuration, Timestamp as ProtoTimestamp};

/// Maximum clamped duration in milliseconds (~100 years) so `now_ms + dur_ms` never overflows `u64` or timing wheels.
pub const MAX_PROTO_DURATION_MS: u64 = 100 * 365 * 86_400_000;

/// Magic prefix distinguishing durable `ModifyWorkflowProperties` (`workflow.upsert_memo`) payloads
/// inside `FusedStepKind::UpsertSearchAttributes`.
pub const FLUX_MOD_PROPS_V1_PREFIX: &[u8] = b"\x00FLUX_MOD_PROPS_V1\x00";

/// Magic prefix for preview-only `/api/history.json` reads skipping `> 64 KiB` CAS disk allocations.
pub const FLUX_CAS_PREVIEW_V1_PREFIX: &[u8] = b"\x00FLUX_CAS_PREVIEW_V1\x00";

pub trait TimestampExt {
    fn now_utc() -> ProtoTimestamp;
    fn from_epoch_millis(ms: u64) -> ProtoTimestamp;
    fn to_epoch_millis(&self) -> u64;
}

impl TimestampExt for ProtoTimestamp {
    #[inline]
    fn now_utc() -> ProtoTimestamp {
        let d = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        ProtoTimestamp {
            seconds: d.as_secs() as i64,
            nanos: d.subsec_nanos() as i32,
        }
    }

    #[inline]
    fn from_epoch_millis(ms: u64) -> ProtoTimestamp {
        if ms == 0 {
            return Self::now_utc();
        }
        ProtoTimestamp {
            seconds: (ms / 1000) as i64,
            nanos: ((ms % 1000) * 1_000_000) as i32,
        }
    }

    #[inline]
    fn to_epoch_millis(&self) -> u64 {
        let s = (self.seconds.max(0) as u64).saturating_mul(1000);
        let n = (self.nanos.max(0) as u64) / 1_000_000;
        s.saturating_add(n)
    }
}

pub trait DurationExt {
    fn from_millis_clamped(ms: u64) -> ProtoDuration;
    fn to_millis_clamped(&self) -> u64;
    fn validate_non_negative(&self, field: &str) -> Result<(), tonic::Status>;
}

impl DurationExt for ProtoDuration {
    #[inline]
    fn from_millis_clamped(ms: u64) -> ProtoDuration {
        let clamped = ms.min(MAX_PROTO_DURATION_MS);
        ProtoDuration {
            seconds: (clamped / 1000) as i64,
            nanos: ((clamped % 1000) * 1_000_000) as i32,
        }
    }

    #[inline]
    fn to_millis_clamped(&self) -> u64 {
        let s_ms = (self.seconds.max(0) as u64).saturating_mul(1000);
        let raw_nanos = self.nanos.max(0) as u64;
        let n_ms = if s_ms == 0 && raw_nanos > 0 && raw_nanos < 1_000_000 {
            1
        } else {
            raw_nanos / 1_000_000
        };
        s_ms.saturating_add(n_ms).min(MAX_PROTO_DURATION_MS)
    }

    #[inline]
    fn validate_non_negative(&self, field: &str) -> Result<(), tonic::Status> {
        if self.seconds < 0 || self.nanos < 0 {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid negative duration for {field} (seconds={}, nanos={})",
                self.seconds, self.nanos
            )));
        }
        Ok(())
    }
}

pub trait PayloadsExt {
    fn from_single_bytes(data: Vec<u8>) -> temporal::api::common::v1::Payloads;
    fn first_bytes(&self) -> &[u8];
}

impl PayloadsExt for temporal::api::common::v1::Payloads {
    fn from_single_bytes(data: Vec<u8>) -> Self {
        let mut metadata = std::collections::HashMap::new();
        metadata.insert("encoding".to_string(), b"json/plain".to_vec());
        Self {
            payloads: vec![temporal::api::common::v1::Payload {
                metadata,
                data,
                ..Default::default()
            }],
        }
    }

    fn first_bytes(&self) -> &[u8] {
        self.payloads
            .first()
            .map(|p| p.data.as_slice())
            .unwrap_or(&[])
    }
}

pub trait RetryPolicyExt {
    fn validate_policy(&self, field: &str) -> Result<(), tonic::Status>;
}

impl RetryPolicyExt for temporal::api::common::v1::RetryPolicy {
    fn validate_policy(&self, field: &str) -> Result<(), tonic::Status> {
        if let Some(ref d) = self.initial_interval {
            d.validate_non_negative(&format!("{field}.initial_interval"))?;
        }
        if let Some(ref d) = self.maximum_interval {
            d.validate_non_negative(&format!("{field}.maximum_interval"))?;
        }
        if self.maximum_attempts < 0 {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid {field}.maximum_attempts ({}); must be >= 0",
                self.maximum_attempts
            )));
        }
        if !self.backoff_coefficient.is_finite()
            || self.backoff_coefficient < 0.0
            || (self.backoff_coefficient > 0.0 && self.backoff_coefficient < 1.0)
        {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid {field}.backoff_coefficient ({}); must be 0 or >= 1.0",
                self.backoff_coefficient
            )));
        }
        Ok(())
    }
}

/// Build a gRPC `tonic::Status` carrying a packed `google.rpc.Status` protobuf error detail
/// (used by Temporal SDKs for `WorkflowExecutionAlreadyStartedFailure`, `NamespaceNotFoundFailure`,
/// `QueryFailedFailure`, etc.).
pub fn status_with_temporal_detail<M: prost::Message>(
    code: tonic::Code,
    message: impl Into<String>,
    type_url: &str,
    detail_msg: &M,
) -> tonic::Status {
    use prost::Message as _;
    let msg_str = message.into();
    let any = ProtoAny {
        type_url: type_url.to_string(),
        value: detail_msg.encode_to_vec(),
    };
    let rpc_status = tonic_types::Status {
        code: code as i32,
        message: msg_str.clone(),
        details: vec![any],
    };
    tonic::Status::with_details(code, msg_str, bytes::Bytes::from(rpc_status.encode_to_vec()))
}
