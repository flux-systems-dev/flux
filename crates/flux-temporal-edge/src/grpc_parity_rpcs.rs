//! RPCs a Temporal server answers that Flux can answer from state it already has, and the
//! `OperatorService` mount for the read-only ones. Nothing here invents data: an RPC that
//! would have to stays unimplemented.

use super::*;
use flux_proto::temporal::api::operatorservice::v1 as op_v1;
use flux_proto::temporal::api::taskqueue::v1::TaskQueuePartitionMetadata;
use flux_proto::temporal::api::worker::v1 as worker_v1;
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;

/// `temporal.api.operatorservice.v1.OperatorService`, served by the same dispatcher as
/// `WorkflowService` so that authentication, admission and telemetry are shared.
#[derive(Clone)]
pub struct TemporalOperatorServiceServer(TemporalWorkflowServiceServer);

impl NamedService for TemporalOperatorServiceServer {
    const NAME: &'static str = "temporal.api.operatorservice.v1.OperatorService";
}

impl tonic::codegen::Service<HttpRequest<TonicBody>> for TemporalOperatorServiceServer {
    type Response = HttpResponse<TonicBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<TonicBody>) -> Self::Future {
        self.0.call(req)
    }
}

/// Standard `grpc.health.v1.Health` service mounted alongside `WorkflowService` and
/// `OperatorService` so `temporal operator cluster health` and `grpc_health_probe`
/// receive `SERVING` (`1`) while healthy and `NOT_SERVING` (`2`) while draining.
#[derive(Clone)]
pub struct GrpcHealthServiceServer(TemporalWorkflowServiceServer);

impl NamedService for GrpcHealthServiceServer {
    const NAME: &'static str = "grpc.health.v1.Health";
}

impl tonic::codegen::Service<HttpRequest<TonicBody>> for GrpcHealthServiceServer {
    type Response = HttpResponse<TonicBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<TonicBody>) -> Self::Future {
        self.0.call(req)
    }
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct GrpcHealthCheckRequest {
    #[prost(string, tag = "1")]
    pub service: String,
}

impl crate::request_validation::FrontendRequest for GrpcHealthCheckRequest {
    fn namespace_rule(&self) -> crate::request_validation::NamespaceRule<'_> {
        crate::request_validation::NamespaceRule::Unchecked
    }
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct GrpcHealthCheckResponse {
    #[prost(int32, tag = "1")]
    pub status: i32,
}

impl TemporalWorkflowServiceServer {
    /// The `OperatorService` face of this server, to mount next to it.
    pub fn operator_service(&self) -> TemporalOperatorServiceServer {
        TemporalOperatorServiceServer(self.clone())
    }

    /// Standard `grpc.health.v1.Health` face of this server.
    pub fn health_service(&self) -> GrpcHealthServiceServer {
        GrpcHealthServiceServer(self.clone())
    }

    pub(super) async fn handle_scan_workflow_executions(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ScanWorkflowExecutionsRequest>,
    ) -> Result<Response<ws_v1::ScanWorkflowExecutionsResponse>, Status> {
        let inner = r.into_inner();
        // Scan is List without the ordering guarantee, on Temporal as here.
        let listed = self
            .execute_list_workflow_executions_internal(
                scope,
                ListWorkflowExecutionsRequest {
                    namespace: inner.namespace,
                    page_size: inner.page_size,
                    next_page_token: inner.next_page_token,
                    query: inner.query,
                },
                false,
                None,
            )
            .await?;
        Ok(Response::new(ws_v1::ScanWorkflowExecutionsResponse {
            executions: listed.executions,
            next_page_token: listed.next_page_token,
        }))
    }

    pub(super) async fn handle_list_archived_workflow_executions(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListArchivedWorkflowExecutionsRequest>,
    ) -> Result<Response<ws_v1::ListArchivedWorkflowExecutionsResponse>, Status> {
        scope.check_namespace(&r.get_ref().namespace)?;
        // Flux has no visibility archive. This is Temporal's answer when archival is off.
        Err(Status::invalid_argument(
            "Cluster is not configured for visibility archival.",
        ))
    }

    pub(super) async fn handle_count_workers(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::CountWorkersRequest>,
    ) -> Result<Response<ws_v1::CountWorkersResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        scope.check_namespace(&inner.namespace)?;
        let compiled_query = crate::worker_registry::compile_worker_query(&inner.query)?;
        let candidates = self
            .collect_cluster_worker_entries(
                scope,
                is_forwarded,
                &inner.namespace,
                inner.include_system_workers,
            )
            .await?;
        let count = match compiled_query {
            Some(ref q) => candidates.iter().filter(|c| q.matches(&c.heartbeat)).count(),
            None => candidates.len(),
        };
        Ok(Response::new(ws_v1::CountWorkersResponse {
            count: count as i64,
        }))
    }

    pub(super) async fn handle_describe_worker(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::DescribeWorkerRequest>,
    ) -> Result<Response<ws_v1::DescribeWorkerResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("worker_instance_key", &inner.worker_instance_key)?;
        scope.check_namespace(&inner.namespace)?;
        if inner.worker_instance_key.is_empty() {
            return Err(Status::not_found("worker not found: "));
        }

        let mut best_hb =
            self.worker_heartbeats
                .get_worker(&inner.namespace, &inner.worker_instance_key, now_epoch_ms());

        if !is_forwarded {
            let mut visited_leaders = HashSet::new();
            for s in self.shards.iter() {
                if !s.is_clustered() || s.is_leader() {
                    continue;
                }
                let Some(addr) = s.known_leader_addr() else {
                    continue;
                };
                if addr.is_empty() || addr == self.local_addr || !visited_leaders.insert(addr) {
                    continue;
                }
                if let Some(Ok(remote)) = self
                    .forward_unary_to_leader_with_timeout::<
                        ws_v1::DescribeWorkerRequest,
                        ws_v1::DescribeWorkerResponse,
                    >(
                        s,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
                        Some(Duration::from_secs(4)),
                        &inner,
                    )
                    .await
                {
                    if let Some(remote_hb) = remote.worker_info.and_then(|wi| wi.worker_heartbeat) {
                        best_hb = Some(match best_hb {
                            Some(ref existing) => {
                                crate::worker_registry::merge_worker_heartbeat_pair(
                                    existing,
                                    &remote_hb,
                                )
                            }
                            None => remote_hb,
                        });
                    }
                }
            }
        }

        if let Some(hb) = best_hb {
            return Ok(Response::new(ws_v1::DescribeWorkerResponse {
                worker_info: Some(worker_v1::WorkerInfo {
                    worker_heartbeat: Some(hb),
                }),
            }));
        }

        // Fallback to poller_registry for raw pollers that never called RecordWorkerHeartbeat.
        let candidates = self
            .collect_cluster_worker_entries(scope, is_forwarded, &inner.namespace, true)
            .await?;
        let Some(found) = candidates
            .into_iter()
            .find(|c| c.worker_instance_key == inner.worker_instance_key)
        else {
            return Err(Status::not_found(format!(
                "worker not found: {}",
                inner.worker_instance_key
            )));
        };
        Ok(Response::new(ws_v1::DescribeWorkerResponse {
            worker_info: Some(worker_v1::WorkerInfo {
                worker_heartbeat: Some(worker_v1::WorkerHeartbeat {
                    worker_instance_key: found.heartbeat.worker_instance_key,
                    worker_identity: found.heartbeat.worker_identity,
                    task_queue: found.heartbeat.task_queue,
                    status: found.heartbeat.status,
                    ..Default::default()
                }),
            }),
        }))
    }

    pub(super) async fn handle_list_task_queue_partitions(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListTaskQueuePartitionsRequest>,
    ) -> Result<Response<ws_v1::ListTaskQueuePartitionsResponse>, Status> {
        let inner = r.into_inner();
        scope.check_namespace(&inner.namespace)?;
        let name = inner.task_queue.map(|tq| tq.name).unwrap_or_default();
        // A task queue is not partitioned here: its one partition is the queue itself, served
        // by the node that answers.
        let root = || {
            vec![TaskQueuePartitionMetadata {
                key: name.clone(),
                owner_host_name: "flux-task-queue-0".to_string(),
            }]
        };
        Ok(Response::new(ws_v1::ListTaskQueuePartitionsResponse {
            activity_task_queue_partitions: root(),
            workflow_task_queue_partitions: root(),
        }))
    }

    pub(super) async fn handle_operator_list_search_attributes(
        &self,
        scope: &AuthScope,
        r: Request<op_v1::ListSearchAttributesRequest>,
    ) -> Result<Response<op_v1::ListSearchAttributesResponse>, Status> {
        scope.check_namespace(&r.get_ref().namespace)?;
        // Custom attributes are not registered on Flux: a workflow may carry any, so there
        // is no list of them to report.
        Ok(Response::new(op_v1::ListSearchAttributesResponse {
            custom_attributes: HashMap::new(),
            system_attributes: crate::edge::visibility_filter::system_search_attributes()
                .collect(),
            storage_schema: HashMap::new(),
        }))
    }

    pub(super) async fn handle_operator_list_clusters(
        &self,
        _r: Request<op_v1::ListClustersRequest>,
    ) -> Result<Response<op_v1::ListClustersResponse>, Status> {
        let info = self
            .handle_get_cluster_info(Request::new(ws_v1::GetClusterInfoRequest {}))
            .await?
            .into_inner();
        // One cluster: this one, as GetClusterInfo describes it.
        Ok(Response::new(op_v1::ListClustersResponse {
            clusters: vec![op_v1::ClusterMetadata {
                cluster_name: info.cluster_name,
                cluster_id: info.cluster_id,
                initial_failover_version: info.initial_failover_version,
                history_shard_count: info.history_shard_count,
                is_connection_enabled: true,
                ..Default::default()
            }],
            next_page_token: Vec::new(),
        }))
    }
}
