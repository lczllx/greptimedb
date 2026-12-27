// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::error::Error as StdError;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::HashMap as AHashMap;
use api::v1::region::{InsertRequest, InsertRequests, RegionRequest, region_request::Body};
use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnSchema as ProtoColumnSchema, PartitionExprVersion, Row, Rows, Value,
};
use catalog::CatalogManagerRef;
use catalog::information_schema::NoopInformationExtension;
use catalog::kvbackend::KvBackendCatalogManagerBuilder;
use common_error::ext::{BoxedError, ErrorExt, RetryHint, StackError, SubmissionDisposition};
use common_error::status_code::StatusCode;
use common_meta::cache::{LayeredCacheRegistry, LayeredCacheRegistryBuilder, TableRouteCacheRef};
use common_meta::cache_invalidator::{CacheInvalidator, CacheInvalidatorRef, Context};
use common_meta::error::{Error, Result as MetaResult, UnexpectedSnafu};
use common_meta::key::TableMetadataManager;
use common_meta::key::table_route::TableRouteManager;
use common_meta::kv_backend::KvBackendRef;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::node_manager::{
    Datanode, DatanodeManager, DatanodeRef, FlownodeManager, FlownodeRef,
};
use common_meta::peer::Peer;
use common_meta::rpc::router::{Region, RegionRoute};
use common_meta::test_util::MockDatanodeHandler;
use common_query::request::QueryRequest;
use common_recordbatch::SendableRecordBatchStream;
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::{ColumnSchema, SchemaBuilder};
use partition::cache::PartitionInfoCacheRef;
use partition::expr::{Operand, PartitionExpr, RestrictedOp};
use partition::manager::{PartitionRuleManager, PartitionRuleManagerRef};
use session::write_progress::WriteProgress;
use snafu::location;
use store_api::storage::{RegionId, TableId};
use table::metadata::{TableInfo, TableInfoBuilder, TableInfoRef, TableMetaBuilder};

use super::*;
use crate::write_dispatcher::{EntryNotifications, WriteDispatcher, WriteRetryOptions};
use crate::write_queue::ledger::RejectReason;
use crate::write_queue::{FirstRoundOutcome, record::FirstRoundOutcome as RecordOutcome};

const TABLE_1: TableId = 1;
const TABLE_2: TableId = 2;
const ROW_COLUMN: &str = "a";

struct TableSpec {
    table_id: TableId,
    engine: &'static str,
    table_version: u64,
    bump_route_version: bool,
    /// `(region_number, leader_peer_id)` pairs.
    regions: Vec<(u32, u32)>,
}

struct TestEnv {
    backend: KvBackendRef,
    partition_manager: PartitionRuleManagerRef,
    catalog_manager: CatalogManagerRef,
    invalidator: CacheInvalidatorRef,
    registry: Arc<LayeredCacheRegistry>,
    table_infos: AHashMap<TableId, TableInfoRef>,
    partition_versions: HashMap<RegionId, u64>,
    route_versions: HashMap<TableId, u64>,
}

fn peer(id: u32) -> Peer {
    Peer::new(id as u64, format!("peer-{id}"))
}

fn table_info(spec: &TableSpec) -> TableInfo {
    let columns = vec![
        ColumnSchema::new(ROW_COLUMN, ConcreteDataType::int32_datatype(), false),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("b", ConcreteDataType::float64_datatype(), true),
    ];
    let schema = SchemaBuilder::try_from(columns)
        .unwrap()
        .version(123)
        .build()
        .unwrap();
    let meta = TableMetaBuilder::empty()
        .schema(Arc::new(schema))
        .primary_key_indices(vec![0])
        .column_ids(vec![1, 2, 3])
        .next_column_id(4)
        .engine(spec.engine)
        .build()
        .unwrap();
    TableInfoBuilder::default()
        .table_id(spec.table_id)
        .table_version(spec.table_version)
        .name(format!("table_{}", spec.table_id))
        .meta(meta)
        .build()
        .unwrap()
}

fn region_routes(spec: &TableSpec) -> Vec<RegionRoute> {
    spec.regions
        .iter()
        .enumerate()
        .map(|(index, (region_number, peer_id))| {
            let partition_expr = PartitionExpr::new(
                Operand::Column(ROW_COLUMN.to_string()),
                RestrictedOp::Lt,
                Operand::Value(datatypes::value::Value::Int32((index as i32 + 1) * 10)),
            )
            .as_json_str()
            .unwrap();
            RegionRoute {
                region: Region {
                    id: RegionId::new(spec.table_id, *region_number),
                    name: format!("r{region_number}"),
                    attrs: BTreeMap::new(),
                    partition_expr,
                },
                leader_peer: Some(peer(*peer_id)),
                follower_peers: vec![],
                leader_state: None,
                leader_down_since: None,
                write_route_policy: None,
            }
        })
        .collect()
}

fn create_caches(
    backend: KvBackendRef,
) -> (
    PartitionRuleManagerRef,
    CatalogManagerRef,
    Arc<LayeredCacheRegistry>,
) {
    let registry = Arc::new(
        cache::with_default_composite_cache_registry(
            LayeredCacheRegistryBuilder::default()
                .add_cache_registry(cache::build_fundamental_cache_registry(backend.clone())),
        )
        .unwrap()
        .build(),
    );
    let partition_manager = Arc::new(PartitionRuleManager::new(
        backend.clone(),
        registry.get::<TableRouteCacheRef>().unwrap(),
        registry.get::<PartitionInfoCacheRef>().unwrap(),
    ));
    let catalog_manager = KvBackendCatalogManagerBuilder::new(
        Arc::new(NoopInformationExtension),
        backend,
        registry.clone(),
    )
    .build();
    (partition_manager, catalog_manager, registry)
}

async fn update_table_leader(backend: &KvBackendRef, table_id: TableId, new_peer: Peer) {
    let manager = TableRouteManager::new(backend.clone());
    let storage = manager.table_route_storage();
    let current = storage.get_with_raw_bytes(table_id).await.unwrap().unwrap();
    let mut routes = current.region_routes().unwrap().clone();
    for route in &mut routes {
        route.leader_peer = Some(new_peer.clone());
    }
    let updated = current.update(routes).unwrap();
    let (txn, _) = storage
        .build_update_txn(table_id, &current, &updated)
        .unwrap();
    assert!(backend.txn(txn).await.unwrap().succeeded);
}

async fn create_env(specs: Vec<TableSpec>) -> TestEnv {
    let backend: KvBackendRef = Arc::new(MemoryKvBackend::new());
    let metadata_manager = TableMetadataManager::new(backend.clone());
    let mut table_infos = AHashMap::default();
    for spec in &specs {
        let info = table_info(spec);
        table_infos.insert(spec.table_id, Arc::new(info.clone()));
        metadata_manager
            .create_table_metadata(
                info,
                common_meta::key::table_route::TableRouteValue::physical(region_routes(spec)),
                Default::default(),
            )
            .await
            .unwrap();
        if spec.bump_route_version {
            let leader = peer(spec.regions[0].1);
            update_table_leader(&backend, spec.table_id, leader).await;
        }
    }

    let (partition_manager, catalog_manager, registry) = create_caches(backend.clone());
    let mut partition_versions = HashMap::new();
    let mut route_versions = HashMap::new();
    for spec in &specs {
        let (_, route) = partition_manager
            .find_physical_table_route_with_id(spec.table_id)
            .await
            .unwrap();
        route_versions.insert(spec.table_id, route.version());
        let partition_info = partition_manager
            .find_physical_partition_info(spec.table_id)
            .await
            .unwrap();
        for partition in &partition_info.partitions {
            partition_versions.insert(partition.id, partition.partition_expr_version.unwrap());
        }
    }

    TestEnv {
        backend,
        partition_manager,
        catalog_manager,
        invalidator: registry.clone(),
        registry,
        table_infos,
        partition_versions,
        route_versions,
    }
}

impl TestEnv {
    fn planning(&self) -> QueuePlanningInput {
        QueuePlanningInput::new(self.table_infos.clone(), true)
    }

    fn dispatcher(
        &self,
        handler: RecordingHandler,
        runtime: &Arc<WriteQueueRuntime>,
        max_retries: usize,
    ) -> WriteDispatcher {
        let dispatcher = WriteDispatcher::new(
            Arc::new(QueueTestNodeManager::new(handler)),
            self.partition_manager.clone(),
        )
        .with_write_queue(runtime.clone());
        if max_retries == 0 {
            dispatcher
        } else {
            dispatcher.with_retry(
                WriteRetryOptions {
                    max_retries,
                    initial_backoff: Duration::from_millis(1),
                    max_backoff: Duration::from_millis(2),
                    ..Default::default()
                },
                self.catalog_manager.clone(),
                self.invalidator.clone(),
            )
        }
    }

    fn request(&self, entries: &[(TableId, u32, usize)]) -> RegionRequest {
        let requests = entries
            .iter()
            .map(|(table_id, region_number, rows)| {
                let region_id = RegionId::new(*table_id, *region_number);
                let version = self.partition_versions[&region_id];
                InsertRequest {
                    region_id: region_id.as_u64(),
                    partition_expr_version: Some(PartitionExprVersion { value: version }),
                    rows: Some(Rows {
                        schema: vec![ProtoColumnSchema {
                            column_name: ROW_COLUMN.to_string(),
                            datatype: ColumnDataType::Int32 as i32,
                            ..Default::default()
                        }],
                        rows: (0..*rows)
                            .map(|row| Row {
                                values: vec![Value {
                                    value_data: Some(ValueData::I32Value(
                                        (*region_number as i32) * 100 + row as i32,
                                    )),
                                }],
                            })
                            .collect(),
                    }),
                    ..Default::default()
                }
            })
            .collect();
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests { requests })),
        }
    }

    async fn refresh_route_cache(&self, table_id: TableId) {
        self.registry
            .invalidate(
                &Context::default(),
                &[common_meta::instruction::CacheIdent::TableId(table_id)],
            )
            .await
            .unwrap();
    }
}

#[derive(Clone, Copy, Debug)]
enum Reply {
    Applied,
    RetryablePartial,
    TerminalPartial,
    NotSubmittedNonRetryable,
    UnknownRetryable,
    UnadmittableDuplicateSlot,
}

#[derive(Clone)]
struct RecordingHandler {
    replies: Arc<HashMap<u64, Reply>>,
    calls: Arc<Mutex<Vec<(Peer, RegionRequest)>>>,
}

impl RecordingHandler {
    fn new(replies: Vec<(RegionId, Reply)>) -> Self {
        Self {
            replies: Arc::new(
                replies
                    .into_iter()
                    .map(|(region, reply)| (region.as_u64(), reply))
                    .collect(),
            ),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn calls(&self) -> Vec<(Peer, RegionRequest)> {
        self.calls.lock().unwrap().clone()
    }

    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

#[derive(Clone)]
struct QueueTestNodeManager {
    handler: RecordingHandler,
}

impl QueueTestNodeManager {
    fn new(handler: RecordingHandler) -> Self {
        Self { handler }
    }
}

struct QueueTestDatanode {
    peer: Peer,
    handler: RecordingHandler,
}

#[async_trait::async_trait]
impl Datanode for QueueTestDatanode {
    async fn handle_request(
        &self,
        request: Arc<RegionRequest>,
    ) -> MetaResult<api::region::RegionResponse> {
        let request = match Arc::try_unwrap(request) {
            Ok(request) => request,
            Err(shared) => (*shared).clone(),
        };
        self.handler.handle(&self.peer, request).await
    }

    async fn handle_query(&self, request: QueryRequest) -> MetaResult<SendableRecordBatchStream> {
        self.handler.handle_query(&self.peer, request).await
    }
}

#[async_trait::async_trait]
impl DatanodeManager for QueueTestNodeManager {
    async fn datanode(&self, node: &Peer) -> DatanodeRef {
        Arc::new(QueueTestDatanode {
            peer: node.clone(),
            handler: self.handler.clone(),
        })
    }
}

#[async_trait::async_trait]
impl FlownodeManager for QueueTestNodeManager {
    async fn flownode(&self, _node: &Peer) -> FlownodeRef {
        unreachable!("queue tests do not use flownodes")
    }
}

#[derive(Debug, Clone, Copy)]
struct TestTransportError {
    hint: RetryHint,
    disposition: SubmissionDisposition,
}

fn external_error(hint: RetryHint, disposition: SubmissionDisposition) -> Error {
    Error::External {
        source: BoxedError::new(TestTransportError { hint, disposition }),
        location: location!(),
    }
}

impl fmt::Display for TestTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "test transport error")
    }
}

impl StdError for TestTransportError {}

impl ErrorExt for TestTransportError {
    fn status_code(&self) -> StatusCode {
        StatusCode::RegionBusy
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn retry_hint(&self) -> RetryHint {
        self.hint
    }

    fn submission_disposition(&self) -> SubmissionDisposition {
        self.disposition
    }
}

impl StackError for TestTransportError {
    fn debug_fmt(&self, _: usize, _: &mut Vec<String>) {}

    fn next(&self) -> Option<&dyn StackError> {
        None
    }
}

#[async_trait::async_trait]
impl MockDatanodeHandler for RecordingHandler {
    async fn handle(
        &self,
        peer: &Peer,
        request: RegionRequest,
    ) -> MetaResult<api::region::RegionResponse> {
        self.calls
            .lock()
            .unwrap()
            .push((peer.clone(), request.clone()));
        let Some(Body::Inserts(inserts)) = &request.body else {
            panic!("expected insert request");
        };
        let replies = inserts
            .requests
            .iter()
            .map(|insert| {
                let region_id = RegionId::from_u64(insert.region_id);
                *self
                    .replies
                    .get(&region_id.as_u64())
                    .unwrap_or(&Reply::Applied)
            })
            .collect::<Vec<_>>();
        if let Some(reply) = replies.iter().find(|reply| {
            matches!(
                reply,
                Reply::NotSubmittedNonRetryable | Reply::UnknownRetryable
            )
        }) {
            assert_eq!(
                replies.len(),
                1,
                "whole-RPC reply requires a single-entry batch"
            );
            return Err(match reply {
                Reply::NotSubmittedNonRetryable => {
                    external_error(RetryHint::NonRetryable, SubmissionDisposition::NotSubmitted)
                }
                Reply::UnknownRetryable => external_error(
                    RetryHint::Retryable,
                    SubmissionDisposition::PotentiallySubmitted,
                ),
                _ => unreachable!(),
            });
        }

        let mut failures = Vec::new();
        let mut affected_rows = 0usize;
        for (slot, (insert, reply)) in inserts.requests.iter().zip(replies).enumerate() {
            let rows = insert.rows.as_ref().map_or(0, |rows| rows.rows.len());
            match reply {
                Reply::Applied => affected_rows += rows,
                Reply::RetryablePartial => failures.push((
                    slot,
                    external_error(
                        RetryHint::Retryable,
                        SubmissionDisposition::PotentiallySubmitted,
                    ),
                )),
                Reply::TerminalPartial => failures.push((
                    slot,
                    UnexpectedSnafu {
                        err_msg: "terminal entry failure",
                    }
                    .build(),
                )),
                Reply::UnadmittableDuplicateSlot => {
                    failures.push((
                        slot,
                        external_error(
                            RetryHint::Retryable,
                            SubmissionDisposition::PotentiallySubmitted,
                        ),
                    ));
                    failures.push((
                        slot,
                        external_error(
                            RetryHint::Retryable,
                            SubmissionDisposition::PotentiallySubmitted,
                        ),
                    ));
                }
                Reply::NotSubmittedNonRetryable | Reply::UnknownRetryable => unreachable!(),
            }
        }
        if failures.is_empty() {
            Ok(api::region::RegionResponse {
                affected_rows: affected_rows as _,
                extensions: Default::default(),
                metadata: Vec::new(),
                sketch: None,
            })
        } else {
            Err(Error::PartialRegion {
                response: Box::new(api::region::BatchRegionResponse {
                    affected_rows: affected_rows as _,
                    extensions: Default::default(),
                    failures,
                }),
            })
        }
    }

    async fn handle_query(
        &self,
        _: &Peer,
        _: QueryRequest,
    ) -> MetaResult<SendableRecordBatchStream> {
        unreachable!()
    }
}

fn make_runtime(
    max_bytes: u64,
    max_records: u64,
    retry_budget: Duration,
) -> Arc<WriteQueueRuntime> {
    Arc::new(WriteQueueRuntime::new(max_bytes, max_records, retry_budget))
}

fn prepare_requests(request: RegionRequest) -> Vec<(RegionRequest, EntryNotifications)> {
    vec![(request, Vec::new())]
}

#[tokio::test]
async fn test_mixed_eligibility_selects_legacy_owner_for_whole_call() {
    let env = create_env(vec![
        TableSpec {
            table_id: TABLE_1,
            engine: MITO2_ENGINE,
            table_version: 5,
            bump_route_version: false,
            regions: vec![(1, 1)],
        },
        TableSpec {
            table_id: TABLE_2,
            engine: "unsupported_engine",
            table_version: 5,
            bump_route_version: false,
            regions: vec![(1, 2)],
        },
    ])
    .await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = make_runtime(1 << 20, 16, Duration::from_secs(30));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let planning = env.planning();

    let eligible_only = env.request(&[(TABLE_1, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(prepare_requests(eligible_only), Some(&planning), None)
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
    assert_eq!(handler.call_count(), 0);

    let mixed = env.request(&[(TABLE_1, 1, 1), (TABLE_2, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(prepare_requests(mixed), Some(&planning), None)
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Legacy { .. }));
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_preflight_and_metadata_binding_precede_first_rpc() {
    let env = create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        bump_route_version: false,
        regions: vec![(1, 1), (2, 1)],
    }])
    .await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = make_runtime(1 << 20, 16, Duration::from_secs(30));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let planning = env.planning();
    let request = env.request(&[(TABLE_1, 1, 1), (TABLE_1, 2, 1)]);

    let prepared = dispatcher
        .prepare_write_call(prepare_requests(request.clone()), Some(&planning), None)
        .await
        .unwrap();
    assert_eq!(
        handler.call_count(),
        0,
        "preflight must not send a write RPC"
    );
    let PreparedWriteCall::Queue(call) = prepared else {
        panic!("eligible call must select queue ownership");
    };
    let attempts = call.prepared.attempts();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].ordinal(), 0);
    assert_eq!(attempts[1].ordinal(), 1);
    assert_eq!(attempts[0].region_id(), RegionId::new(TABLE_1, 1));
    assert_eq!(attempts[1].region_id(), RegionId::new(TABLE_1, 2));
    assert_eq!(attempts[0].peer_batch_slot(), 0);
    assert_eq!(attempts[1].peer_batch_slot(), 1);
    assert_eq!(attempts[0].peer(), &peer(1));
    assert_eq!(attempts[1].peer(), &peer(1));
    assert_eq!(call.metadata.len(), 2);
    for (index, metadata) in call.metadata.iter().enumerate() {
        let metadata = metadata.as_ref().unwrap();
        assert_eq!(metadata.ordinal as usize, index);
        assert_eq!(metadata.region_id, RegionId::new(TABLE_1, index as u32 + 1));
        assert_eq!(metadata.peer, peer(1));
        assert_eq!(metadata.peer_batch_slot, index as u32);
        assert_eq!(metadata.plan_meta.table.table_id, TABLE_1);
        assert_eq!(
            metadata.plan_meta.route_version,
            env.route_versions[&TABLE_1]
        );
        assert_eq!(metadata.replay_policy.engine, MITO2_ENGINE);
        assert_eq!(metadata.retry_budget, Duration::from_secs(30));
        assert!(matches!(
            metadata.charge,
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes,
                ..
            } if exclusive_bytes > 0 && record_bytes > 0
        ));
    }

    let empty_planning = QueuePlanningInput::new(AHashMap::default(), true);
    let missing = match dispatcher
        .prepare_write_call(
            prepare_requests(request.clone()),
            Some(&empty_planning),
            None,
        )
        .await
    {
        Ok(_) => panic!("missing planning metadata must be rejected"),
        Err(error) => error,
    };
    assert!(
        missing.to_string().contains("missing planning metadata"),
        "unexpected error: {missing}"
    );
    assert_eq!(handler.call_count(), 0);

    let prepared = PreparedWriteCall::Queue(call);
    let outcome = dispatcher
        .execute_prepared_write_call(prepared, None, None)
        .await;
    assert!(outcome.result.is_ok());
    assert_eq!(
        handler.call_count(),
        1,
        "one peer batch is sent exactly once"
    );
    assert!(outcome.queue_handoff.unwrap().candidates.is_empty());
}

#[tokio::test]
async fn test_queue_owned_call_captures_first_round_without_inline_retry() {
    for max_retries in [0, 3] {
        let env = create_env(vec![TableSpec {
            table_id: TABLE_1,
            engine: MITO2_ENGINE,
            table_version: 5,
            bump_route_version: false,
            regions: vec![(1, 1)],
        }])
        .await;
        let region = RegionId::new(TABLE_1, 1);
        let handler = RecordingHandler::new(vec![(region, Reply::RetryablePartial)]);
        let runtime = make_runtime(1 << 20, 16, Duration::from_secs(30));
        let dispatcher = env.dispatcher(handler.clone(), &runtime, max_retries);
        let planning = env.planning();

        let prepared = dispatcher
            .prepare_write_call(
                prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
                Some(&planning),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
        assert_eq!(handler.call_count(), 0);

        let outcome = dispatcher
            .execute_prepared_write_call(prepared, None, None)
            .await;
        assert!(outcome.result.is_err());
        assert_eq!(
            handler.call_count(),
            1,
            "queue ownership must not run inline retries (max_retries={max_retries})"
        );
        let handoff = outcome.queue_handoff.unwrap();
        assert_eq!(handoff.candidates.len(), 1);
        assert_eq!(
            handoff.candidates[0].disposition,
            FirstRoundOutcome::RetryableFailure
        );
        let record = handoff.candidates[0].record();
        assert_eq!(
            record.first_round_outcome(),
            RecordOutcome::RetryableFailure
        );
        assert_eq!(record.retry_hint(), RetryHint::Retryable);
    }
}

#[tokio::test]
async fn test_owner_remains_immutable_and_closed_queue_refuses_before_rpc() {
    let env = create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        bump_route_version: false,
        regions: vec![(1, 1)],
    }])
    .await;
    let region = RegionId::new(TABLE_1, 1);
    let handler = RecordingHandler::new(vec![(region, Reply::RetryablePartial)]);
    let runtime = make_runtime(1 << 20, 16, Duration::from_secs(30));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let planning = env.planning();

    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&planning),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
    runtime.close();
    let outcome = dispatcher
        .execute_prepared_write_call(prepared, None, None)
        .await;
    assert!(outcome.result.is_err());
    assert_eq!(
        handler.call_count(),
        1,
        "selected owner cannot change to inline retry"
    );
    assert_eq!(outcome.queue_handoff.unwrap().candidates.len(), 1);

    let error = match dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&planning),
            None,
        )
        .await
    {
        Ok(_) => panic!("closed queue must reject queue ownership"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        crate::error::Error::WriteQueueUnavailable { .. }
    ));
    assert_eq!(error.retry_hint(), RetryHint::Retryable);
    assert!(
        error
            .to_string()
            .contains("resubmit the whole write request")
    );
    assert_eq!(
        handler.call_count(),
        1,
        "closed queue must fail before any Region RPC"
    );
}

#[tokio::test]
async fn test_rejected_candidate_does_not_retry_or_block_independent_candidates() {
    let env = create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        bump_route_version: false,
        regions: vec![(1, 1), (2, 1), (3, 1)],
    }])
    .await;
    let region_1 = RegionId::new(TABLE_1, 1);
    let region_2 = RegionId::new(TABLE_1, 2);
    let region_3 = RegionId::new(TABLE_1, 3);
    let handler = RecordingHandler::new(vec![
        (region_1, Reply::Applied),
        (region_2, Reply::RetryablePartial),
        (region_3, Reply::RetryablePartial),
    ]);
    let runtime = make_runtime(1 << 20, 1, Duration::from_secs(30));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 3);
    let planning = env.planning();
    let progress = Arc::new(WriteProgress::default());

    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 2), (TABLE_1, 2, 1), (TABLE_1, 3, 1)])),
            Some(&planning),
            Some(progress.clone()),
        )
        .await
        .unwrap();
    let PreparedWriteCall::Queue(call) = prepared else {
        panic!("eligible call must select queue ownership");
    };
    assert_eq!(handler.call_count(), 0);
    assert!(
        runtime.retained_bytes() > 0,
        "shared progress is reserved before execute"
    );

    let outcome = dispatcher
        .execute_prepared_write_call(PreparedWriteCall::Queue(call), None, Some(progress.clone()))
        .await;
    assert!(outcome.result.is_err());
    assert_eq!(
        handler.call_count(),
        1,
        "one peer batch once, no inline retry"
    );
    assert_eq!(progress.written(), 2, "applied rows counted exactly once");
    assert_eq!(
        Arc::strong_count(&progress),
        2,
        "candidate retains shared progress"
    );

    let mut handoff = outcome.queue_handoff.unwrap();
    assert_eq!(handoff.candidates.len(), 1);
    let candidate = &handoff.candidates[0];
    assert_eq!(candidate.ordinal, 1);
    assert_eq!(candidate.region_id, region_2);
    assert_eq!(candidate.disposition, FirstRoundOutcome::RetryableFailure);
    let record = candidate.record();
    assert_eq!(record.first_round_ordinal(), 1);
    assert_eq!(record.region_id(), region_2);
    assert_eq!(record.attribution().row_count(), 1);
    assert_eq!(record.shared_charges().len(), 1);
    assert!(runtime.retained_bytes() > 0);

    assert_eq!(handoff.rejections.len(), 1);
    let rejection = &handoff.rejections[0];
    assert_eq!(rejection.ordinal, 2);
    assert_eq!(rejection.region_id, region_3);
    assert_eq!(rejection.disposition, FirstRoundOutcome::RetryableFailure);
    assert!(matches!(
        rejection.reason,
        CandidateRejectionReason::Budget(RejectReason::FullRecords)
    ));

    drop(handoff.candidates.pop());
    drop(handoff);
    assert_eq!(runtime.retained_bytes(), 0);
    assert_eq!(runtime.retained_records(), 0);
    assert_eq!(Arc::strong_count(&progress), 1);
}

#[tokio::test]
async fn test_candidate_uses_original_ordinal_metadata_and_typed_evidence() {
    let env = create_env(vec![
        TableSpec {
            table_id: TABLE_1,
            engine: MITO2_ENGINE,
            table_version: 5,
            bump_route_version: false,
            regions: vec![(1, 1)],
        },
        TableSpec {
            table_id: TABLE_2,
            engine: MITO_ENGINE,
            table_version: 7,
            bump_route_version: true,
            regions: vec![(1, 1)],
        },
    ])
    .await;
    let region_1 = RegionId::new(TABLE_1, 1);
    let region_2 = RegionId::new(TABLE_2, 1);
    let handler = RecordingHandler::new(vec![
        (region_1, Reply::Applied),
        (region_2, Reply::RetryablePartial),
    ]);
    let runtime = make_runtime(1 << 20, 16, Duration::from_secs(45));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let mut planning = env.planning();
    let expected_request = env.request(&[(TABLE_1, 1, 1), (TABLE_2, 1, 1)]);
    let progress = Arc::new(WriteProgress::default());

    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(expected_request.clone()),
            Some(&planning),
            Some(progress.clone()),
        )
        .await
        .unwrap();
    let PreparedWriteCall::Queue(call) = prepared else {
        panic!("eligible call must select queue ownership");
    };
    let attempts = call.prepared.attempts();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].region_id(), region_1);
    assert_eq!(attempts[1].region_id(), region_2);
    assert_eq!(attempts[0].peer_batch_slot(), 0);
    assert_eq!(attempts[1].peer_batch_slot(), 1);

    // Replace planning metadata and mutate the routed leader after preparation.
    for spec in [(TABLE_1, 99, 6), (TABLE_2, 99, 8)] {
        let mut updated = (*planning.tables[&spec.0]).clone();
        updated.ident.version = spec.2;
        planning.tables.insert(spec.0, Arc::new(updated));
        update_table_leader(&env.backend, spec.0, peer(spec.1)).await;
        env.refresh_route_cache(spec.0).await;
    }

    let calls_before = handler.call_count();
    let outcome = dispatcher
        .execute_prepared_write_call(PreparedWriteCall::Queue(call), None, Some(progress.clone()))
        .await;
    assert!(outcome.result.is_err());
    assert_eq!(
        handler.call_count(),
        calls_before + 1,
        "same original peer batch"
    );
    assert_eq!(handler.calls().last().unwrap().0, peer(1));
    assert_eq!(progress.written(), 1, "applied row counted once");
    let mut handoff = outcome.queue_handoff.unwrap();
    assert_eq!(handoff.candidates.len(), 1);
    let mut candidate = handoff.candidates.remove(0);
    assert_eq!(candidate.ordinal, 1);
    assert_eq!(candidate.region_id, region_2);
    assert_eq!(candidate.disposition, FirstRoundOutcome::RetryableFailure);
    {
        let record = candidate.record();
        assert_eq!(record.first_round_ordinal(), 1);
        assert_eq!(record.peer_batch_slot(), 1);
        assert_eq!(record.first_peer(), &peer(1));
        assert_eq!(record.plan_meta().table.table_id, TABLE_2);
        assert_eq!(record.plan_meta().table.version, 7);
        assert_eq!(
            record.plan_meta().route_version,
            env.route_versions[&TABLE_2]
        );
        assert_eq!(
            record.plan_meta().columns.len(),
            3,
            "original table schema is retained"
        );
        let ids = record
            .plan_meta()
            .columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![1, 2, 3]);
        assert_eq!(record.replay_policy().engine, MITO_ENGINE);
        assert_eq!(record.retry_budget(), Duration::from_secs(45));
        assert_eq!(
            record.first_round_outcome(),
            RecordOutcome::RetryableFailure
        );
        assert_eq!(record.retry_hint(), RetryHint::Retryable);
        assert_eq!(record.attribution().row_count(), 1);
    }
    let charge = runtime.budget.reserve(0).unwrap();
    let retained = candidate.record.retain_request(charge).unwrap();
    let Some(Body::Inserts(inserts)) = &retained.request().body else {
        panic!("retained request must be an insert");
    };
    let Some(Body::Inserts(expected)) = &expected_request.body else {
        panic!("expected request must be an insert");
    };
    assert_eq!(inserts.requests[0], expected.requests[1]);
    drop(retained);
    drop(handoff);
    drop(candidate);
    assert_eq!(runtime.retained_bytes(), 0);
    assert_eq!(runtime.retained_records(), 0);
    assert_eq!(Arc::strong_count(&progress), 1);

    // Typed transport evidence and non-candidate dispositions.
    let env = create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        bump_route_version: false,
        regions: vec![(1, 2), (2, 3), (3, 4), (4, 5)],
    }])
    .await;
    let regions = (1..=4)
        .map(|region| RegionId::new(TABLE_1, region))
        .collect::<Vec<_>>();
    let handler = RecordingHandler::new(vec![
        (regions[0], Reply::NotSubmittedNonRetryable),
        (regions[1], Reply::UnknownRetryable),
        (regions[2], Reply::TerminalPartial),
        (regions[3], Reply::UnadmittableDuplicateSlot),
    ]);
    let runtime = make_runtime(1 << 20, 16, Duration::from_secs(30));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let planning = env.planning();
    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[
                (TABLE_1, 1, 1),
                (TABLE_1, 2, 1),
                (TABLE_1, 3, 1),
                (TABLE_1, 4, 1),
            ])),
            Some(&planning),
            None,
        )
        .await
        .unwrap();
    let outcome = dispatcher
        .execute_prepared_write_call(prepared, None, None)
        .await;
    assert!(outcome.result.is_err());
    assert_eq!(handler.call_count(), 4, "each peer batch sent once");
    let handoff = outcome.queue_handoff.unwrap();
    assert!(handoff.rejections.is_empty());
    assert_eq!(handoff.candidates.len(), 2);
    assert_eq!(handoff.candidates[0].ordinal, 0);
    assert_eq!(
        handoff.candidates[0].disposition,
        FirstRoundOutcome::NotSubmitted
    );
    let not_submitted = handoff.candidates[0].record();
    assert_eq!(
        not_submitted.first_round_outcome(),
        RecordOutcome::NotSubmitted
    );
    assert_eq!(not_submitted.retry_hint(), RetryHint::NonRetryable);
    assert_eq!(not_submitted.region_id(), regions[0]);
    assert_eq!(handoff.candidates[1].ordinal, 1);
    assert_eq!(
        handoff.candidates[1].disposition,
        FirstRoundOutcome::Unknown
    );
    let unknown = handoff.candidates[1].record();
    assert_eq!(unknown.first_round_outcome(), RecordOutcome::Unknown);
    assert_eq!(unknown.retry_hint(), RetryHint::Retryable);
    assert_eq!(unknown.region_id(), regions[1]);
    drop(handoff);
    assert_eq!(runtime.retained_bytes(), 0);
    assert_eq!(runtime.retained_records(), 0);
}
