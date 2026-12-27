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

use std::collections::{BTreeMap, HashMap};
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
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_meta::cache::{LayeredCacheRegistry, LayeredCacheRegistryBuilder, TableRouteCacheRef};
use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::error::{Error, Result as MetaResult, UnexpectedSnafu};
use common_meta::key::TableMetadataManager;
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
use store_api::storage::{RegionId, TableId};
use table::metadata::{TableInfo, TableInfoBuilder, TableInfoRef, TableMetaBuilder};

use super::*;
use crate::req_convert::insert::RowToRegion;
use crate::write_dispatcher::{EntryNotifications, WriteDispatcher, WriteRetryOptions};

const TABLE_1: TableId = 1;
const TABLE_2: TableId = 2;
const ROW_COLUMN: &str = "a";

struct TableSpec {
    table_id: TableId,
    engine: &'static str,
    table_version: u64,
    /// `(region_number, leader_peer_id)` pairs.
    regions: Vec<(u32, u32)>,
}

struct TestEnv {
    partition_manager: PartitionRuleManagerRef,
    catalog_manager: CatalogManagerRef,
    invalidator: CacheInvalidatorRef,
    table_infos: AHashMap<TableId, TableInfoRef>,
    partition_versions: HashMap<RegionId, u64>,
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
        .partition_key_indices(vec![0])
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
                if index == 0 {
                    RestrictedOp::Lt
                } else {
                    RestrictedOp::GtEq
                },
                Operand::Value(datatypes::value::Value::Int32(10)),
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
    }

    let (partition_manager, catalog_manager, registry) = create_caches(backend.clone());
    let mut partition_versions = HashMap::new();
    for spec in &specs {
        let partition_info = partition_manager
            .find_physical_partition_info(spec.table_id)
            .await
            .unwrap();
        for partition in &partition_info.partitions {
            partition_versions.insert(partition.id, partition.partition_expr_version.unwrap());
        }
    }

    TestEnv {
        partition_manager,
        catalog_manager,
        invalidator: registry.clone(),
        table_infos,
        partition_versions,
    }
}

impl TestEnv {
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
}

#[derive(Clone, Copy, Debug)]
enum Reply {
    Applied,
    RetryablePartial,
    UnknownRetryable,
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
fn retryable_error(region_id: u64) -> Error {
    Error::RetryLater {
        source: BoxedError::new(
            UnexpectedSnafu {
                err_msg: format!("failed region {region_id}"),
            }
            .build(),
        ),
        clean_poisons: false,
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
        if let [Reply::UnknownRetryable] = replies.as_slice() {
            return Err(retryable_error(inserts.requests[0].region_id));
        }
        let mut failures = Vec::new();
        let mut affected_rows = 0usize;
        for (slot, (insert, reply)) in inserts.requests.iter().zip(replies).enumerate() {
            match reply {
                Reply::Applied => {
                    affected_rows += insert.rows.as_ref().map_or(0, |rows| rows.rows.len())
                }
                Reply::RetryablePartial => {
                    assert!(inserts.requests.len() > 1);
                    failures.push((slot, retryable_error(insert.region_id)));
                }
                Reply::UnknownRetryable => panic!("expected a single-entry RPC"),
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

fn prepare_requests(request: RegionRequest) -> Vec<(RegionRequest, EntryNotifications)> {
    vec![(request, Vec::new())]
}

async fn two_regions(second_peer: u32) -> TestEnv {
    create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        regions: vec![(1, 1), (2, second_peer)],
    }])
    .await
}

#[cfg(target_arch = "x86_64")]
#[tokio::test]
async fn test_retained_map_allocations() {
    // Allocation sizes emitted by rustc 1.100.1 (-O --emit=llvm-ir) for
    // HashMap::with_capacity(1), excluding separately allocated strings.
    let mut sequences = HashMap::<u64, u64>::new();
    sequences.insert(1, 2);
    assert!(estimate_map_storage(&sequences).unwrap() >= 84);

    let env = two_regions(1).await;
    let dispatcher = env.dispatcher(
        RecordingHandler::new(vec![]),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    let prepared = dispatcher
        .prepare_first_round(vec![env.request(&[(TABLE_1, 1, 1)])], None)
        .await
        .unwrap();
    let attempt = &prepared.attempts()[0];
    let extensions = &attempt
        .request()
        .header
        .as_ref()
        .unwrap()
        .query_context
        .as_ref()
        .unwrap()
        .extensions;
    assert_eq!(extensions[api::region::ACCEPT_PARTIAL_RESULT], "true");
    let mut plain = attempt.request().clone();
    plain.header = None;
    assert!(
        estimate_request_exclusive_bytes(attempt.request(), 0).unwrap()
            >= estimate_request_exclusive_bytes(&plain, 0).unwrap() + 212 + 25
    );

    let info = &env.table_infos[&TABLE_1];
    let mut plan = build_plan_meta(info, 1).unwrap();
    let policy = build_replay_policy(info);
    let bytes = |plan: &PlanMeta| {
        estimate_record_bytes(attempt.peer(), attempt.attribution(), plan, &policy, 0).unwrap()
    };
    let before = bytes(&plan);
    let metadata = plan.columns[0].schema.mut_metadata();
    assert!(metadata.is_empty());
    metadata.insert("key".into(), "value".into());
    assert!(bytes(&plan) >= before + 212 + 8);
}

#[tokio::test]
async fn test_per_record_limit_precedes_owner_selection() {
    let env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![(RegionId::new(TABLE_1, 1), Reply::UnknownRetryable)]);
    let small = env.request(&[(TABLE_1, 1, 1)]);
    let snapshot = eligible_snapshot(
        &env.partition_manager,
        &prepare_requests(small.clone()),
        &env.table_infos,
    )
    .await
    .unwrap()
    .unwrap();
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    let prepared = dispatcher
        .prepare_first_round(vec![small], None)
        .await
        .unwrap();
    let limit =
        estimate_retained_bytes(&prepared.attempts()[0], &snapshot.tables[&TABLE_1], None).unwrap();
    let dispatcher = env.dispatcher(handler.clone(), &Arc::new(WriteQueueRuntime::new(limit)), 2);

    // Each record fits exactly. Requiring their sum to fit would reject this call.
    let pair = env.request(&[(TABLE_1, 2, 1), (TABLE_1, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(prepare_requests(pair), Some(&env.table_infos), None)
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));

    // Only one record is too large. Legacy must see both in original order
    // with the original envelope, even though capture preparation sorted them.
    let mixed = env.request(&[(TABLE_1, 2, 10), (TABLE_1, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(mixed.clone()),
            Some(&env.table_infos),
            None,
        )
        .await
        .unwrap();
    let PreparedWriteCall::Legacy { writes } = prepared else {
        panic!("oversized sibling must exclude the whole batch")
    };
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].1, mixed);

    let opaque = Arc::new(WriteProgress::with_reservation(1, Arc::new(())));
    let unlimited = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    let prepared = unlimited
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&env.table_infos),
            Some(opaque),
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Legacy { .. }));

    let large = env.request(&[(TABLE_1, 1, 10)]);
    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(large.clone()),
            Some(&env.table_infos),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Legacy { .. }));
    assert_eq!(handler.call_count(), 0);
    dispatcher
        .execute_prepared_write_call(prepared, None, None)
        .await
        .unwrap_err();
    assert_eq!(handler.call_count(), 3);
    assert!(
        handler
            .calls()
            .iter()
            .all(|(_, request)| request.body == large.body)
    );
}

#[tokio::test]
async fn test_close_during_preparation_releases_progress_before_dispatch() {
    let env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime {
        preparation_barrier: Some(tokio::sync::Barrier::new(2)),
        ..WriteQueueRuntime::new(1 << 20)
    });
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let progress = Arc::new(WriteProgress::default());
    let prepare = dispatcher.prepare_write_call(
        prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
        Some(&env.table_infos),
        Some(progress.clone()),
    );
    let (result, ()) = tokio::join!(prepare, async {
        let barrier = runtime.preparation_barrier.as_ref().unwrap();
        barrier.wait().await;
        assert!(Arc::strong_count(&progress) > 1);
        runtime.close();
        barrier.wait().await;
    });
    assert!(matches!(
        result,
        Err(error::Error::WriteQueueUnavailable { .. })
    ));
    assert_eq!(handler.call_count(), 0);
    assert_eq!(Arc::strong_count(&progress), 1);
}

#[tokio::test]
async fn test_routed_ordinals_and_first_error_are_independent_of_peer_grouping() {
    use api::v1::helper::tag_column_schema;
    use api::v1::{RowInsertRequest, RowInsertRequests};

    for second_peer in [1, 2] {
        let env = two_regions(second_peer).await;
        let table = &env.table_infos[&TABLE_1];
        let converter = RowToRegion::new(
            AHashMap::from_iter([(table.name.clone(), table.clone())]),
            Default::default(),
            &env.partition_manager,
        );
        let handler = RecordingHandler::new(vec![
            (RegionId::new(TABLE_1, 1), Reply::RetryablePartial),
            (RegionId::new(TABLE_1, 2), Reply::RetryablePartial),
        ]);
        let dispatcher = env.dispatcher(handler, &Arc::new(WriteQueueRuntime::new(1 << 20)), 2);
        for _ in 0..2 {
            // Start with the higher Region, then split a row group over both.
            let inserts = [vec![20], vec![21, 1], vec![3]]
                .into_iter()
                .map(|values| RowInsertRequest {
                    table_name: table.name.clone(),
                    rows: Some(Rows {
                        schema: vec![tag_column_schema(ROW_COLUMN, ColumnDataType::Int32)],
                        rows: values
                            .into_iter()
                            .map(|value| Row {
                                values: vec![Value {
                                    value_data: Some(ValueData::I32Value(value)),
                                }],
                            })
                            .collect(),
                    }),
                })
                .collect();
            let routed = converter
                .convert(RowInsertRequests { inserts }, false)
                .await
                .unwrap();
            let request = RegionRequest {
                header: None,
                body: Some(Body::Inserts(routed.normal_requests)),
            };
            let PreparedWriteCall::Queue(prepared) = dispatcher
                .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
                .await
                .unwrap()
            else {
                panic!("routed call must select queue");
            };
            let captured = dispatcher.execute_first_round(prepared).await;
            let entries = captured.report.entries();
            assert_eq!(entries.len(), 4);
            for (i, (region, value)) in [(1, 1), (1, 3), (2, 20), (2, 21)].into_iter().enumerate() {
                let entry = &entries[i];
                assert_eq!(entry.ordinal(), i as u32);
                assert_eq!(entry.region_id(), RegionId::new(TABLE_1, region));
                assert_eq!(
                    entry.peer_batch_slot(),
                    if second_peer == 1 {
                        i as u32
                    } else {
                        (i % 2) as u32
                    }
                );
                let Some(Body::Inserts(inserts)) = &entry.request().unwrap().body else {
                    panic!("expected retained insert")
                };
                let rows = inserts.requests[0].rows.as_ref().unwrap();
                assert_eq!(
                    rows.rows[0].values[0].value_data,
                    Some(ValueData::I32Value(value))
                );
            }
            assert!(Arc::ptr_eq(
                &captured.result.unwrap_err(),
                entries[0].error().unwrap()
            ));
        }
    }
}

#[tokio::test]
async fn test_mixed_eligibility_selects_legacy_owner_for_whole_call() {
    let env = create_env(vec![
        TableSpec {
            table_id: TABLE_1,
            engine: MITO2_ENGINE,
            table_version: 5,
            regions: vec![(1, 1)],
        },
        TableSpec {
            table_id: TABLE_2,
            engine: "unsupported_engine",
            table_version: 5,
            regions: vec![(1, 2)],
        },
    ])
    .await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);

    let eligible_only = env.request(&[(TABLE_1, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(eligible_only),
            Some(&env.table_infos),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
    assert_eq!(handler.call_count(), 0);

    let mixed = env.request(&[(TABLE_1, 1, 1), (TABLE_2, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(prepare_requests(mixed), Some(&env.table_infos), None)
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
        regions: vec![(1, 1), (2, 1)],
    }])
    .await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let request = env.request(&[(TABLE_1, 1, 1), (TABLE_1, 2, 1)]);

    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(request.clone()),
            Some(&env.table_infos),
            None,
        )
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
    let attempts = call.attempts();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].ordinal(), 0);
    assert_eq!(attempts[1].ordinal(), 1);
    assert_eq!(attempts[0].region_id(), RegionId::new(TABLE_1, 1));
    assert_eq!(attempts[1].region_id(), RegionId::new(TABLE_1, 2));
    assert_eq!(attempts[0].peer_batch_slot(), 0);
    assert_eq!(attempts[1].peer_batch_slot(), 1);
    assert_eq!(attempts[0].peer(), &peer(1));
    assert_eq!(attempts[1].peer(), &peer(1));
    let empty_planning = AHashMap::default();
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
    assert!(outcome.is_ok());
    assert_eq!(
        handler.call_count(),
        1,
        "one peer batch is sent exactly once"
    );
}

#[tokio::test]
async fn test_queue_owned_call_captures_first_round_without_inline_retry() {
    for max_retries in [0, 3] {
        let env = create_env(vec![TableSpec {
            table_id: TABLE_1,
            engine: MITO2_ENGINE,
            table_version: 5,
            regions: vec![(1, 1)],
        }])
        .await;
        let region = RegionId::new(TABLE_1, 1);
        let handler = RecordingHandler::new(vec![(region, Reply::UnknownRetryable)]);
        let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
        let dispatcher = env.dispatcher(handler.clone(), &runtime, max_retries);

        let prepared = dispatcher
            .prepare_write_call(
                prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
                Some(&env.table_infos),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
        assert_eq!(handler.call_count(), 0);

        let outcome = dispatcher
            .execute_prepared_write_call(prepared, None, None)
            .await;
        assert!(outcome.is_err());
        assert_eq!(
            handler.call_count(),
            1,
            "queue ownership must not run inline retries (max_retries={max_retries})"
        );
    }
}

#[tokio::test]
async fn test_owner_remains_immutable_and_closed_queue_refuses_before_rpc() {
    let env = create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        regions: vec![(1, 1)],
    }])
    .await;
    let region = RegionId::new(TABLE_1, 1);
    let handler = RecordingHandler::new(vec![(region, Reply::UnknownRetryable)]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);

    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&env.table_infos),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
    runtime.close();
    let outcome = dispatcher
        .execute_prepared_write_call(prepared, None, None)
        .await;
    assert!(outcome.is_err());
    assert_eq!(
        handler.call_count(),
        1,
        "selected owner cannot change to inline retry"
    );

    let error = match dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&env.table_infos),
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
    assert_eq!(
        error.to_string(),
        "Write queue closed before any Region write RPC was issued for this insert batch. This batch may be resubmitted."
    );
    assert_eq!(
        handler.call_count(),
        1,
        "closed queue must fail before any Region RPC"
    );
}
