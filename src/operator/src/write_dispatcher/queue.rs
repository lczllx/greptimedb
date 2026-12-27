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

//! Whole-call write queue eligibility and retry ownership.
//!
//! Eligibility and planning metadata are fixed before the first Write RPC.
//! An eligible call selects queue ownership exactly once and then executes only
//! the PR2b first-round capture path. Ineligible calls use the existing legacy
//! dispatcher unchanged. Queue ownership returns the first-round result
//! without attempting admission or retry.

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ahash::HashMap as AHashMap;
use api::v1::SemanticType;
use api::v1::region::{
    InsertRequest as RegionInsertRequest, InsertRequests, RegionRequest, region_request::Body,
};
use api::v1::{
    ColumnDataTypeExtension, ColumnSchema as ProtoColumnSchema, JsonValue, QueryContext, Row, Rows,
    Value, column_data_type_extension::TypeExt, json_value::Value as ProtoJsonValue,
    value::ValueData,
};
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_meta::error::Error as MetaError;
use common_meta::error::Result as MetaResult;
use common_meta::peer::Peer;
use common_meta::peer::PeerRef;
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::ColumnDefaultConstraint;
use datatypes::value::Value as DatatypesValue;
use partition::manager::PartitionRuleManager;
use session::write_progress::WriteProgress;
use snafu::ResultExt;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metric_engine_consts::{
    MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING, PRIMARY_KEY_ENCODING,
};
use store_api::mito_engine_options::APPEND_MODE_KEY;
use store_api::storage::{RegionId, TableId};
use table::metadata::{TableInfoRef, TableType};

use super::capture::{PreparedAttempt, PreparedFirstRound};
use super::{EntryNotifications, WriteDispatcher};
use crate::error::{self, RequestRegionSnafu, UnexpectedSnafu, WriteQueueUnavailableSnafu};
use crate::write_dispatcher::WriteAttribution;
use crate::write_queue::record::{
    ColumnCompatibility, FlowDecision, PlanMeta, ReplayPolicy, SharedCharge,
};
use crate::write_queue::{
    COMPLETION_STATE_ALLOWANCE, ChargeGuard, RECORD_STATE_ALLOWANCE, REQUEST_HANDLE_ALLOWANCE,
};

/// Internal, default-disabled write queue runtime state.
pub(crate) struct WriteQueueRuntime {
    max_bytes: u64,
    open: AtomicBool,
    #[cfg(test)]
    preparation_barrier: Option<tokio::sync::Barrier>,
}

impl WriteQueueRuntime {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            open: AtomicBool::new(true),
            #[cfg(test)]
            preparation_barrier: None,
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn close(&self) {
        self.open.store(false, Ordering::Release);
    }
}

/// The immutable retry owner selected before the first Write RPC.
pub(crate) enum PreparedWriteCall {
    Legacy {
        writes: Vec<(PeerRef, RegionRequest, EntryNotifications)>,
    },
    Queue(PreparedFirstRound),
}

struct RegionExpectation {
    partition_expr_version: u64,
    leader_peer: Peer,
}

struct TablePlanSnapshot {
    info: TableInfoRef,
    route_version: u64,
    regions: HashMap<RegionId, RegionExpectation>,
}

struct QueueCallSnapshot {
    tables: HashMap<TableId, TablePlanSnapshot>,
    attempt_count: usize,
}

impl WriteDispatcher {
    /// Selects one retry owner for this insert batch before any Region write RPC.
    pub(crate) async fn prepare_write_call(
        &self,
        requests: Vec<(RegionRequest, EntryNotifications)>,
        planning: Option<&AHashMap<TableId, TableInfoRef>>,
        progress: Option<Arc<WriteProgress>>,
    ) -> error::Result<PreparedWriteCall> {
        let (Some(runtime), Some(planning)) = (self.queue.as_ref(), planning) else {
            return self.prepare_legacy_write_call(requests).await;
        };
        if requests.is_empty()
            || requests
                .iter()
                .any(|(_, notifications)| !notifications.is_empty())
        {
            return self.prepare_legacy_write_call(requests).await;
        }

        let Some(snapshot) =
            eligible_snapshot(&self.partition_manager, &requests, planning).await?
        else {
            return self.prepare_legacy_write_call(requests).await;
        };

        // Routing expands rows through a hash map. Sort within each envelope
        // before capture assigns ordinals. Equal Region IDs keep input order.
        // Keep the original slots and headers for a possible legacy dispatch.
        let mut requests = requests;
        let mut slots = Vec::with_capacity(snapshot.attempt_count);
        let mut ordered = Vec::with_capacity(requests.len());
        for (request, _) in &mut requests {
            let Some(Body::Inserts(inserts)) = &mut request.body else {
                return Err(inconsistent_metadata("expected insert envelope"));
            };
            let mut entries = inserts.requests.iter_mut().collect::<Vec<_>>();
            entries.sort_by_key(|entry| entry.region_id);
            let mut batch = Vec::with_capacity(entries.len());
            for entry in entries {
                batch.push(std::mem::take(entry));
                slots.push(entry);
            }
            ordered.push(RegionRequest {
                header: request.header.clone(),
                body: Some(Body::Inserts(InsertRequests { requests: batch })),
            });
        }
        let prepared = self
            .prepare_first_round(ordered, progress.clone())
            .await
            .context(RequestRegionSnafu)?;
        #[cfg(test)]
        if let Some(barrier) = &runtime.preparation_barrier {
            barrier.wait().await;
            barrier.wait().await;
        }

        if !records_fit(&prepared, &snapshot, progress.as_deref(), runtime.max_bytes)? {
            for (slot, request) in slots.into_iter().zip(prepared.into_requests()) {
                let Some(Body::Inserts(mut inserts)) = request.body else {
                    return Err(inconsistent_metadata("expected prepared insert"));
                };
                *slot = inserts
                    .requests
                    .pop()
                    .ok_or_else(|| inconsistent_metadata("missing prepared insert"))?;
            }
            return self.prepare_legacy_write_call(requests).await;
        }
        if !runtime.open.load(Ordering::Acquire) {
            return WriteQueueUnavailableSnafu.fail();
        }
        Ok(PreparedWriteCall::Queue(prepared))
    }

    async fn prepare_legacy_write_call(
        &self,
        requests: Vec<(RegionRequest, EntryNotifications)>,
    ) -> error::Result<PreparedWriteCall> {
        let writes = self.prepare_with(requests).await?;
        Ok(PreparedWriteCall::Legacy { writes })
    }

    /// Executes one prepared call through its fixed retry owner.
    pub(crate) async fn execute_prepared_write_call(
        &self,
        prepared: PreparedWriteCall,
        cancellation: Option<&tokio_util::sync::CancellationToken>,
        progress: Option<Arc<WriteProgress>>,
    ) -> MetaResult<api::region::RegionResponse> {
        match prepared {
            PreparedWriteCall::Legacy { writes } => {
                self.execute_with_progress(writes, None, cancellation, progress)
                    .await
            }
            PreparedWriteCall::Queue(call) => {
                let captured = self.execute_first_round(call).await;
                drop(captured.report);
                into_meta_result(captured.result)
            }
        }
    }
}

async fn eligible_snapshot(
    partition_manager: &PartitionRuleManager,
    requests: &[(RegionRequest, EntryNotifications)],
    planning: &AHashMap<TableId, TableInfoRef>,
) -> error::Result<Option<QueueCallSnapshot>> {
    let mut region_requests = HashMap::<TableId, HashMap<RegionId, u64>>::new();
    let mut attempt_count = 0usize;
    for (request, _) in requests {
        let Some(Body::Inserts(inserts)) = &request.body else {
            return Ok(None);
        };
        if inserts.requests.is_empty() {
            return Ok(None);
        }
        for insert in &inserts.requests {
            let region_id = RegionId::from_u64(insert.region_id);
            let table_id = region_id.table_id();
            let Some(info) = planning.get(&table_id) else {
                return Err(inconsistent_metadata(format!(
                    "missing planning metadata for table {table_id}"
                )));
            };
            if info.ident.table_id != table_id || !eligible_table(info) || !eligible_schema(info) {
                return Ok(None);
            }
            let Some(version) = insert
                .partition_expr_version
                .as_ref()
                .map(|version| version.value)
            else {
                return Ok(None);
            };
            if let Some(existing) = region_requests
                .entry(table_id)
                .or_default()
                .insert(region_id, version)
                && existing != version
            {
                return Ok(None);
            }
            attempt_count = attempt_count
                .checked_add(1)
                .ok_or_else(|| inconsistent_metadata("attempt count overflow"))?;
        }
    }
    if attempt_count == 0 {
        return Ok(None);
    }

    let mut tables = HashMap::with_capacity(region_requests.len());
    for (table_id, regions) in region_requests {
        let Some(info) = planning.get(&table_id).cloned() else {
            return Err(inconsistent_metadata(format!(
                "missing planning metadata for table {table_id}"
            )));
        };
        let Ok((physical_id, route)) = partition_manager
            .find_physical_table_route_with_id(table_id)
            .await
        else {
            return Ok(None);
        };
        let Ok(partition_info) = partition_manager
            .find_physical_partition_info(table_id)
            .await
        else {
            return Ok(None);
        };
        if partition_info.route_version != route.version() {
            return Ok(None);
        }
        let mut expectations = HashMap::with_capacity(regions.len());
        for (region_id, version) in regions {
            let number = region_id.region_number();
            let Some(partition) = partition_info
                .partitions
                .iter()
                .find(|partition| partition.id.region_number() == number)
            else {
                return Ok(None);
            };
            if partition.id.table_id() != physical_id
                || partition.partition_expr.is_none()
                || partition.partition_expr_version != Some(version)
            {
                return Ok(None);
            }
            let Some(route_region) = route
                .region_routes
                .iter()
                .find(|route_region| route_region.region.id.region_number() == number)
            else {
                return Ok(None);
            };
            if route_region.region.id.table_id() != physical_id {
                return Ok(None);
            }
            let Some(leader_peer) = route_region.leader_peer.clone() else {
                return Ok(None);
            };
            expectations.insert(
                region_id,
                RegionExpectation {
                    partition_expr_version: version,
                    leader_peer,
                },
            );
        }
        tables.insert(
            table_id,
            TablePlanSnapshot {
                info,
                route_version: route.version(),
                regions: expectations,
            },
        );
    }
    Ok(Some(QueueCallSnapshot {
        tables,
        attempt_count,
    }))
}

fn eligible_table(info: &TableInfoRef) -> bool {
    if info.table_type != TableType::Base
        || info.is_physical_table()
        || info.is_ttl_instant_table()
        || info.has_sparse_primary_key_option()
    {
        return false;
    }
    if !matches!(info.meta.engine.as_str(), MITO_ENGINE | MITO2_ENGINE) {
        return false;
    }
    let extra = &info.meta.options.extra_options;
    if extra
        .get(APPEND_MODE_KEY)
        .is_some_and(|value| value.parse::<bool>() != Ok(false))
    {
        return false;
    }
    for key in [
        PRIMARY_KEY_ENCODING,
        MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING,
    ] {
        if extra
            .get(key)
            .is_some_and(|encoding| !encoding.eq_ignore_ascii_case("dense"))
        {
            return false;
        }
    }
    true
}

fn eligible_schema(info: &TableInfoRef) -> bool {
    let Some(ids) = info.name_to_ids() else {
        return false;
    };
    let schema = &info.meta.schema;
    let columns = schema.column_schemas();
    if ids.len() != columns.len() || columns.iter().any(|column| !ids.contains_key(&column.name)) {
        return false;
    }
    columns.iter().all(|column| {
        eligible_column_type(&column.data_type)
            && matches!(
                column.default_constraint(),
                None | Some(ColumnDefaultConstraint::Value(DatatypesValue::Null))
            )
    })
}

fn eligible_column_type(data_type: &ConcreteDataType) -> bool {
    match data_type {
        ConcreteDataType::Null(_)
        | ConcreteDataType::Boolean(_)
        | ConcreteDataType::Int8(_)
        | ConcreteDataType::Int16(_)
        | ConcreteDataType::Int32(_)
        | ConcreteDataType::Int64(_)
        | ConcreteDataType::UInt8(_)
        | ConcreteDataType::UInt16(_)
        | ConcreteDataType::UInt32(_)
        | ConcreteDataType::UInt64(_)
        | ConcreteDataType::Float32(_)
        | ConcreteDataType::Float64(_)
        | ConcreteDataType::Decimal128(_)
        | ConcreteDataType::Binary(_)
        | ConcreteDataType::String(_)
        | ConcreteDataType::Date(_)
        | ConcreteDataType::Timestamp(_)
        | ConcreteDataType::Time(_)
        | ConcreteDataType::Duration(_)
        | ConcreteDataType::Interval(_)
        | ConcreteDataType::Vector(_) => true,
        ConcreteDataType::Json(json) => !json.is_json2(),
        ConcreteDataType::List(_)
        | ConcreteDataType::Dictionary(_)
        | ConcreteDataType::Struct(_) => false,
    }
}

fn build_plan_meta(info: &TableInfoRef, route_version: u64) -> Option<PlanMeta> {
    let ids = info.name_to_ids()?;
    let schema = &info.meta.schema;
    let mut columns = Vec::with_capacity(schema.column_schemas().len());
    for (index, column) in schema.column_schemas().iter().enumerate() {
        let semantic_type = if schema.timestamp_index() == Some(index) {
            SemanticType::Timestamp
        } else if info.meta.primary_key_indices.contains(&index) {
            SemanticType::Tag
        } else {
            SemanticType::Field
        };
        columns.push(ColumnCompatibility {
            column_id: *ids.get(&column.name)?,
            schema: column.clone(),
            semantic_type,
        });
    }
    Some(PlanMeta {
        table: info.ident.clone(),
        route_version,
        columns,
    })
}

fn build_replay_policy(info: &TableInfoRef) -> ReplayPolicy {
    ReplayPolicy {
        engine: info.meta.engine.clone(),
        append_mode: false,
        instant_ttl: false,
        primary_key_encoding: PrimaryKeyEncoding::Dense,
        flow_decision: FlowDecision::NonFlow,
    }
}

fn records_fit(
    prepared: &PreparedFirstRound,
    snapshot: &QueueCallSnapshot,
    progress: Option<&WriteProgress>,
    max_bytes: u64,
) -> error::Result<bool> {
    let attempts = prepared.attempts();
    if attempts.len() != snapshot.attempt_count {
        return Err(inconsistent_metadata(format!(
            "prepared {} attempts for {} eligible regions",
            attempts.len(),
            snapshot.attempt_count
        )));
    }

    for (index, attempt) in attempts.iter().enumerate() {
        if attempt.ordinal() as usize != index {
            return Err(inconsistent_metadata(format!(
                "attempt at position {index} carries ordinal {}",
                attempt.ordinal()
            )));
        }
        let table_id = attempt.region_id().table_id();
        let table = snapshot
            .tables
            .get(&table_id)
            .ok_or_else(|| inconsistent_metadata("prepared attempt has no planning table"))?;
        let expectation = table
            .regions
            .get(&attempt.region_id())
            .ok_or_else(|| inconsistent_metadata("prepared attempt has no region plan"))?;
        if !same_peer(attempt.peer(), &expectation.leader_peer) {
            return Err(inconsistent_metadata(format!(
                "prepared attempt {} peer does not match the planning route leader",
                attempt.ordinal()
            )));
        }
        validate_prepared_request(
            attempt.request(),
            attempt.region_id(),
            expectation.partition_expr_version,
        )?;

        // Check an otherwise empty queue for each record independently.
        // Contention between records belongs to admission.
        if !estimate_retained_bytes(attempt, table, progress)
            .is_some_and(|bytes| bytes <= max_bytes)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn estimate_retained_bytes(
    attempt: &PreparedAttempt,
    table: &TablePlanSnapshot,
    progress: Option<&WriteProgress>,
) -> Option<u64> {
    let shared = match progress {
        Some(progress) if progress.has_opaque_attachments() => return None,
        Some(_) => shared_progress_bytes()?,
        None => 0,
    };
    let shared_len = usize::from(progress.is_some());
    let request = estimate_request_exclusive_bytes(attempt.request(), shared_len)?;
    let record = estimate_record_bytes(
        attempt.peer(),
        attempt.attribution(),
        &build_plan_meta(&table.info, table.route_version)?,
        &build_replay_policy(&table.info),
        shared_len,
    )?;
    request
        .checked_add(record)?
        .checked_add(shared)?
        .checked_add(REQUEST_HANDLE_ALLOWANCE)?
        .checked_add(RECORD_STATE_ALLOWANCE)?
        .checked_add(COMPLETION_STATE_ALLOWANCE)
}

fn validate_prepared_request(
    request: &RegionRequest,
    region_id: RegionId,
    partition_expr_version: u64,
) -> error::Result<()> {
    let Some(Body::Inserts(inserts)) = &request.body else {
        return Err(inconsistent_metadata(
            "prepared attempt is not an insert request".to_string(),
        ));
    };
    let [insert] = inserts.requests.as_slice() else {
        return Err(inconsistent_metadata(
            "prepared attempt is not a single-region insert".to_string(),
        ));
    };
    if RegionId::from_u64(insert.region_id) != region_id
        || insert
            .partition_expr_version
            .as_ref()
            .map(|version| version.value)
            != Some(partition_expr_version)
    {
        return Err(inconsistent_metadata(
            "prepared attempt request does not match its planning target".to_string(),
        ));
    }
    Ok(())
}

fn inconsistent_metadata(detail: impl Into<String>) -> error::Error {
    UnexpectedSnafu {
        violated: detail.into(),
    }
    .build()
}

fn same_peer(left: &Peer, right: &Peer) -> bool {
    left.id == right.id && left.addr == right.addr
}

fn into_meta_result(
    result: std::result::Result<api::region::RegionResponse, Arc<MetaError>>,
) -> MetaResult<api::region::RegionResponse> {
    result.map_err(|error| match Arc::try_unwrap(error) {
        Ok(error) => error,
        Err(shared) => MetaError::BatchRequest { source: shared },
    })
}

fn shared_progress_bytes() -> Option<u64> {
    size_of::<WriteProgress>()
        .checked_add(2 * size_of::<usize>())?
        .checked_add(size_of::<ChargeGuard>())?
        .checked_add(2 * size_of::<usize>())
        .and_then(|bytes| u64::try_from(bytes).ok())
}

fn estimate_record_bytes(
    peer: &Peer,
    attribution: &WriteAttribution,
    plan_meta: &PlanMeta,
    replay_policy: &ReplayPolicy,
    shared_len: usize,
) -> Option<u64> {
    let mut total = u64::try_from(peer.addr.capacity()).ok()?;
    total = add(
        total,
        u64::try_from(
            plan_meta
                .columns
                .capacity()
                .checked_mul(size_of::<ColumnCompatibility>())?,
        )
        .ok()?,
    )?;
    for column in &plan_meta.columns {
        total = add(total, u64::try_from(column.schema.name.capacity()).ok()?)?;
        total = add(total, estimate_string_map(column.schema.metadata())?)?;
    }
    total = add(total, u64::try_from(replay_policy.engine.capacity()).ok()?)?;
    total = add(
        total,
        u64::try_from(attribution.retained_span_bytes()).ok()?,
    )?;
    total = add(
        total,
        u64::try_from(shared_len.checked_mul(size_of::<SharedCharge>())?).ok()?,
    )?;
    Some(total)
}

fn add(left: u64, right: u64) -> Option<u64> {
    left.checked_add(right)
}

fn estimate_string_map(map: &HashMap<String, String>) -> Option<u64> {
    let mut total = estimate_map_storage(map)?;
    for (key, value) in map {
        total = add(total, u64::try_from(key.capacity()).ok()?)?;
        total = add(total, u64::try_from(value.capacity()).ok()?)?;
    }
    Some(total)
}

/// Rust 1.100.1 std HashMap uses hashbrown. A clone preserves the bucket
/// count. Draining it restores the full usable capacity even when tombstones
/// reduce the original map's reported capacity. Neither operation changes
/// the retained map or its strings.
fn estimate_map_storage<K: Clone, V: Clone>(map: &HashMap<K, V>) -> Option<u64> {
    let mut probe = map.clone();
    drop(probe.drain());
    let capacity = probe.capacity();
    if capacity == 0 {
        return Some(0);
    }
    // The usable capacity is 3/4 or 7/8 of a power of two. Control bytes
    // start at a group boundary and end with one replicated group. The
    // widest group in this toolchain is a 128-bit SIMD vector.
    let buckets = capacity.checked_next_power_of_two()?;
    let group = size_of::<u128>();
    let data = buckets.checked_mul(size_of::<(K, V)>())?;
    let controls = data.checked_next_multiple_of(group)?;
    u64::try_from(controls.checked_add(buckets)?.checked_add(group)?).ok()
}

fn estimate_request_exclusive_bytes(request: &RegionRequest, shared_len: usize) -> Option<u64> {
    let inline = size_of::<RegionRequest>().checked_add(2 * size_of::<usize>())?;
    let shared_vec = shared_len.checked_mul(size_of::<SharedCharge>())?;
    let mut total = u64::try_from(inline.checked_add(shared_vec)?).ok()?;
    if let Some(header) = &request.header {
        total = add(total, u64::try_from(header.dbname.capacity()).ok()?)?;
        total = add(total, estimate_string_map(&header.tracing_context)?)?;
        if let Some(query) = &header.query_context {
            total = add_query_context(query, total)?;
        }
    }
    match &request.body {
        Some(Body::Inserts(inserts)) => {
            total = add_insert_requests(inserts, total)?;
        }
        _ => return None,
    }
    Some(total)
}

fn add_query_context(query: &QueryContext, mut total: u64) -> Option<u64> {
    total = add(total, u64::try_from(query.current_catalog.capacity()).ok()?)?;
    total = add(total, u64::try_from(query.current_schema.capacity()).ok()?)?;
    total = add(total, u64::try_from(query.timezone.capacity()).ok()?)?;
    total = add(total, estimate_string_map(&query.extensions)?)?;
    if let Some(snapshot) = &query.snapshot_seqs {
        total = add(total, estimate_map_storage(&snapshot.sst_min_sequences)?)?;
        total = add(total, estimate_map_storage(&snapshot.snapshot_seqs)?)?;
    }
    Some(total)
}

fn add_insert_requests(inserts: &InsertRequests, mut total: u64) -> Option<u64> {
    total = add(
        total,
        u64::try_from(
            inserts
                .requests
                .capacity()
                .checked_mul(size_of::<RegionInsertRequest>())?,
        )
        .ok()?,
    )?;
    for insert in &inserts.requests {
        if let Some(rows) = &insert.rows {
            total = add_rows(rows, total)?;
        }
    }
    Some(total)
}

fn add_rows(rows: &Rows, mut total: u64) -> Option<u64> {
    total = add(
        total,
        u64::try_from(
            rows.schema
                .capacity()
                .checked_mul(size_of::<ProtoColumnSchema>())?,
        )
        .ok()?,
    )?;
    for schema in &rows.schema {
        total = add_columnschema(schema, total)?;
    }
    total = add(
        total,
        u64::try_from(rows.rows.capacity().checked_mul(size_of::<Row>())?).ok()?,
    )?;
    for row in &rows.rows {
        total = add(
            total,
            u64::try_from(row.values.capacity().checked_mul(size_of::<Value>())?).ok()?,
        )?;
        for value in &row.values {
            total = add_value(value, total)?;
        }
    }
    Some(total)
}

fn add_columnschema(schema: &ProtoColumnSchema, mut total: u64) -> Option<u64> {
    total = add(total, u64::try_from(schema.column_name.capacity()).ok()?)?;
    if let Some(extension) = &schema.datatype_extension {
        total = add_extension_contents(extension, total)?;
    }
    if let Some(options) = &schema.options {
        total = add(total, estimate_string_map(&options.options)?)?;
    }
    Some(total)
}

fn add_extension_contents(extension: &ColumnDataTypeExtension, mut total: u64) -> Option<u64> {
    let Some(type_ext) = &extension.type_ext else {
        return Some(total);
    };
    match type_ext {
        TypeExt::DecimalType(_) | TypeExt::JsonType(_) | TypeExt::VectorType(_) => {}
        TypeExt::ListType(inner) => {
            total = add(total, u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
                total = add_extension_contents(child, total)?;
            }
        }
        TypeExt::StructType(inner) => {
            total = add(
                total,
                u64::try_from(
                    inner
                        .fields
                        .capacity()
                        .checked_mul(size_of::<api::v1::StructField>())?,
                )
                .ok()?,
            )?;
            for field in &inner.fields {
                total = add(total, u64::try_from(field.name.capacity()).ok()?)?;
                if let Some(extension) = &field.datatype_extension {
                    total = add_extension_contents(extension, total)?;
                }
            }
        }
        TypeExt::JsonNativeType(inner) => {
            total = add(total, u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
                total = add_extension_contents(child, total)?;
            }
        }
        TypeExt::DictionaryType(inner) => {
            total = add(total, u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.key_datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
                total = add_extension_contents(child, total)?;
            }
            if let Some(child) = &inner.value_datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
                total = add_extension_contents(child, total)?;
            }
        }
    }
    Some(total)
}

fn add_value(value: &Value, mut total: u64) -> Option<u64> {
    let Some(data) = &value.value_data else {
        return Some(total);
    };
    match data {
        ValueData::BinaryValue(bytes) => {
            total = add(total, u64::try_from(bytes.capacity()).ok()?)?;
        }
        ValueData::StringValue(string) => {
            total = add(total, u64::try_from(string.capacity()).ok()?)?;
        }
        ValueData::ListValue(list) => {
            total = add(
                total,
                u64::try_from(list.items.capacity().checked_mul(size_of::<Value>())?).ok()?,
            )?;
            for item in &list.items {
                total = add_value(item, total)?;
            }
        }
        ValueData::StructValue(value) => {
            total = add(
                total,
                u64::try_from(value.items.capacity().checked_mul(size_of::<Value>())?).ok()?,
            )?;
            for item in &value.items {
                total = add_value(item, total)?;
            }
        }
        ValueData::JsonValue(json) => {
            total = add_json_value(json, total)?;
        }
        _ => {}
    }
    Some(total)
}

fn add_json_value(json: &JsonValue, mut total: u64) -> Option<u64> {
    let Some(value) = &json.value else {
        return Some(total);
    };
    match value {
        ProtoJsonValue::Str(string) => {
            total = add(total, u64::try_from(string.capacity()).ok()?)?;
        }
        ProtoJsonValue::Variant(bytes) => {
            total = add(total, u64::try_from(bytes.capacity()).ok()?)?;
        }
        ProtoJsonValue::Array(array) => {
            total = add(
                total,
                u64::try_from(array.items.capacity().checked_mul(size_of::<JsonValue>())?).ok()?,
            )?;
            for item in &array.items {
                total = add_json_value(item, total)?;
            }
        }
        ProtoJsonValue::Object(object) => {
            total = add(
                total,
                u64::try_from(
                    object
                        .entries
                        .capacity()
                        .checked_mul(size_of::<api::v1::json_object::Entry>())?,
                )
                .ok()?,
            )?;
            for entry in &object.entries {
                total = add(total, u64::try_from(entry.key.capacity()).ok()?)?;
                if let Some(value) = &entry.value {
                    total = add_json_value(value, total)?;
                }
            }
        }
        ProtoJsonValue::Boolean(_)
        | ProtoJsonValue::Int(_)
        | ProtoJsonValue::Uint(_)
        | ProtoJsonValue::Float(_) => {}
    }
    Some(total)
}

#[cfg(test)]
mod tests;
