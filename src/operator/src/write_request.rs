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

//! Shared facts about a prepared region write request.
//!
//! A prepared write request is already addressed to one region. This module
//! answers which region it targets and with which partition-expression
//! version it was routed, counts its rows, and carries the process-local row
//! attribution that travels with it. It performs no dispatch, retry, route
//! refresh, request splitting or replay.

mod attribution;

use api::v1::PartitionExprVersion;
use api::v1::region::RegionRequest;
use api::v1::region::region_request::Body;
use store_api::storage::RegionId;

pub use self::attribution::WriteAttribution;

/// The region a write request targets, with the partition-expression version
/// it was routed with.
///
/// A write request is a single-region insert or delete batch, or a bulk
/// insert. `partition_expr_version` is `None` when the request was routed
/// without a partition expression: partitioning leaves it unset for an
/// unpartitioned region or when the version is unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WriteRequestTarget {
    pub(crate) region_id: RegionId,
    pub(crate) partition_expr_version: Option<PartitionExprVersion>,
}

/// Why a request cannot be attributed to exactly one region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteRequestTargetError {
    /// The body is not an insert, delete or bulk-insert request.
    UnsupportedBody,
    /// An insert or delete body does not contain exactly one region request.
    NotSingleRegion,
}

/// Returns the region and partition-expression version a write request
/// targets.
pub(crate) fn write_request_target(
    request: &RegionRequest,
) -> std::result::Result<WriteRequestTarget, WriteRequestTargetError> {
    match &request.body {
        Some(Body::Inserts(inserts)) => match inserts.requests.as_slice() {
            [request] => Ok(WriteRequestTarget {
                region_id: RegionId::from_u64(request.region_id),
                partition_expr_version: request.partition_expr_version,
            }),
            _ => Err(WriteRequestTargetError::NotSingleRegion),
        },
        Some(Body::Deletes(deletes)) => match deletes.requests.as_slice() {
            [request] => Ok(WriteRequestTarget {
                region_id: RegionId::from_u64(request.region_id),
                partition_expr_version: request.partition_expr_version,
            }),
            _ => Err(WriteRequestTargetError::NotSingleRegion),
        },
        Some(Body::BulkInsert(bulk)) => Ok(WriteRequestTarget {
            region_id: RegionId::from_u64(bulk.region_id),
            partition_expr_version: bulk.partition_expr_version,
        }),
        _ => Err(WriteRequestTargetError::UnsupportedBody),
    }
}

/// Returns the number of rows an insert or delete request carries.
///
/// Bulk inserts carry their rows inside an Arrow IPC payload and return zero;
/// non-write bodies also return zero.
pub(crate) fn write_row_count(request: &RegionRequest) -> usize {
    match &request.body {
        Some(Body::Inserts(inserts)) => inserts
            .requests
            .iter()
            .filter_map(|request| request.rows.as_ref())
            .map(|rows| rows.rows.len())
            .sum(),
        Some(Body::Deletes(deletes)) => deletes
            .requests
            .iter()
            .filter_map(|request| request.rows.as_ref())
            .map(|rows| rows.rows.len())
            .sum(),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use api::v1::region::region_request::Body;
    use api::v1::region::{
        BulkInsertRequest, DeleteRequest, DeleteRequests, FlushRequest, InsertRequest,
        InsertRequests, bulk_insert_request,
    };
    use api::v1::{ArrowIpc, PartitionExprVersion};
    use bytes::Bytes;

    use super::*;

    const TABLE_ID: u32 = 1024;
    const VERSION: u64 = 7;

    fn region(number: u32) -> RegionId {
        RegionId::new(TABLE_ID, number)
    }

    fn insert_request(regions: &[RegionId], version: Option<u64>) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: regions
                    .iter()
                    .map(|region_id| InsertRequest {
                        region_id: region_id.as_u64(),
                        rows: None,
                        partition_expr_version: version.map(|value| PartitionExprVersion { value }),
                        skip_wal: false,
                    })
                    .collect(),
            })),
        }
    }

    fn delete_request(regions: &[RegionId], version: Option<u64>) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Deletes(DeleteRequests {
                requests: regions
                    .iter()
                    .map(|region_id| DeleteRequest {
                        region_id: region_id.as_u64(),
                        rows: None,
                        partition_expr_version: version.map(|value| PartitionExprVersion { value }),
                    })
                    .collect(),
            })),
        }
    }

    fn bulk_request(region_id: RegionId, version: Option<u64>) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region_id.as_u64(),
                partition_expr_version: version.map(|value| PartitionExprVersion { value }),
                aligned_schema_version: None,
                skip_wal: false,
                body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                    schema: Bytes::new(),
                    data_header: Bytes::new(),
                    payload: Bytes::new(),
                })),
            })),
        }
    }

    #[test]
    fn test_write_request_target_extracts_insert_target() {
        let target = write_request_target(&insert_request(&[region(3)], Some(VERSION))).unwrap();

        assert_eq!(target.region_id, region(3));
        assert_eq!(
            target.partition_expr_version,
            Some(PartitionExprVersion { value: VERSION })
        );
    }

    #[test]
    fn test_write_request_target_extracts_delete_target() {
        let target = write_request_target(&delete_request(&[region(4)], Some(VERSION))).unwrap();

        assert_eq!(target.region_id, region(4));
        assert_eq!(
            target.partition_expr_version,
            Some(PartitionExprVersion { value: VERSION })
        );
    }

    #[test]
    fn test_write_request_target_extracts_bulk_insert_target() {
        let target = write_request_target(&bulk_request(region(5), Some(VERSION))).unwrap();

        assert_eq!(target.region_id, region(5));
        assert_eq!(
            target.partition_expr_version,
            Some(PartitionExprVersion { value: VERSION })
        );
    }

    #[test]
    fn test_write_request_target_preserves_absent_partition_expr_version() {
        // Production routing leaves the version unset for an unpartitioned
        // region, and the parser must not invent one.
        for request in [
            insert_request(&[region(3)], None),
            delete_request(&[region(3)], None),
            bulk_request(region(3), None),
        ] {
            let target = write_request_target(&request).unwrap();
            assert_eq!(target.region_id, region(3));
            assert_eq!(target.partition_expr_version, None);
        }
    }

    #[test]
    fn test_write_request_target_rejects_multi_region_batch() {
        // Routing produces one request per region; a batch that still holds
        // several regions cannot be attributed to one target.
        let regions = [region(1), region(2)];

        assert_eq!(
            write_request_target(&insert_request(&regions, Some(VERSION))).unwrap_err(),
            WriteRequestTargetError::NotSingleRegion
        );
        assert_eq!(
            write_request_target(&delete_request(&regions, Some(VERSION))).unwrap_err(),
            WriteRequestTargetError::NotSingleRegion
        );
    }

    #[test]
    fn test_write_request_target_rejects_unsupported_body() {
        let request = RegionRequest {
            header: None,
            body: Some(Body::Flush(FlushRequest {
                region_id: region(1).as_u64(),
            })),
        };

        assert_eq!(
            write_request_target(&request).unwrap_err(),
            WriteRequestTargetError::UnsupportedBody
        );
    }
}
