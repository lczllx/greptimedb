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
//! A prepared write request is addressed to exactly one region: it is a
//! single-element insert or delete batch, or a bulk insert. `RegionRequest`
//! itself does not enforce that shape, so target extraction is fallible: a
//! body that does not carry exactly one region has no unique target. This
//! module answers which region the request targets, counts its rows, and
//! carries the process-local row attribution that travels with it. The request
//! is the authority for every routing fact it carries, including the
//! partition-expression version; this module keeps no second copy. It performs
//! no dispatch, retry, route refresh, request splitting or replay.
//!
//! This module is internal to the operator crate and is not part of the
//! crate's public API.

mod attribution;

use api::v1::region::RegionRequest;
use api::v1::region::region_request::Body;
use store_api::storage::RegionId;

pub(crate) use self::attribution::WriteAttribution;

/// The region a write request targets.
///
/// A write request is a single-region insert or delete batch, or a bulk
/// insert. Any other body shape, including an empty or multi-region insert or
/// delete batch, has no unique target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WriteRequestTarget {
    pub(crate) region_id: RegionId,
}

/// Why a request cannot be attributed to exactly one region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteRequestTargetError {
    /// The body is not an insert, delete or bulk-insert request.
    UnsupportedBody,
    /// An insert or delete body does not contain exactly one region request.
    NotSingleRegion,
}

/// Returns the region a write request targets.
///
/// Only a single-element insert or delete batch, or a bulk insert, yields a
/// target; every other body shape is rejected.
pub(crate) fn write_request_target(
    request: &RegionRequest,
) -> std::result::Result<WriteRequestTarget, WriteRequestTargetError> {
    match &request.body {
        Some(Body::Inserts(inserts)) => match inserts.requests.as_slice() {
            [request] => Ok(WriteRequestTarget {
                region_id: RegionId::from_u64(request.region_id),
            }),
            _ => Err(WriteRequestTargetError::NotSingleRegion),
        },
        Some(Body::Deletes(deletes)) => match deletes.requests.as_slice() {
            [request] => Ok(WriteRequestTarget {
                region_id: RegionId::from_u64(request.region_id),
            }),
            _ => Err(WriteRequestTargetError::NotSingleRegion),
        },
        Some(Body::BulkInsert(bulk)) => Ok(WriteRequestTarget {
            region_id: RegionId::from_u64(bulk.region_id),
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
    use api::v1::value::ValueData;
    use api::v1::{ArrowIpc, ColumnDataType, ColumnSchema, Row, Rows, Value};
    use bytes::Bytes;

    use super::*;

    const TABLE_ID: u32 = 1024;

    fn region(number: u32) -> RegionId {
        RegionId::new(TABLE_ID, number)
    }

    fn insert_request(regions: &[RegionId]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: regions
                    .iter()
                    .map(|region_id| InsertRequest {
                        region_id: region_id.as_u64(),
                        rows: None,
                        partition_expr_version: None,
                        skip_wal: false,
                    })
                    .collect(),
            })),
        }
    }

    fn delete_request(regions: &[RegionId]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Deletes(DeleteRequests {
                requests: regions
                    .iter()
                    .map(|region_id| DeleteRequest {
                        region_id: region_id.as_u64(),
                        rows: None,
                        partition_expr_version: None,
                    })
                    .collect(),
            })),
        }
    }

    fn bulk_request(region_id: RegionId) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region_id.as_u64(),
                partition_expr_version: None,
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

    fn build_rows(values: &[i32]) -> Rows {
        Rows {
            schema: vec![ColumnSchema {
                column_name: "value".to_string(),
                datatype: ColumnDataType::Int32 as i32,
                ..Default::default()
            }],
            rows: values
                .iter()
                .map(|value| Row {
                    values: vec![Value {
                        value_data: Some(ValueData::I32Value(*value)),
                    }],
                })
                .collect(),
        }
    }

    fn insert_request_with_rows(row_counts: &[usize]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: row_counts
                    .iter()
                    .enumerate()
                    .map(|(index, count)| InsertRequest {
                        region_id: region(index as u32 + 1).as_u64(),
                        rows: Some(build_rows(&vec![index as i32; *count])),
                        partition_expr_version: None,
                        skip_wal: false,
                    })
                    .collect(),
            })),
        }
    }

    fn delete_request_with_rows(row_counts: &[usize]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Deletes(DeleteRequests {
                requests: row_counts
                    .iter()
                    .enumerate()
                    .map(|(index, count)| DeleteRequest {
                        region_id: region(index as u32 + 1).as_u64(),
                        rows: Some(build_rows(&vec![index as i32; *count])),
                        partition_expr_version: None,
                    })
                    .collect(),
            })),
        }
    }

    #[test]
    fn test_write_request_target_extracts_insert_target() {
        let target = write_request_target(&insert_request(&[region(3)])).unwrap();

        assert_eq!(target.region_id, region(3));
    }

    #[test]
    fn test_write_request_target_extracts_delete_target() {
        let target = write_request_target(&delete_request(&[region(4)])).unwrap();

        assert_eq!(target.region_id, region(4));
    }

    #[test]
    fn test_write_request_target_extracts_bulk_insert_target() {
        let target = write_request_target(&bulk_request(region(5))).unwrap();

        assert_eq!(target.region_id, region(5));
    }

    #[test]
    fn test_write_request_target_rejects_empty_insert_batch() {
        // An empty batch names no region, so it cannot produce a unique
        // target.
        assert_eq!(
            write_request_target(&insert_request(&[])).unwrap_err(),
            WriteRequestTargetError::NotSingleRegion
        );
    }

    #[test]
    fn test_write_request_target_rejects_empty_delete_batch() {
        assert_eq!(
            write_request_target(&delete_request(&[])).unwrap_err(),
            WriteRequestTargetError::NotSingleRegion
        );
    }

    #[test]
    fn test_write_request_target_rejects_multi_region_batch() {
        // Routing produces one request per region; a batch that still holds
        // several regions cannot be attributed to one target.
        let regions = [region(1), region(2)];

        assert_eq!(
            write_request_target(&insert_request(&regions)).unwrap_err(),
            WriteRequestTargetError::NotSingleRegion
        );
        assert_eq!(
            write_request_target(&delete_request(&regions)).unwrap_err(),
            WriteRequestTargetError::NotSingleRegion
        );
    }

    #[test]
    fn test_write_row_count_sums_all_insert_entries() {
        // A batch that has not been split yet contributes every entry's rows.
        assert_eq!(write_row_count(&insert_request_with_rows(&[2, 3])), 5);
    }

    #[test]
    fn test_write_row_count_sums_all_delete_entries() {
        assert_eq!(write_row_count(&delete_request_with_rows(&[4, 1])), 5);
    }

    #[test]
    fn test_write_row_count_is_zero_for_insert_without_rows() {
        assert_eq!(write_row_count(&insert_request(&[region(1), region(2)])), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_delete_without_rows() {
        assert_eq!(write_row_count(&delete_request(&[region(1), region(2)])), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_bulk_insert() {
        // Bulk insert rows live in the Arrow IPC payload, not in `Rows`.
        assert_eq!(write_row_count(&bulk_request(region(1))), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_non_write_body() {
        let request = RegionRequest {
            header: None,
            body: Some(Body::Flush(FlushRequest {
                region_id: region(1).as_u64(),
            })),
        };

        assert_eq!(write_row_count(&request), 0);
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
