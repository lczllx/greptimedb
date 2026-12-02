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

//! First-round capture for the write retry queue.
//!
//! This path sends each peer batch exactly once and records one
//! [`FirstRoundEntry`] per original region attempt. It does not consult the
//! legacy `write_retry` setting and never retries, so the report describes the
//! first round even when legacy inline retries are enabled.

use std::collections::HashMap;
use std::sync::Arc;

use api::region::RegionResponse;
use api::v1::region::{DeleteRequests, InsertRequests, RegionRequest, region_request::Body};
use common_error::ext::{BoxedError, ErrorExt, RetryHint, SubmissionDisposition};
use common_meta::error::{BatchRequestSnafu, Error, ExternalSnafu, Result, UnexpectedSnafu};
use common_meta::peer::{Peer, PeerRef};
use futures::future;
use session::write_progress::WriteProgress;
use snafu::{IntoError, ResultExt};
use store_api::storage::RegionId;

use super::write_region_id;
use super::write_row_count;
use super::{WriteAttribution, WriteDispatcher, get_peer, resolve_peers, split_request};
use crate::write_queue::FirstRoundDisposition;

/// One original region attempt and its first-round outcome.
///
/// Entries are ordered by [`ordinal`](Self::ordinal), which is assigned before
/// peer grouping. `peer_batch_slot` is the position of the attempt inside the
/// single peer batch that carried it.
#[derive(Debug)]
pub struct FirstRoundEntry {
    /// The ordinal of the original region attempt within the call.
    pub ordinal: u32,
    /// The region targeted by the attempt.
    pub region_id: RegionId,
    /// The peer that received the attempt.
    pub peer: Peer,
    /// The slot of the attempt within its peer batch.
    pub peer_batch_slot: u32,
    /// The immutable first-round outcome.
    pub outcome: FirstRoundOutcome,
    /// Transport evidence about whether the attempt was submitted.
    ///
    /// An applied attempt was submitted, so it carries
    /// [`SubmissionDisposition::PotentiallySubmitted`]; `NotSubmitted` is only
    /// produced from typed transport evidence.
    pub disposition: SubmissionDisposition,
    /// Row ownership retained for replay acknowledgement.
    pub attribution: WriteAttribution,
    /// The single-region request as submitted for this attempt.
    pub request: Arc<RegionRequest>,
}

impl FirstRoundEntry {
    /// Returns the queue disposition this entry qualifies for, if any.
    ///
    /// Only [`FirstRoundDisposition::ObservedRetryableFailure`],
    /// [`FirstRoundDisposition::FirstRoundNotSubmitted`], and
    /// [`FirstRoundDisposition::FirstRoundUnknown`] are replay candidates.
    /// Applied, terminal, and unadmittable entries never are.
    pub fn queue_disposition(&self) -> Option<FirstRoundDisposition> {
        match self.outcome {
            FirstRoundOutcome::Applied { .. }
            | FirstRoundOutcome::Terminal { .. }
            | FirstRoundOutcome::Unadmittable { .. } => None,
            FirstRoundOutcome::Retryable { hint } | FirstRoundOutcome::Unknown { hint } => {
                if self.disposition == SubmissionDisposition::NotSubmitted {
                    Some(FirstRoundDisposition::FirstRoundNotSubmitted)
                } else if !hint.is_retryable() {
                    None
                } else if matches!(self.outcome, FirstRoundOutcome::Retryable { .. }) {
                    Some(FirstRoundDisposition::ObservedRetryableFailure)
                } else {
                    Some(FirstRoundDisposition::FirstRoundUnknown)
                }
            }
        }
    }
}

/// The first-round outcome of one region attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstRoundOutcome {
    /// The server acknowledged the write.
    Applied {
        /// Rows acknowledged for this attempt.
        affected_rows: usize,
    },
    /// The server identified this attempt as a retryable failure.
    Retryable {
        /// The retry hint observed during the first round.
        hint: RetryHint,
    },
    /// The RPC failed without per-entry evidence, so whether this attempt was
    /// applied is unknown. This includes collapsed single-entry failures and
    /// whole-peer-RPC failures.
    Unknown {
        /// The retry hint observed during the first round.
        hint: RetryHint,
    },
    /// The attempt failed with a non-retryable error.
    Terminal {
        /// The retry hint observed during the first round.
        hint: RetryHint,
    },
    /// The attempt cannot become a replay candidate because its provenance or
    /// acknowledgement is missing or ambiguous.
    Unadmittable {
        /// A stable description of why the attempt is not admissible.
        reason: &'static str,
    },
}

/// The complete first-round report for one call.
#[derive(Debug)]
pub struct FirstRoundReport {
    /// One entry per original region attempt, in ordinal order.
    pub entries: Vec<FirstRoundEntry>,
}

/// The aggregated first-round result and its per-Region report.
pub struct CapturedFirstRound {
    /// The first-round write result, before any retry.
    pub result: Result<RegionResponse>,
    /// The complete per-Region report.
    pub report: FirstRoundReport,
}

/// One original region attempt retained during peer grouping.
struct CaptureAttempt {
    ordinal: u32,
    region_id: RegionId,
    peer: PeerRef,
    peer_batch_slot: u32,
    attribution: WriteAttribution,
    request: Arc<RegionRequest>,
}

/// One peer batch to send, with the attempt indices it carries in payload order.
struct CaptureBatch {
    peer: PeerRef,
    request: RegionRequest,
    /// Indices into the attempts vector; the position in this vector is the
    /// peer batch slot.
    attempts: Vec<usize>,
}

impl WriteDispatcher {
    /// Sends each peer batch exactly once and captures a per-Region report.
    ///
    /// Ordinals are assigned before peer grouping; peer batch slots are assigned
    /// when grouping. This path never performs a legacy retry.
    pub async fn capture_first_round(
        &self,
        requests: Vec<RegionRequest>,
        progress: Option<Arc<WriteProgress>>,
    ) -> Result<CapturedFirstRound> {
        let (attempts, batches) = self.prepare_capture(requests, progress).await?;
        let sends = future::join_all(batches.into_iter().map(|batch| async move {
            let requester = self.node_manager.datanode(&batch.peer).await;
            let result = requester.handle(Arc::new(batch.request)).await;
            (batch.attempts, result)
        }))
        .await;
        Ok(classify_first_round(attempts, sends))
    }

    /// Splits and groups the request exactly once, retaining every attempt.
    async fn prepare_capture(
        &self,
        requests: Vec<RegionRequest>,
        progress: Option<Arc<WriteProgress>>,
    ) -> Result<(Vec<CaptureAttempt>, Vec<CaptureBatch>)> {
        let envelopes = requests
            .into_iter()
            .map(|mut request| {
                let header = request.header.take();
                (header, split_request(request))
            })
            .collect::<Vec<_>>();
        let regions = envelopes
            .iter()
            .flat_map(|(_, requests)| requests)
            .map(write_region_id)
            .collect::<Result<Vec<_>>>()?;
        let peers = resolve_peers(&self.partition_manager, &regions)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;

        let mut attempts = Vec::with_capacity(regions.len());
        let mut grouped = Vec::with_capacity(envelopes.len());
        for (header, requests) in envelopes {
            let mut indices = Vec::with_capacity(requests.len());
            for mut request in requests {
                let region_id = write_region_id(&request)?;
                let peer = get_peer(&peers, region_id)?;
                if matches!(&request.body, Some(Body::Inserts(_) | Body::Deletes(_))) {
                    api::region::set_accept_partial_result(request.header.get_or_insert_default());
                }
                let ordinal = u32::try_from(attempts.len()).map_err(|_| {
                    UnexpectedSnafu {
                        err_msg: "Too many region attempts to capture",
                    }
                    .build()
                })?;
                indices.push(attempts.len());
                attempts.push(CaptureAttempt {
                    ordinal,
                    region_id,
                    peer,
                    peer_batch_slot: 0,
                    attribution: capture_attribution(&request, progress.clone()),
                    request: Arc::new(request),
                });
            }
            grouped.push((header, indices));
        }

        let mut batches = Vec::new();
        // Preserve each original envelope and peer batching, as legacy prepare does.
        for (header, indices) in grouped {
            let mut by_peer: HashMap<PeerRef, Vec<usize>> = HashMap::new();
            for index in indices {
                let slots = by_peer
                    .entry(Arc::clone(&attempts[index].peer))
                    .or_default();
                attempts[index].peer_batch_slot = u32::try_from(slots.len()).map_err(|_| {
                    UnexpectedSnafu {
                        err_msg: "Too many peer batch slots to capture",
                    }
                    .build()
                })?;
                slots.push(index);
            }
            for (peer, indices) in by_peer {
                let mut merged_header = header.clone();
                let body = merge_capture_body(&attempts, &indices)?;
                if matches!(&body, Some(Body::Inserts(_) | Body::Deletes(_))) {
                    api::region::set_accept_partial_result(merged_header.get_or_insert_default());
                }
                batches.push(CaptureBatch {
                    peer,
                    request: RegionRequest {
                        header: merged_header,
                        body,
                    },
                    attempts: indices,
                });
            }
        }
        Ok((attempts, batches))
    }
}

/// Attribution retained for an attempt. Non-row writes keep the default, as the
/// legacy send path does, because their affected rows cannot be split per row.
fn capture_attribution(
    request: &RegionRequest,
    progress: Option<Arc<WriteProgress>>,
) -> WriteAttribution {
    if matches!(&request.body, Some(Body::Inserts(_) | Body::Deletes(_))) {
        WriteAttribution::new(write_row_count(request), progress)
    } else {
        WriteAttribution::default()
    }
}

/// Merges single-region attempt bodies into one peer batch body.
fn merge_capture_body(attempts: &[CaptureAttempt], indices: &[usize]) -> Result<Option<Body>> {
    let mut merged = None;
    for &index in indices {
        let body = attempts[index].request.body.as_ref().ok_or_else(|| {
            UnexpectedSnafu {
                err_msg: "Captured write has no body",
            }
            .build()
        })?;
        merged = Some(match (merged.take(), body) {
            (None, Body::Inserts(inserts)) => Body::Inserts(InsertRequests {
                requests: inserts.requests.clone(),
            }),
            (Some(Body::Inserts(mut merged)), Body::Inserts(inserts)) => {
                merged.requests.extend(inserts.requests.iter().cloned());
                Body::Inserts(merged)
            }
            (None, Body::Deletes(deletes)) => Body::Deletes(DeleteRequests {
                requests: deletes.requests.clone(),
            }),
            (Some(Body::Deletes(mut merged)), Body::Deletes(deletes)) => {
                merged.requests.extend(deletes.requests.iter().cloned());
                Body::Deletes(merged)
            }
            (None, body) => body.clone(),
            (Some(_), _) => {
                return UnexpectedSnafu {
                    err_msg: "Cannot combine different write kinds",
                }
                .fail();
            }
        });
    }
    Ok(merged)
}

/// Classifies every batch result back to the original region attempts.
fn classify_first_round(
    attempts: Vec<CaptureAttempt>,
    sends: Vec<(Vec<usize>, Result<RegionResponse>)>,
) -> CapturedFirstRound {
    let mut entries: Vec<Option<FirstRoundEntry>> = attempts.iter().map(|_| None).collect();
    let mut failures: Vec<(u32, Error)> = Vec::new();
    let mut affected_rows = 0;
    let mut extensions = HashMap::new();
    let mut metadata = Vec::new();

    for (indices, result) in sends {
        match result {
            Ok(response) => {
                let single = indices.len() == 1;
                let row_accounted = indices
                    .iter()
                    .all(|&index| is_row_accounted_body(&attempts[index].request));
                let expected = indices
                    .iter()
                    .map(|&index| write_row_count(&attempts[index].request))
                    .sum::<usize>();
                if single || (row_accounted && response.affected_rows == expected) {
                    for &index in &indices {
                        let attempt = &attempts[index];
                        let acknowledged = if single {
                            response.affected_rows
                        } else {
                            write_row_count(&attempt.request)
                        };
                        if let Err(error) = attempt.attribution.record(acknowledged) {
                            failures.push((attempt.ordinal, error));
                        }
                        affected_rows += acknowledged;
                        entries[index] = Some(entry_from(
                            attempt,
                            FirstRoundOutcome::Applied {
                                affected_rows: acknowledged,
                            },
                            SubmissionDisposition::PotentiallySubmitted,
                        ));
                    }
                    extensions.extend(response.extensions);
                    if !response.metadata.is_empty() {
                        metadata = response.metadata;
                    }
                } else {
                    let reason = "the server acknowledgement does not cover the batch";
                    for &index in &indices {
                        entries[index] = Some(entry_from(
                            &attempts[index],
                            FirstRoundOutcome::Unadmittable { reason },
                            SubmissionDisposition::PotentiallySubmitted,
                        ));
                    }
                    failures.push((
                        min_ordinal(&attempts, &indices),
                        UnexpectedSnafu { err_msg: reason }.build(),
                    ));
                }
            }
            Err(Error::PartialRegion { response }) => {
                let response = *response;
                let mut failure_map = HashMap::new();
                let mut ambiguous = false;
                for (index, error) in response.failures {
                    if index >= indices.len() || failure_map.insert(index, error).is_some() {
                        ambiguous = true;
                    }
                }
                if ambiguous {
                    let reason = "the server reported an out-of-range or duplicate entry index";
                    for &index in &indices {
                        entries[index] = Some(entry_from(
                            &attempts[index],
                            FirstRoundOutcome::Unadmittable { reason },
                            SubmissionDisposition::PotentiallySubmitted,
                        ));
                    }
                    failures.push((
                        min_ordinal(&attempts, &indices),
                        UnexpectedSnafu { err_msg: reason }.build(),
                    ));
                } else {
                    let successful = (0..indices.len())
                        .filter(|slot| !failure_map.contains_key(slot))
                        .collect::<Vec<_>>();
                    let expected = successful
                        .iter()
                        .map(|&slot| write_row_count(&attempts[indices[slot]].request))
                        .sum::<usize>();
                    if response.affected_rows == expected {
                        for &slot in &successful {
                            let attempt = &attempts[indices[slot]];
                            let acknowledged = write_row_count(&attempt.request);
                            if let Err(error) = attempt.attribution.record(acknowledged) {
                                failures.push((attempt.ordinal, error));
                            }
                            affected_rows += acknowledged;
                            entries[indices[slot]] = Some(entry_from(
                                attempt,
                                FirstRoundOutcome::Applied {
                                    affected_rows: acknowledged,
                                },
                                SubmissionDisposition::PotentiallySubmitted,
                            ));
                        }
                    } else {
                        let reason =
                            "the server acknowledgement does not match the successful entries";
                        for &slot in &successful {
                            entries[indices[slot]] = Some(entry_from(
                                &attempts[indices[slot]],
                                FirstRoundOutcome::Unadmittable { reason },
                                SubmissionDisposition::PotentiallySubmitted,
                            ));
                        }
                        if !successful.is_empty() {
                            failures.push((
                                min_ordinal(
                                    &attempts,
                                    &successful
                                        .iter()
                                        .map(|slot| indices[*slot])
                                        .collect::<Vec<_>>(),
                                ),
                                UnexpectedSnafu { err_msg: reason }.build(),
                            ));
                        }
                    }
                    for (slot, error) in failure_map {
                        let attempt = &attempts[indices[slot]];
                        let (outcome, disposition) = observed_failure(&error);
                        failures.push((attempt.ordinal, error));
                        entries[indices[slot]] = Some(entry_from(attempt, outcome, disposition));
                    }
                    extensions.extend(response.extensions);
                }
            }
            Err(error) => {
                let hint = error.retry_hint();
                let disposition = error
                    .submission_disposition()
                    .unwrap_or(SubmissionDisposition::PotentiallySubmitted);
                let outcome =
                    if disposition == SubmissionDisposition::NotSubmitted || hint.is_retryable() {
                        FirstRoundOutcome::Unknown { hint }
                    } else {
                        FirstRoundOutcome::Terminal { hint }
                    };
                let error = Arc::new(error);
                for &index in &indices {
                    let attempt = &attempts[index];
                    entries[index] = Some(entry_from(attempt, outcome, disposition));
                    failures.push((
                        attempt.ordinal,
                        BatchRequestSnafu.into_error(Arc::clone(&error)),
                    ));
                }
            }
        }
    }

    let mut response = RegionResponse::new(affected_rows);
    response.extensions = extensions;
    response.metadata = metadata;
    let result = match failures.into_iter().min_by_key(|(ordinal, _)| *ordinal) {
        Some((_, error)) => Err(error),
        None => Ok(response),
    };
    CapturedFirstRound {
        result,
        report: FirstRoundReport {
            entries: entries
                .into_iter()
                .map(|entry| entry.expect("every captured attempt is classified exactly once"))
                .collect(),
        },
    }
}

/// Classifies a server-reported per-entry failure.
fn observed_failure(error: &Error) -> (FirstRoundOutcome, SubmissionDisposition) {
    let hint = error.retry_hint();
    match error.submission_disposition() {
        Some(SubmissionDisposition::NotSubmitted) => (
            FirstRoundOutcome::Unknown { hint },
            SubmissionDisposition::NotSubmitted,
        ),
        _ if hint.is_retryable() => (
            FirstRoundOutcome::Retryable { hint },
            SubmissionDisposition::PotentiallySubmitted,
        ),
        _ => (
            FirstRoundOutcome::Terminal { hint },
            SubmissionDisposition::PotentiallySubmitted,
        ),
    }
}

fn entry_from(
    attempt: &CaptureAttempt,
    outcome: FirstRoundOutcome,
    disposition: SubmissionDisposition,
) -> FirstRoundEntry {
    FirstRoundEntry {
        ordinal: attempt.ordinal,
        region_id: attempt.region_id,
        peer: (*attempt.peer).clone(),
        peer_batch_slot: attempt.peer_batch_slot,
        outcome,
        disposition,
        attribution: attempt.attribution.clone(),
        request: Arc::clone(&attempt.request),
    }
}

fn min_ordinal(attempts: &[CaptureAttempt], indices: &[usize]) -> u32 {
    indices
        .iter()
        .map(|index| attempts[*index].ordinal)
        .min()
        .unwrap_or(0)
}

fn is_row_accounted_body(request: &RegionRequest) -> bool {
    matches!(&request.body, Some(Body::Inserts(_) | Body::Deletes(_)))
}
