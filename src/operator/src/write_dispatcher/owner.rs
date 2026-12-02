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

//! Call-level retry-owner selection and first-round handoff.
//!
//! Selection happens once per direct-insert call, before the first Region write
//! RPC, and decides which side owns retries for the whole call. It is separate
//! from per-Region publication: a selected owner may still reject individual
//! Regions after the first round.

use api::v1::region::RegionRequest;

use super::FirstRoundReport;

/// The retry owner selected for one direct-insert call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerSelection {
    /// Keep the existing path, including any configured inline retry.
    OriginalPath,
    /// Reject the whole call before dispatch because the queue cannot own it.
    /// No Region write RPC has been issued and the caller may resubmit the call.
    PreDispatchUnavailable,
    /// The queue owns the call. The first-round report is handed off exactly
    /// once and the call never falls back to inline retry.
    Queue,
}

/// Selects the retry owner for one planned direct-insert call.
pub trait RetryOwnerSelector: Send + Sync {
    /// Selects the owner once the call's Region requests are prepared and
    /// before any Region write RPC is issued.
    fn select(&self, requests: &[RegionRequest]) -> OwnerSelection;
}

/// Receives the complete first-round report of a queue-owned call.
pub trait FirstRoundSink: Send + Sync {
    /// Hands off the report exactly once per queue-owned call. The report is
    /// complete: it contains one entry per original Region attempt.
    fn handoff(&self, report: FirstRoundReport);
}

/// The production default: every call keeps the existing path.
#[derive(Debug, Default)]
pub struct OriginalPathSelector;

impl RetryOwnerSelector for OriginalPathSelector {
    fn select(&self, _requests: &[RegionRequest]) -> OwnerSelection {
        OwnerSelection::OriginalPath
    }
}

/// The production default: complete reports are discarded until the queue
/// runtime is wired in a later change.
#[derive(Debug, Default)]
pub struct NoopFirstRoundSink;

impl FirstRoundSink for NoopFirstRoundSink {
    fn handoff(&self, _report: FirstRoundReport) {}
}
