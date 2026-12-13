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

use std::sync::Arc;

use common_meta::error::{Result, UnexpectedSnafu};
use partition::partition::RegionMask;
use session::write_progress::WriteProgress;
use snafu::ensure;

/// Row ownership in payload order. Kept in process memory, never encoded in an RPC.
#[derive(Clone, Debug, Default)]
pub struct WriteAttribution {
    spans: Vec<(usize, Option<Arc<WriteProgress>>)>,
}

impl WriteAttribution {
    /// Creates one span covering `rows` payload rows, owned by `progress`.
    /// The span is untracked when no progress owner is supplied.
    pub fn new(rows: usize, progress: Option<Arc<WriteProgress>>) -> Self {
        Self {
            spans: vec![(rows, progress)],
        }
    }

    /// Appends another attribution's spans after this one.
    pub fn extend(&mut self, other: Self) {
        self.spans.extend(other.spans);
    }

    /// Returns the total number of rows this attribution covers.
    ///
    /// This is the unchecked convenience accessor. It panics in debug builds
    /// and wraps in release builds if the span counts exceed `usize`; use
    /// [`Self::try_row_count`] on paths that must reject such an attribution.
    pub fn row_count(&self) -> usize {
        self.spans.iter().map(|(rows, _)| rows).sum()
    }

    /// Returns the total number of rows this attribution covers.
    ///
    /// The sum is checked: a span vector whose counts exceed `usize` returns
    /// an error instead of panicking in debug builds or wrapping in release
    /// builds.
    pub fn try_row_count(&self) -> Result<usize> {
        let mut row_count = 0usize;
        for (rows, _) in &self.spans {
            let Some(next) = row_count.checked_add(*rows) else {
                return UnexpectedSnafu {
                    err_msg: "Write attribution row count overflows",
                }
                .fail();
            };
            row_count = next;
        }
        Ok(row_count)
    }

    /// Returns whether any span carries a progress owner.
    pub fn is_tracked(&self) -> bool {
        self.spans.iter().any(|(_, progress)| progress.is_some())
    }

    /// Selects ownership using the exact mask applied to the Arrow payload.
    pub fn filter(&self, mask: &RegionMask) -> Result<Self> {
        let row_count = self.try_row_count()?;
        ensure!(
            row_count == mask.array().len(),
            UnexpectedSnafu {
                err_msg: "Write ownership does not match the partition mask",
            }
        );
        if !self.is_tracked() {
            return Ok(Self::default());
        }
        let mut offset = 0;
        let mut selected = Self::default();
        for (rows, progress) in &self.spans {
            let count = mask.array().slice(offset, *rows).true_count();
            if count > 0 {
                selected.spans.push((count, progress.clone()));
            }
            offset += rows;
        }
        Ok(selected)
    }

    /// Successful writes must acknowledge every input row, including duplicates, as
    /// Mito's `RegionWriteCtx::push_bulk` does. A partial count cannot identify owners.
    pub(crate) fn record(&self, affected_rows: usize) -> Result<()> {
        let row_count = self.try_row_count()?;
        if !self.is_tracked() {
            return Ok(());
        }
        ensure!(
            affected_rows == row_count,
            UnexpectedSnafu {
                err_msg: format!(
                    "Write affected {affected_rows} rows, expected {row_count}; cannot attribute the result"
                ),
            }
        );
        for (rows, progress) in &self.spans {
            if let Some(progress) = progress {
                progress.add_written(*rows);
            }
        }
        Ok(())
    }

    /// Returns an attribution covering `rows` rows and owned by the same
    /// progress owner.
    ///
    /// Direct row writes have one owner even when a refreshed route splits
    /// them, so the caller passes the rebuilt request's row count. The source
    /// attribution is left unchanged; shared ownership cannot be repartitioned
    /// without a row mask and is rejected.
    pub(crate) fn for_rows(&self, rows: usize) -> Result<Self> {
        ensure!(
            self.spans.len() <= 1,
            UnexpectedSnafu {
                err_msg: "Cannot repartition shared ownership without a row mask",
            }
        );
        Ok(Self::new(
            rows,
            self.spans.first().and_then(|(_, p)| p.clone()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use datatypes::arrow::array::BooleanArray;

    use super::*;

    #[test]
    fn test_attribution_children_record_their_own_rows() {
        let progress = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(5, Some(Arc::clone(&progress)));
        let first = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![true, false, true, true, false]),
                3,
            ))
            .unwrap();
        let second = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![false, true, false, false, true]),
                2,
            ))
            .unwrap();

        // Each child covers exactly the rows its mask selected.
        assert_eq!(first.row_count(), 3);
        assert_eq!(second.row_count(), 2);
        assert!(first.is_tracked());
        assert!(second.is_tracked());

        // A child acknowledges only its own rows, and the original owner
        // accumulates both acknowledgements.
        first.record(3).unwrap();
        assert_eq!(progress.written(), 3);
        second.record(2).unwrap();
        assert_eq!(progress.written(), 5);
    }

    #[test]
    fn test_for_rows_preserves_single_owner_with_rebuilt_row_count() {
        let progress = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(5, Some(Arc::clone(&progress)));

        let rebuilt = attribution.for_rows(3).unwrap();

        // `for_rows` rebases the row count and keeps the original owner; it
        // does not change the source attribution.
        assert_eq!(rebuilt.row_count(), 3);
        assert!(rebuilt.is_tracked());
        assert_eq!(attribution.row_count(), 5);

        // Acknowledging the rebuilt attribution advances the shared owner by
        // its own row count, not the original attribution's.
        rebuilt.record(3).unwrap();
        assert_eq!(progress.written(), 3);
        assert_eq!(rebuilt.row_count(), 3);
        assert_eq!(attribution.row_count(), 5);
    }

    #[test]
    fn test_for_rows_keeps_untracked_attribution_untracked() {
        let attribution = WriteAttribution::default();

        let rebuilt = attribution.for_rows(3).unwrap();

        assert_eq!(rebuilt.row_count(), 3);
        assert!(!rebuilt.is_tracked());
    }

    #[test]
    fn test_ownership_survives_filtering_and_repartition() {
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let mut owners = WriteAttribution::new(3, Some(first.clone()));
        owners.extend(WriteAttribution::new(2, Some(second.clone())));
        let initial = owners
            .filter(&RegionMask::new(
                BooleanArray::from(vec![true, false, true, false, true]),
                3,
            ))
            .unwrap();
        let retry = initial
            .filter(&RegionMask::new(
                BooleanArray::from(vec![false, true, true]),
                2,
            ))
            .unwrap();
        assert!(retry.record(1).is_err());
        assert_eq!(first.written(), 0);
        retry.record(2).unwrap();
        assert_eq!(first.written(), 1);
        assert_eq!(second.written(), 1);
        assert!(owners.for_rows(5).is_err());
        assert!(
            owners
                .filter(&RegionMask::new(BooleanArray::from(vec![true]), 1))
                .is_err()
        );
    }

    #[test]
    fn test_try_row_count_rejects_span_overflow() {
        let mut attribution = WriteAttribution::new(usize::MAX, None);
        attribution.extend(WriteAttribution::new(1, None));

        // Each span fits in `usize`, but their sum does not.
        assert!(attribution.try_row_count().is_err());
    }

    #[test]
    fn test_filter_rejects_overflowing_attribution() {
        let mut attribution =
            WriteAttribution::new(usize::MAX, Some(Arc::new(WriteProgress::default())));
        attribution.extend(WriteAttribution::new(1, None));

        // The overflowing total is rejected before any span indexes the mask.
        assert!(
            attribution
                .filter(&RegionMask::new(BooleanArray::from(vec![true, false]), 1))
                .is_err()
        );
    }

    #[test]
    fn test_record_rejects_overflowing_attribution_without_advancing_progress() {
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(usize::MAX, Some(first.clone()));
        attribution.extend(WriteAttribution::new(1, Some(second.clone())));

        assert!(attribution.record(0).is_err());
        assert_eq!(first.written(), 0);
        assert_eq!(second.written(), 0);
    }
}
