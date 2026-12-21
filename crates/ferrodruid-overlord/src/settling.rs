// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! What a streaming consumer does while the metadata store cannot say whether
//! it committed a segment.
//!
//! It waits. Consuming the same records again would store them twice if the
//! commit took place, and going on without them would lose them if it did not.
//! A request to stop ends the wait: nothing more is published then, and the
//! next start reads from the rows how far the consumer got.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ferrodruid_common::{DruidError, Result};
use ferrodruid_metadata::MetadataStore;

/// Shared by a supervisor handle and the sink of its consumer.
#[derive(Debug, Default)]
pub(crate) struct Settling {
    stopping: Arc<AtomicBool>,
    unsettled: AtomicBool,
}

impl Settling {
    /// `stopping` is set when the supervisor is asked to stop.
    pub(crate) fn new(stopping: Arc<AtomicBool>) -> Self {
        Self {
            stopping,
            unsettled: AtomicBool::new(false),
        }
    }

    /// Whether the supervisor was asked to stop.
    #[cfg(any(test, feature = "kinesis-io"))]
    pub(crate) fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    /// Whether to look again for the result of a commit, by the time spent.
    pub(crate) fn go_on(&self, spent: Duration) -> bool {
        spent < crate::COMMIT_PATIENCE || !self.stopping.load(Ordering::SeqCst)
    }

    /// Pass `result` on, and remember whether it left a commit open.
    pub(crate) fn note<T>(&self, result: Result<T>) -> Result<T> {
        if matches!(result, Err(DruidError::CommitUnknown(_))) {
            self.unsettled.store(true, Ordering::SeqCst);
        }
        result
    }

    /// The publish lock of `data_source`. Another supervisor may hold it while
    /// it waits for the metadata store, and can be asked to stop only once this
    /// one has: a request to stop ends the wait, too.
    ///
    /// # Errors
    ///
    /// The supervisor stops and the lock is not free. Nothing was published.
    pub(crate) async fn lock(
        &self,
        metadata: &MetadataStore,
        data_source: &str,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        let lock = metadata.datasource_publish_lock(data_source).await;
        let stopped = async {
            while !self.stopping.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            tokio::time::sleep(crate::COMMIT_PATIENCE).await;
        };
        tokio::select! {
            biased;
            guard = lock.lock_owned() => Ok(guard),
            () = stopped => Err(DruidError::Ingestion(format!(
                "the supervisor stops while another task or supervisor still publishes to \
                 datasource '{data_source}'; its last records were not stored and are read again \
                 when it starts"
            ))),
        }
    }

    /// # Errors
    ///
    /// An earlier commit is still open.
    pub(crate) fn check(&self) -> Result<()> {
        if self.unsettled.load(Ordering::SeqCst) {
            return Err(DruidError::CommitUnknown(
                "the supervisor stops, and whether its last segment was stored is not known; \
                 nothing more is published until it starts again"
                    .to_owned(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A supervisor that waits for one that waits for the metadata store can
    /// be stopped first.
    #[tokio::test]
    async fn a_stop_ends_the_wait_for_the_lock() {
        let metadata = MetadataStore::new_in_memory().await.expect("store");
        let stopping = Arc::new(AtomicBool::new(false));
        let settling = Settling::new(Arc::clone(&stopping));
        let held = settling.lock(&metadata, "t").await.expect("free");
        let wait = Duration::from_millis(1500);
        let waiting = tokio::time::timeout(wait, settling.lock(&metadata, "t")).await;
        assert!(waiting.is_err(), "nobody asked for a stop");
        stopping.store(true, Ordering::SeqCst);
        let stopped = tokio::time::timeout(2 * wait, settling.lock(&metadata, "t")).await;
        stopped.expect("in time").expect_err("not free");
        drop(held);
        settling.lock(&metadata, "t").await.expect("free");
    }
}
