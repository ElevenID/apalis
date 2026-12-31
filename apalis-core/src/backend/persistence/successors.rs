//! Optional atomic successor scheduling for durable workflow backends.
use std::sync::{Arc, Mutex};

use crate::{
    error::BoxDynError,
    task::{Task, builder::TaskBuilder, metadata::MetadataStore, task_id::TaskId},
};

/// Portable, byte-encoded task to insert in the parent's queue on completion.
/// Runtime extensions are deliberately not persisted; the backend provides the
/// encoding for its wire format. This supports workflow-generated task fields.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone)]
pub struct DeferredTask {
    /// Allocated successor identity.
    pub task_id: TaskId,
    /// Encoded task arguments in the backend wire format.
    pub args: Vec<u8>,
    /// Persisted metadata, including workflow relationships.
    pub metadata: MetadataStore,
    /// Optional Unix timestamp in seconds.
    pub run_at: Option<u64>,
    /// Optional maximum attempts.
    pub max_attempts: Option<usize>,
    /// Optional task priority.
    pub priority: Option<usize>,
    /// Optional queue-local idempotency key.
    pub idempotency_key: Option<String>,
}

impl DeferredTask {
    /// Reconstruct a task for a byte-based backend.
    pub fn into_task(self) -> Task<Vec<u8>> {
        let mut task = TaskBuilder::new(self.args)
            .task_id(self.task_id)
            .with_metadata(self.metadata);
        if let Some(value) = self.run_at {
            task = task.run_at_timestamp(value);
        }
        if let Some(value) = self.max_attempts {
            task = task.max_attempts(value);
        }
        if let Some(value) = self.priority {
            task = task.priority(value);
        }
        if let Some(value) = self.idempotency_key {
            task = task.idempotency_key(value);
        }
        task.build()
    }
}

/// Per-claim buffer read by persistence middleware on completion. A backend
/// must attach a fresh buffer to each claim and support the fenced completion
/// event before enabling it. Never share a buffer across claims.
#[derive(Debug, Clone, Default)]
pub struct DeferredCompletion(Arc<Mutex<Vec<DeferredTask>>>);

impl DeferredCompletion {
    /// Construct the typed staging handle to attach alongside this buffer.
    pub fn stager<Compact: 'static>(
        &self,
        encode: impl Fn(Compact) -> Result<Vec<u8>, BoxDynError> + Send + Sync + 'static,
    ) -> DeferredTasks<Compact> {
        let pending = self.clone();
        DeferredTasks(Arc::new(move |task: Task<Compact>| {
            let task_id = task
                .task_id()
                .ok_or("deferred successor requires a task ID")?
                .clone();
            // Workflows enqueue into the same queue. A different queue and
            // backend-specific runtime options are not part of this capability.
            if task.queue().is_some() {
                return Err("deferred successor must use the parent queue".into());
            }
            let metadata = task.metadata().clone();
            let run_at = task.run_at();
            let max_attempts = task.max_attempts();
            let priority = task.priority();
            let idempotency_key = task.idempotency_key().map(str::to_owned);
            let args = encode(task.args)?;
            pending
                .0
                .lock()
                .map_err(|_| "deferred successor buffer poisoned")?
                .push(DeferredTask {
                    task_id,
                    args,
                    metadata,
                    run_at,
                    max_attempts,
                    priority,
                    idempotency_key,
                });
            Ok(())
        }))
    }

    /// Drain the batch once, at parent completion.
    pub(crate) fn take(&self) -> Result<Vec<DeferredTask>, BoxDynError> {
        Ok(std::mem::take(
            &mut *self
                .0
                .lock()
                .map_err(|_| "deferred successor buffer poisoned")?,
        ))
    }
}

/// Typed workflow staging interface. Backends that do not attach this
/// extension retain their ordinary sink behavior.
pub struct DeferredTasks<Compact>(
    Arc<dyn Fn(Task<Compact>) -> Result<(), BoxDynError> + Send + Sync>,
);

impl<Compact> Clone for DeferredTasks<Compact> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<Compact> std::fmt::Debug for DeferredTasks<Compact> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeferredTasks").finish_non_exhaustive()
    }
}

impl<Compact> DeferredTasks<Compact> {
    /// Stage a successor without performing any backend I/O.
    pub fn stage(&self, task: Task<Compact>) -> Result<(), BoxDynError> {
        (self.0)(task)
    }
}
