use std::num::ParseIntError;

use apalis_core::{
    backend::{TaskSinkError, WireFormatBackend, persistence::DeferredTasks},
    task::{
        Task,
        metadata::{Metadata, MetadataError, MetadataStore},
    },
};
use serde::{Deserialize, Serialize};

/// Context information for the current step in the workflow
#[derive(Debug)]
pub struct StepContext<B>
where
    B: WireFormatBackend,
{
    /// Index of the current step
    pub current_step: usize,
    /// Backend associated with the current step
    pub backend: B,
    /// Indicates if there is a next step
    pub has_next: bool,
    pub(crate) deferred: Option<DeferredTasks<B::Compact>>,
}

impl<B> Clone for StepContext<B>
where
    B: WireFormatBackend + Clone,
{
    fn clone(&self) -> Self {
        Self {
            current_step: self.current_step,
            backend: self.backend.clone(),
            has_next: self.has_next,
            deferred: self.deferred.clone(),
        }
    }
}
impl<B> StepContext<B>
where
    B: WireFormatBackend,
{
    /// Creates a new StepContext
    pub fn new(backend: B, idx: usize, has_next: bool) -> Self {
        Self {
            current_step: idx,
            backend,
            has_next,
            deferred: None,
        }
    }
}

impl<B, Err> StepContext<B>
where
    B: WireFormatBackend + futures_sink::Sink<Task<B::Compact>, Error = Err> + Unpin,
{
    pub(crate) async fn enqueue(
        &mut self,
        task: Task<B::Compact>,
    ) -> Result<(), TaskSinkError<Err>> {
        use futures_util::SinkExt;
        if let Some(stager) = &self.deferred {
            stager.stage(task).map_err(TaskSinkError::CodecError)
        } else {
            self.backend
                .send(task)
                .await
                .map_err(TaskSinkError::PushError)
        }
    }
}

/// Metadata stored in each task for workflow processing
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct WorkflowContext {
    /// Index of the step in the workflow
    pub step_index: usize,
}

#[non_exhaustive]
/// Represents an invalid [`WorkflowContext`] state
#[derive(Debug, thiserror::Error)]
pub enum WorkflowContextError {
    /// An entry for the key is missing
    #[error("the data for key {WORKFLOW_CONTEXT_KEY} is missing")]
    MissingKey,
    /// Could not parse the value provided
    #[error("Could not parse key {WORKFLOW_CONTEXT_KEY}")]
    Parse(#[from] ParseIntError),

    /// Duplicate entry
    #[error("Duplicate entry: {0}")]
    DuplicateEntry(#[from] MetadataError),

    /// No step is registered at the requested index.
    #[error("Workflow step {0} does not exist")]
    UnknownStep(usize),
}

const WORKFLOW_CONTEXT_KEY: &str = "apalis_workflow.context.step_index";

impl Metadata for WorkflowContext {
    type Error = WorkflowContextError;

    fn extract(map: &MetadataStore) -> Result<Self, Self::Error> {
        let step_index = map
            .get(WORKFLOW_CONTEXT_KEY)
            .ok_or(WorkflowContextError::MissingKey)?
            .parse::<usize>()
            .map_err(WorkflowContextError::Parse)?;

        Ok(Self { step_index })
    }

    fn inject(&self, map: &mut MetadataStore) -> Result<(), WorkflowContextError> {
        map.insert(WORKFLOW_CONTEXT_KEY, self.step_index.to_string())?;
        Ok(())
    }
}

impl WorkflowContext {
    /// Resolve a linear workflow's current edge and the context for its successor.
    /// A sequence of N states has N-1 executable edges. A terminal state cannot
    /// be dispatched, and the last edge returns no successor.
    pub fn linear_transition<'a, T>(
        &self,
        states: &'a [T],
    ) -> Result<(&'a T, &'a T, Option<Self>), WorkflowContextError> {
        let i = self.step_index;
        let [from, to, rest @ ..] = states.get(i..).unwrap_or_default() else {
            return Err(WorkflowContextError::UnknownStep(i));
        };
        Ok((
            from,
            to,
            (!rest.is_empty()).then_some(Self { step_index: i + 1 }),
        ))
    }

    /// Prepare a byte-encoded step for transactional persistence without a sink write.
    pub fn deferred_task(
        &self,
        task_id: apalis_core::task::task_id::TaskId,
        args: Vec<u8>,
    ) -> Result<apalis_core::backend::persistence::DeferredTask, WorkflowContextError> {
        let mut metadata = MetadataStore::new();
        self.inject(&mut metadata)?;
        Ok(apalis_core::backend::persistence::DeferredTask {
            task_id,
            args,
            metadata,
            run_at: None,
            max_attempts: None,
            priority: None,
            idempotency_key: None,
        })
    }
}

#[cfg(test)]
mod linear_tests {
    use super::*;

    #[test]
    fn linear_edges_resume_from_persisted_metadata_and_stop_at_terminal() {
        let states = ["a", "b", "c"];
        let (from, to, next) = WorkflowContext::default()
            .linear_transition(&states)
            .unwrap();
        assert_eq!((*from, *to), ("a", "b"));
        let task = next
            .unwrap()
            .deferred_task(
                apalis_core::task::task_id::TaskId::from_string("id"),
                vec![],
            )
            .unwrap();
        let restored = WorkflowContext::extract(&task.metadata).unwrap();
        let (from, to, next) = restored.linear_transition(&states).unwrap();
        assert_eq!((*from, *to), ("b", "c"));
        assert!(next.is_none());
        for step_index in [2, usize::MAX] {
            assert!(
                WorkflowContext { step_index }
                    .linear_transition(&states)
                    .is_err()
            );
        }
    }
}
