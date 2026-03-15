#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressUpdate {
    pub phase: ProgressPhase,
    pub reasoning_preview: String,
    pub output_preview: String,
    pub terminal: TerminalState,
}

impl Default for ProgressUpdate {
    fn default() -> Self {
        Self {
            phase: ProgressPhase::Initializing,
            reasoning_preview: String::new(),
            output_preview: String::new(),
            terminal: TerminalState::Running,
        }
    }
}

impl ProgressUpdate {
    pub fn completed(output_preview: String) -> Self {
        Self {
            phase: ProgressPhase::Finalizing,
            reasoning_preview: String::new(),
            output_preview,
            terminal: TerminalState::Succeeded,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgressPhase {
    Initializing,
    Working,
    Tool { name: String, status: ToolStatus },
    Finalizing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolStatus {
    Pending,
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalState {
    Running,
    Succeeded,
    Failed { message: String },
}
