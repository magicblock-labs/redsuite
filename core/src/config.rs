#[derive(Clone, Debug, Default)]
pub struct ExecutionConfig {
    pub seed: u64,
    pub stop: Option<tokio::sync::watch::Receiver<bool>>,
}

impl ExecutionConfig {
    pub fn stopped(&self) -> bool {
        self.stop.as_ref().is_some_and(|stop| *stop.borrow())
    }
}
