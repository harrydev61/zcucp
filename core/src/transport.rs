/// Credit-based backpressure controller (Section 7.2).
#[derive(Debug, Clone)]
pub struct CreditWindow {
    credits: u32,
}

impl CreditWindow {
    pub fn new(initial_credits: u32) -> Self {
        Self {
            credits: initial_credits,
        }
    }

    pub fn available(&self) -> u32 {
        self.credits
    }

    /// Consumes one credit before sending a `CHUNK_FRAME`. Returns `false` if paused (`credits == 0`).
    pub fn try_acquire(&mut self) -> bool {
        if self.credits == 0 {
            return false;
        }
        self.credits -= 1;
        true
    }

    /// Updates available credits from `CHUNK_ACK.credit_window`.
    pub fn update(&mut self, new_window: u32) {
        self.credits = new_window;
    }
}
