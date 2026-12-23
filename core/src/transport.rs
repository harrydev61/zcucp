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

    pub fn try_acquire(&mut self) -> bool {
        if self.credits == 0 {
            return false;
        }
        self.credits -= 1;
        true
    }

    pub fn update(&mut self, new_window: u32) {
        self.credits = new_window;
    }
}
