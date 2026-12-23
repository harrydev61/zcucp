use zcucp::state::SessionState;
use zcucp::transport::CreditWindow;

fn main() {
    let state = SessionState::Init
        .start_streaming()
        .expect("Init -> Streaming");
    let mut credits = CreditWindow::new(8);
    assert!(credits.try_acquire());
    println!(
        "db_batch_migrate example: state={}, remaining_credits={}",
        state.as_str(),
        credits.available()
    );
}
