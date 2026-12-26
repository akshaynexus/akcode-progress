use akcode_progress::StageProgress;
use std::thread;
use std::time::Duration;

fn main() {
    let mut pipeline = StageProgress::new(
        "OneIOS Release",
        &[
            "Download base image",
            "Patch system overlay",
            "Pack super.img",
            "Sign & verify",
        ],
    );

    for stage in 0..4 {
        pipeline.enter_stage(stage);
        for pct in (0..=100).step_by(20) {
            pipeline.set_stage_percent(pct);
            thread::sleep(Duration::from_millis(80));
        }
    }

    pipeline.finish();
}
