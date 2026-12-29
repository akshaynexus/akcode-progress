use std::io;
use std::time::Duration;

use akcode_progress::{BuildReporter, UiOptions};

fn main() {
    let build = BuildReporter::new("release-upload", "Release Upload 1.0.7");
    let batch = build
        .upload_batch(2, 2 * 1024 * 1024)
        .with_stage_prefix("Uploading to GitHub")
        .with_transfer_target("GitHub Release v1.0.7")
        .with_ui_options(UiOptions::detailed_transfer())
        .with_summary_lane("total", "All Artifacts");

    for (id, name) in [("dmg", "AK-Code-arm64.dmg"), ("apk", "AK-Code-Nitro.apk")] {
        let file = batch
            .start_file(id, name, 1024 * 1024)
            .with_transfer_target(format!("releases/{name}"));
        let data = vec![0u8; 1024 * 1024];
        let mut reader = file.wrap_reader(data.as_slice());
        let mut sink = io::sink();
        io::copy(&mut reader, &mut sink).expect("copy");
        file.verifying("Verifying SHA-256");
        std::thread::sleep(Duration::from_millis(50));
        file.finish();
    }

    batch.finish("Published 2 verified assets");
    build.finish();
}
