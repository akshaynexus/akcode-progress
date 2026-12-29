use std::io::Write;
use std::time::Duration;

use akcode_progress::{BuildReporter, UiOptions};

fn main() {
    let build = BuildReporter::new("firmware-download", "Firmware Package 2.4.0");
    let batch = build
        .download_batch(2, 2 * 1024 * 1024)
        .with_stage_prefix("Downloading from CDN")
        .with_transfer_target("cdn.example.com/firmware/2.4.0")
        .with_ui_options(UiOptions::detailed_transfer())
        .with_summary_lane("total", "All Images");

    for (id, name) in [("boot", "boot.img"), ("system", "system.img")] {
        let file = batch
            .start_file(id, name, 1024 * 1024)
            .with_transfer_target(format!("cdn.example.com/firmware/2.4.0/{name}"));
        let mut writer = file.wrap_writer(std::io::sink());
        let chunk = vec![0u8; 256 * 1024];
        for _ in 0..4 {
            writer.write_all(&chunk).expect("write");
            std::thread::sleep(Duration::from_millis(25));
        }
        writer.flush().expect("flush");
        file.verifying("Verifying SHA-256");
        std::thread::sleep(Duration::from_millis(50));
        file.finish();
    }

    batch.finish("Downloaded 2 verified images");
    build.finish();
}
