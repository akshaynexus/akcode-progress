use akcode_progress::BuildReporter;
use std::thread;
use std::time::Duration;

fn main() {
    let build = BuildReporter::new("build-android-rom-1", "oneios-tool · Android ROM")
        .group_id("android-rom")
        .pid(std::process::id());

    #[cfg(feature = "resources")]
    let build = build.with_resource_sampling(Duration::from_secs(1));

    let kernel = build.lane("kernel", "Kernel (GKI)");
    let system = build.lane("system", "System Image");
    let vendor = build.lane("vendor", "Vendor HALs");

    let t1 = thread::spawn(move || {
        kernel.set_pid(std::process::id());
        for i in (0..=250).step_by(25) {
            kernel.set_detail(format!("clang drivers/gpu/drm/unit_{i}.c"));
            kernel.set_progress(i, 250, "objs");
            thread::sleep(Duration::from_millis(90));
        }
        kernel.finish();
    });

    let t2 = thread::spawn(move || {
        system.set_pid(std::process::id());
        for i in (0..=400).step_by(40) {
            system.set_detail(format!("soong //frameworks/base:target_{i}"));
            system.set_progress(i, 400, "targets");
            thread::sleep(Duration::from_millis(120));
        }
        system.finish();
    });

    let t3 = thread::spawn(move || {
        vendor.set_pid(std::process::id());
        for i in (0..=150).step_by(25) {
            vendor.set_detail(format!("ninja vendor/qcom/hal_{i}"));
            vendor.set_progress(i, 150, "libs");
            thread::sleep(Duration::from_millis(100));
        }
        vendor.finish();
    });

    let _ = t1.join();
    let _ = t2.join();
    let _ = t3.join();

    build.finish();
}
