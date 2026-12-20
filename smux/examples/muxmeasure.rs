#[path = "common/measure.rs"]
mod measure;
#[cfg(all(target_os = "linux", target_env = "musl"))]
#[global_allocator]
static HEAP: mimalloc::MiMalloc = mimalloc::MiMalloc;
fn main() {
    measure::run(None)
}
