#[path = "common/measure.rs"]
mod measure;
#[cfg(all(target_os = "linux", target_env = "musl"))]
#[global_allocator]
static COUNTS: stats_alloc::StatsAlloc<mimalloc::MiMalloc> =
    stats_alloc::StatsAlloc::new(mimalloc::MiMalloc);
#[cfg(not(all(target_os = "linux", target_env = "musl")))]
#[global_allocator]
static COUNTS: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
fn main() {
    measure::run(Some(|| {
        let s = COUNTS.stats();
        (s.allocations + s.reallocations, s.bytes_allocated)
    }))
}
