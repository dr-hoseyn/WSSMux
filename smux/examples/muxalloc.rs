#[path = "common/measure.rs"]
mod measure;
// stats_alloc 0.1.10 only provides a const system allocator on stable Rust.
// Count requests consistently across targets. muxmeasure and the service
// still use mimalloc on musl for timing measurements.
#[global_allocator]
static COUNTS: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
fn main() {
    measure::run(Some(|| {
        let s = COUNTS.stats();
        (s.allocations + s.reallocations, s.bytes_allocated)
    }))
}
