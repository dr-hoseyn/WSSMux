#[path = "common/bench.rs"]
mod bench;
#[global_allocator]
static COUNTS: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
fn main() {
    bench::run(Some(|| {
        let s = COUNTS.stats();
        (s.allocations + s.reallocations, s.bytes_allocated)
    }))
}
