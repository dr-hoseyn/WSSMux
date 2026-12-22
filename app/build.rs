fn main() {
    // The debug client polls nested futures on the main thread. MSVC's
    // default executable stack is smaller than the Linux service stack.
    if std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        println!("cargo:rustc-link-arg-bin=wssmux=/STACK:8388608");
    }
}
