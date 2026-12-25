#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    wssmux_websocket::fuzz_upgrade(data);
});
