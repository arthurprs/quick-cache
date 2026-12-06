#![no_main]
use libfuzzer_sys::fuzz_target;
use quick_cache_fuzz::{run_unsync, UnsyncInput};

fuzz_target!(|input: UnsyncInput<bool>| {
    run_unsync::<bool>(input);
});
