#![no_main]
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use quick_cache_fuzz::{run_unsync, PinModel, UnsyncInput};
use std::cell::Cell;

#[derive(Debug, Clone, Copy, Arbitrary, Default)]
struct PinState {
    is_pinned: bool,
    remaining: u8,
}

#[derive(Debug, Clone)]
struct DynamicPin(Cell<PinState>);

impl PinModel for DynamicPin {
    type Input = PinState;

    fn from_input(input: PinState) -> Self {
        Self(Cell::new(input))
    }

    fn check_pinned(&self, frozen: bool) -> bool {
        let mut pinned = self.0.get();
        if !frozen && pinned.remaining != 0 {
            pinned.remaining -= 1;
            if pinned.remaining == 0 {
                pinned.is_pinned = !pinned.is_pinned;
            }
            self.0.set(pinned);
        }
        pinned.is_pinned
    }

    fn is_pinned_now(&self) -> bool {
        self.0.get().is_pinned
    }

    fn is_dynamic() -> bool {
        true
    }
}

fuzz_target!(|input: UnsyncInput<PinState>| {
    run_unsync::<DynamicPin>(input);
});
