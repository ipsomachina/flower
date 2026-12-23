//! Count allocations only on the synchronous measured engine thread. Do
//! one independent diagnostic invocation after timing, with identical data.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

struct Meter;
#[global_allocator]
static METER: Meter = Meter;
#[derive(Clone, Copy, Default)]
struct Count {
    calls: usize,
    live: isize,
    peak: isize,
}
thread_local! {
    static COUNT: Cell<Option<Count>> = const { Cell::new(None) };
}
fn change(bytes: isize, new: bool) {
    COUNT.with(|cell| {
        if let Some(mut count) = cell.get() {
            count.calls += usize::from(new);
            count.live += bytes;
            count.peak = count.peak.max(count.live);
            cell.set(Some(count));
        }
    });
}
// SAFETY: every allocation and deallocation is directly delegated to System
// with unchanged arguments. Bookkeeping uses const TLS and never allocates.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the allocator contract supplies a valid layout.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            change(layout.size() as isize, true);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        change(-(layout.size() as isize), false);
        // SAFETY: caller supplies the same pointer and layout System allocated.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: ptr and layout are unchanged and size comes from the caller.
        let next = unsafe { System.realloc(ptr, layout, size) };
        if !next.is_null() {
            change(size as isize - layout.size() as isize, true);
        }
        next
    }
}
pub fn count<T>(call: impl FnOnce() -> T) -> (T, usize, isize) {
    let (result, calls, peak, _) = count_retained(call);
    (result, calls, peak)
}

/// Net allocations on this thread after the measured closure returns.
pub fn count_retained<T>(call: impl FnOnce() -> T) -> (T, usize, isize, isize) {
    COUNT.with(|c| c.set(Some(Count::default())));
    let result = call();
    let count = COUNT.with(|c| c.take()).unwrap();
    (result, count.calls, count.peak, count.live)
}
