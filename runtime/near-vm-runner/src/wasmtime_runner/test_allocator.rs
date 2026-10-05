use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// Counts the bytes each thread holds allocated, rounded up to the power of two an allocator
/// size class can reach. The loaded-module tests assume deserialization and linking occur on
/// the calling thread.
struct CountingAllocator;

thread_local! {
    static LIVE_BYTES: Cell<i64> = const { Cell::new(0) };
}

pub(crate) fn live_bytes() -> i64 {
    LIVE_BYTES.with(Cell::get)
}

fn footprint(size: usize) -> i64 {
    size.next_power_of_two().max(16) as i64
}

fn record(delta: i64) {
    let _ = LIVE_BYTES.try_with(|live| live.set(live.get() + delta));
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record(footprint(layout.size()));
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            record(footprint(layout.size()));
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        record(-footprint(layout.size()));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            record(footprint(new_size) - footprint(layout.size()));
        }
        new_ptr
    }
}

/// Both Wasmtime versions share the same test binary and allocator.
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
