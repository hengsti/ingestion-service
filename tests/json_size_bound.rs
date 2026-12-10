use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeMap;

use smarthome_ingest::{
    infrastructure::sink::{json::JsonEventEncoder, Encoder},
    model::messages::telemetry::{TelemetryRecord, TelemetryValue},
};

struct CountingAllocator;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        COUNTING.with(|counting| {
            if counting.get() {
                ALLOCATIONS.with(|count| count.set(count.get() + 1));
            }
        });
        // SAFETY: the allocator contract supplies a valid layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the allocator contract supplies the original pointer and layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

#[test]
fn json_bound_calculation_allocates_nothing_and_covers_numeric_and_escape_extremes() {
    let record = TelemetryRecord {
        route_id: "\0\"\n".into(),
        device_id: "é".into(),
        measurement: "measurement".into(),
        timestamp_ms: i64::MIN,
        tags: BTreeMap::from([("z".into(), "\u{1}\\\"".into())]),
        fields: BTreeMap::from([
            ("small".into(), TelemetryValue::Float(f64::from_bits(1))),
            ("large".into(), TelemetryValue::Float(f64::MAX)),
            ("min".into(), TelemetryValue::Integer(i64::MIN)),
            ("max".into(), TelemetryValue::Unsigned(u64::MAX)),
            ("text".into(), TelemetryValue::String("\0\n😀".into())),
        ]),
        source_topic: "input/é".into(),
        retained: Some(true),
    };

    COUNTING.with(|counting| counting.set(true));
    let bound = JsonEventEncoder.encoded_size_upper_bound(&record);
    COUNTING.with(|counting| counting.set(false));
    let allocations = ALLOCATIONS.with(Cell::get);

    let mut encoded = String::new();
    JsonEventEncoder.encode(&record, &mut encoded).unwrap();
    assert_eq!(allocations, 0);
    assert!(encoded.len() <= bound);
}
