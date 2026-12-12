//! 验证 `from_core` 能把内核外壳与等待队列的分配器拆开。
//!
//! Verifies `from_core` decouples the core shell allocator from the wait queue
//! allocator.

#![feature(allocator_ext)]

extern crate alloc;

use alloc::alloc::Global;
use core::{
    alloc::{AllocError, Allocator, AllocatorClone, Layout},
    ptr::NonNull,
    task::{Context, Poll, Waker},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use atomic_sync::rwlock::cooperative::{
    CooperativeRwCore, CooperativeRwLock as HeapLock,
};
use atomic_sync::rwlock::cooperative_arena::{
    CooperativeRwCoreArena, CooperativeRwLock as ArenaLock,
};
use atomic_sync::x_deps::atomex::StrictOrderings;

/// 计数型分配器：把每次 `allocate` 转发给 `Global`，同时累加计数。
///
/// Counting allocator: forwards every `allocate` to `Global` and bumps a
/// counter so tests can observe whether a path really used this allocator.
#[derive(Clone, Default)]
struct CountingAlloc {
    allocs_: Arc<AtomicUsize>,
}

// SAFETY: 只是把调用转发给 `Global`，并额外做一次原子计数；不改变内存
// 生命周期、对齐或释放语义。
unsafe impl Allocator for CountingAlloc {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.allocs_.fetch_add(1, Ordering::Relaxed);
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: 调用方保证该指针来自本分配器（即 `Global`）且布局一致。
        unsafe { Global.deallocate(ptr, layout) }
    }
}

// SAFETY: `CountingAlloc` 是 `Allocator + Clone`；其内存语义与 `Global` 完全
// 一致，克隆出的句柄共享同一个计数，不会使已分配内存失效。
unsafe impl AllocatorClone for CountingAlloc {}

impl CountingAlloc {
    fn count_(&self) -> usize {
        self.allocs_.load(Ordering::Relaxed)
    }
}

/// 验证堆分配版：Box 外壳走 `Global`，等待节点走 `CountingAlloc`。
///
/// Verifies the heap-backed variant: the Box shell uses `Global` while wait
/// nodes use `CountingAlloc`.
///
/// - 手段：用 `from_core` 构造锁，外壳分配器为 `Global`、等待队列分配器为
///   `CountingAlloc`；写者持有时排队一个读者，观察计数增长。
/// - 判断：排队后计数严格增长，且锁在释放写者后能正常放行读者。
#[test]
fn heap_core_and_wait_queue_can_use_different_allocators() {
    let wait_alloc = CountingAlloc::default();
    let counter = wait_alloc.clone();
    let core = Box::new_in(
        CooperativeRwCore::<usize, AtomicUsize, StrictOrderings, CountingAlloc>::new_in(
            AtomicUsize::new(0),
            wait_alloc,
        ),
        Global,
    );
    let lock = HeapLock::from_core(0u64, core);
    let base = counter.count_();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut ws = lock.acquire_session();
    let w = ws.try_write().expect("writer");
    let mut rs = lock.acquire_session();
    let mut fut = core::pin::pin!(rs.read_async().into_future());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "读者应先排队");
    let after_queue = counter.count_();
    assert!(
        after_queue > base,
        "等待队列必须使用独立分配器：{base} -> {after_queue}"
    );

    drop(w);
    let mut spins = 0usize;
    let g = loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(g)) => break g,
            Poll::Ready(Err(e)) => panic!("领取失败：{e:?}"),
            Poll::Pending => {
                spins += 1;
                assert!(spins < (1 << 22), "读者未被放行");
                core::hint::spin_loop();
            }
        }
    };
    drop(g);
}

/// 验证 Arena 版：Box 外壳走 `Global`，chunk 走 `CountingAlloc`。
///
/// Verifies the Arena variant: the Box shell uses `Global` while chunks use
/// `CountingAlloc`.
///
/// - 手段：用 `from_core` 构造锁，外壳分配器为 `Global`、Arena chunk 分配器
///   为 `CountingAlloc`；写者持有时排队一个读者，触发 chunk 分配。
/// - 判断：排队后计数严格增长，且锁在释放写者后能正常放行读者。
#[test]
fn arena_core_and_wait_queue_can_use_different_allocators() {
    let wait_alloc = CountingAlloc::default();
    let counter = wait_alloc.clone();
    let core = Box::new_in(
        CooperativeRwCoreArena::<usize, AtomicUsize, StrictOrderings, CountingAlloc>::new_in(
            AtomicUsize::new(0),
            wait_alloc,
        ),
        Global,
    );
    let lock = ArenaLock::from_core(0u64, core);
    let base = counter.count_();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut ws = lock.acquire_session();
    let w = ws.try_write().expect("writer");
    let mut rs = lock.acquire_session();
    let mut fut = core::pin::pin!(rs.read_async().into_future());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "读者应先排队");
    let after_queue = counter.count_();
    assert!(
        after_queue > base,
        "Arena chunk 必须使用独立分配器：{base} -> {after_queue}"
    );

    drop(w);
    let mut spins = 0usize;
    let g = loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(g)) => break g,
            Poll::Ready(Err(e)) => panic!("领取失败：{e:?}"),
            Poll::Pending => {
                spins += 1;
                assert!(spins < (1 << 22), "读者未被放行");
                core::hint::spin_loop();
            }
        }
    };
    drop(g);
}
