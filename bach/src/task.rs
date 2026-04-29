use crate::executor::Handle;
use core::{
    future::{poll_fn, Future},
    panic::Location,
    task::Poll,
};

crate::scope::define!(scope, Handle);

mod join;
pub(crate) mod spawn;
pub(crate) mod supervisor;
#[cfg(feature = "task-trace")]
pub(crate) mod trace;
pub(crate) mod waker;

pub use join::{JoinError, JoinHandle};

#[track_caller]
pub fn spawn<F, T>(future: F) -> JoinHandle<T>
where
    F: 'static + Future<Output = T> + Send,
    T: 'static + Send,
{
    spawn_at(future, "", Location::caller())
}

#[track_caller]
pub fn spawn_named<F, N, T>(future: F, name: N) -> JoinHandle<T>
where
    F: 'static + Future<Output = T> + Send,
    N: core::fmt::Display,
    T: 'static + Send,
{
    spawn_at(future, name, Location::caller())
}

/// Internal: spawn with an explicit caller location so `#[track_caller]`
/// propagates correctly through closures and extension-trait wrappers.
pub(crate) fn spawn_at<F, N, T>(future: F, name: N, location: &'static Location<'static>) -> JoinHandle<T>
where
    F: 'static + Future<Output = T> + Send,
    N: core::fmt::Display,
    T: 'static + Send,
{
    scope::borrow_with(|handle| {
        // try to inherit the parent group
        crate::group::scope::try_borrow_with(|group| {
            if let Some(group) = group {
                handle.spawn_named_at(crate::group::Grouped::new(future, *group), name, location)
            } else {
                handle.spawn_named_at(future, name, location)
            }
        })
    })
}

pub async fn yield_now() {
    let mut pending = true;
    poll_fn(|cx| {
        if core::mem::take(&mut pending) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(())
    })
    .await
}

pub mod primary {
    use super::*;
    use alloc::sync::Arc;
    use core::sync::atomic::{AtomicU64, Ordering};
    use pin_project_lite::pin_project;

    #[track_caller]
    pub fn spawn<F, T>(future: F) -> JoinHandle<T>
    where
        F: 'static + Future<Output = T> + Send,
        T: 'static + Send,
    {
        super::spawn_at(create(future), "", Location::caller())
    }

    #[track_caller]
    pub fn spawn_named<F, N, T>(future: F, name: N) -> JoinHandle<T>
    where
        F: 'static + Future<Output = T> + Send,
        N: core::fmt::Display,
        T: 'static + Send,
    {
        super::spawn_at(create(future), name, Location::caller())
    }

    #[derive(Debug)]
    pub struct Guard(Arc<AtomicU64>);

    impl Guard {
        pub(crate) fn new(count: Arc<AtomicU64>) -> Self {
            count.fetch_add(1, Ordering::SeqCst);
            Self(count)
        }
    }

    impl Clone for Guard {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::SeqCst);
            Self(self.0.clone())
        }
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    pub fn guard() -> Guard {
        scope::borrow_with(|h| h.primary_guard())
    }

    pub fn create<F: Future>(future: F) -> Wrapped<F> {
        let guard = guard();
        Wrapped {
            inner: future,
            guard,
        }
    }

    pin_project! {
        pub struct Wrapped<F> {
            #[pin]
            inner: F,
            guard: Guard,
        }
    }

    impl<F: Future> Future for Wrapped<F> {
        type Output = F::Output;

        fn poll(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            self.project().inner.poll(cx)
        }
    }
}

pub use info::Info;

pub(crate) mod info {
    use super::*;
    use crate::{
        define,
        tracing::{info_span, Span},
    };
    use core::panic::Location;
    use pin_project_lite::pin_project;
    use std::sync::Arc;
    #[cfg(feature = "task-trace")]
    use std::{
        collections::HashMap,
        sync::Mutex,
    };

    define!(scope, Info);

    #[derive(Clone, Debug)]
    pub struct Info {
        id: u64,
        name: Option<Arc<str>>,
        /// FNV-1a hash of (spawn_site, parent_hash, per-parent-per-site counter).
        /// Stable across runs of the same binary; used for cross-run correlation.
        #[cfg(feature = "task-trace")]
        signature_hash: u64,
        /// Counter incremented each time this task spawns a child at a given
        /// source location, making sibling tasks distinguishable.
        #[cfg(feature = "task-trace")]
        child_counters: Arc<Mutex<HashMap<(u32, u32, &'static str), u64>>>,
    }

    impl Info {
        pub fn current() -> Self {
            scope::borrow_with(|v| v.clone())
        }

        pub fn id(&self) -> u64 {
            self.id
        }

        pub fn name(&self) -> Option<&str> {
            self.name.as_deref()
        }

        #[cfg(feature = "task-trace")]
        pub fn signature_hash(&self) -> u64 {
            self.signature_hash
        }

        /// Returns the next spawn counter for `location` and increments it.
        /// Siblings spawned from the same site in a loop each get a unique,
        /// deterministic counter value.
        #[cfg(feature = "task-trace")]
        pub(crate) fn next_child_counter(&self, location: &'static Location<'static>) -> u64 {
            let key = (location.line(), location.column(), location.file());
            let mut map = self.child_counters.lock().unwrap();
            let slot = map.entry(key).or_insert(0);
            let val = *slot;
            *slot += 1;
            val
        }
    }

    /// FNV-1a hash combining spawn-site location, parent signature, and sibling
    /// counter into a value that is stable across runs of the same binary.
    #[cfg(feature = "task-trace")]
    fn fnv1a_signature(
        location: &'static Location<'static>,
        parent_hash: u64,
        counter: u64,
    ) -> u64 {
        const OFFSET: u64 = 0xcbf29ce484222325;
        const PRIME: u64 = 0x00000100000001b3;
        let mut h = OFFSET;
        for &b in location.file().as_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(PRIME);
        }
        for &b in location.line().to_le_bytes().iter() {
            h ^= b as u64;
            h = h.wrapping_mul(PRIME);
        }
        for &b in location.column().to_le_bytes().iter() {
            h ^= b as u64;
            h = h.wrapping_mul(PRIME);
        }
        for &b in parent_hash.to_le_bytes().iter() {
            h ^= b as u64;
            h = h.wrapping_mul(PRIME);
        }
        for &b in counter.to_le_bytes().iter() {
            h ^= b as u64;
            h = h.wrapping_mul(PRIME);
        }
        h
    }

    pin_project! {
        pub struct WithInfo<F> {
            #[pin]
            inner: F,
            info: Info,
            span: Span,
        }
    }

    impl<F> WithInfo<F> {
        #[cfg(feature = "task-trace")]
        pub fn info(&self) -> &Info {
            &self.info
        }

        /// `location` is the call site of the outermost public spawn function.
        /// It is used (under `task-trace`) to compute a stable signature hash.
        pub fn new(inner: F, id: u64, name: &Arc<str>, location: &'static Location<'static>) -> Self {
            // Suppress unused-variable warning when task-trace is disabled.
            #[cfg(not(feature = "task-trace"))]
            let _ = location;

            let name = if name.is_empty() {
                None
            } else {
                Some(name.clone())
            };
            let span = if let Some(name) = &name {
                let _ = name;
                info_span!("task", task = ?name)
            } else {
                info_span!("task", task = id)
            };

            #[cfg(feature = "task-trace")]
            let (signature_hash, child_counters) = {
                // Read the parent task's signature (if we are being spawned from
                // within a running task) and get/increment its per-site counter.
                let (parent_hash, spawn_counter) = scope::try_borrow_with(|opt| {
                    match opt {
                        Some(parent) => {
                            let counter = parent.next_child_counter(location);
                            (parent.signature_hash, counter)
                        }
                        None => (0u64, 0u64),
                    }
                });
                let hash = fnv1a_signature(location, parent_hash, spawn_counter);
                (hash, Arc::new(Mutex::new(HashMap::new())))
            };

            let info = Info {
                id,
                name,
                #[cfg(feature = "task-trace")]
                signature_hash,
                #[cfg(feature = "task-trace")]
                child_counters,
            };
            Self { inner, info, span }
        }
    }

    impl<F: Future> Future for WithInfo<F> {
        type Output = F::Output;

        fn poll(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            let this = self.project();
            let (_info, res) = scope::with(this.info.clone(), || {
                this.span.in_scope(|| this.inner.poll(cx))
            });
            res
        }
    }
}
