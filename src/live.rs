//! Settings that can be replaced while others read them.

use parking_lot::Mutex;
use std::ops::Deref;
use std::sync::atomic::{AtomicPtr, Ordering};

/// Reads like a `T`, always the newest. Older ones stay in memory as long as this does, since somebody may still look at
/// them: for small things that seldom change.
pub struct Live<T> {
    now: AtomicPtr<T>,
    old: Mutex<Vec<*mut T>>,
}
// The pointers are to values that it owns, and gives out as shared references only.
unsafe impl<T: Send + Sync> Send for Live<T> {}
unsafe impl<T: Send + Sync> Sync for Live<T> {}

impl<T> Live<T> {
    pub fn new(t: T) -> Self {
        Live { now: AtomicPtr::new(Box::into_raw(Box::new(t))), old: Default::default() }
    }
    pub fn set(&self, t: T) {
        let old = self.now.swap(Box::into_raw(Box::new(t)), Ordering::AcqRel);
        self.old.lock().push(old);
    }
}
impl<T> Deref for Live<T> {
    type Target = T;
    fn deref(&self) -> &T {
        // It is valid until `self` ends.
        unsafe { &*self.now.load(Ordering::Acquire) }
    }
}
impl<T> Drop for Live<T> {
    fn drop(&mut self) {
        let all = self.old.get_mut().drain(..).chain([*self.now.get_mut()]);
        all.for_each(|p| drop(unsafe { Box::from_raw(p) }));
    }
}

#[cfg(test)]
mod tests {
    use super::Live;
    use std::sync::Arc;

    #[test]
    fn replaced_while_read() {
        let (value, l) = (Arc::new(0), Live::new((0, Arc::new(0))));
        l.set((1, value.clone()));
        let first = &*l;
        l.set((2, value.clone()));
        assert_eq!((first.0, l.0), (1, 2));
        std::thread::scope(|s| {
            s.spawn(|| (3..1_000).for_each(|i| l.set((i, value.clone()))));
            s.spawn(|| (0..10_000).fold(0, |last, _| (l.0 >= last).then_some(l.0).expect("never goes back")));
        });
        assert_eq!(Arc::strong_count(&value), 1_000);
        drop(l);
        assert_eq!(Arc::strong_count(&value), 1);
    }
}
