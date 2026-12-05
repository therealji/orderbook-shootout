use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, Ordering};

pub struct SpinLock {
    flag: AtomicBool,
}

impl Default for SpinLock {
    fn default() -> Self {
        Self::new()
    }
}

impl SpinLock {
    pub const fn new() -> Self {
        Self {
            flag: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn lock(&self) {
        while self.flag.swap(true, Ordering::Acquire) {
            while self.flag.load(Ordering::Relaxed) {
                std::hint::spin_loop();
            }
        }
    }

    #[inline]
    pub fn unlock(&self) {
        self.flag.store(false, Ordering::Release);
    }
}

#[repr(align(128))]
struct CacheLineAligned<T>(T);

pub struct RingBuffer<T: Copy> {
    size: usize,
    buffer: UnsafeCell<Box<[MaybeUninit<T>]>>,
    head: UnsafeCell<usize>,
    tail: UnsafeCell<usize>,
    lock: CacheLineAligned<SpinLock>,
}

unsafe impl<T: Copy + Send> Send for RingBuffer<T> {}
unsafe impl<T: Copy + Send> Sync for RingBuffer<T> {}

impl<T: Copy> RingBuffer<T> {
    pub fn new(size: usize) -> Self {
        let mut v: Vec<MaybeUninit<T>> = Vec::with_capacity(size);
        // SAFETY: MaybeUninit<T> doesn't require initialization
        unsafe {
            v.set_len(size);
        }
        Self {
            size,
            buffer: UnsafeCell::new(v.into_boxed_slice()),
            head: UnsafeCell::new(0),
            tail: UnsafeCell::new(0),
            lock: CacheLineAligned(SpinLock::new()),
        }
    }

    #[inline]
    fn buf_ptr(&self) -> *mut MaybeUninit<T> {
        // SAFETY: we only access this under the lock
        unsafe { (*self.buffer.get()).as_mut_ptr() }
    }

    pub fn push(&self, item: T) -> bool {
        self.lock.0.lock();
        unsafe {
            let tail = *self.tail.get();
            let head = *self.head.get();
            let next_tail = (tail + 1) % self.size;
            if next_tail == head {
                self.lock.0.unlock();
                return false;
            }
            *self.buf_ptr().add(tail) = MaybeUninit::new(item);
            *self.tail.get() = next_tail;
        }
        self.lock.0.unlock();
        true
    }

    pub fn pop(&self, item: &mut T) -> bool {
        self.lock.0.lock();
        unsafe {
            let head = *self.head.get();
            let tail = *self.tail.get();
            if head == tail {
                self.lock.0.unlock();
                return false;
            }
            *item = (*self.buf_ptr().add(head)).assume_init();
            *self.head.get() = (head + 1) % self.size;
        }
        self.lock.0.unlock();
        true
    }

    pub fn push_block(&self, item: T) -> bool {
        loop {
            self.lock.0.lock();
            unsafe {
                let tail = *self.tail.get();
                let head = *self.head.get();
                let next_tail = (tail + 1) % self.size;
                if next_tail != head {
                    *self.buf_ptr().add(tail) = MaybeUninit::new(item);
                    *self.tail.get() = next_tail;
                    self.lock.0.unlock();
                    return true;
                }
            }
            self.lock.0.unlock();
            std::thread::yield_now();
        }
    }

    pub fn push_batch(&self, items: &[T]) -> bool {
        let count = items.len();
        if count == 0 {
            return true;
        }
        self.lock.0.lock();
        unsafe {
            let tail = *self.tail.get();
            let head = *self.head.get();
            let available = (self.size + head - tail - 1) % self.size;
            if count > available {
                self.lock.0.unlock();
                return false;
            }

            let first_chunk = std::cmp::min(count, self.size - tail);
            std::ptr::copy_nonoverlapping(
                items.as_ptr() as *const MaybeUninit<T>,
                self.buf_ptr().add(tail),
                first_chunk,
            );
            if first_chunk < count {
                std::ptr::copy_nonoverlapping(
                    (items.as_ptr().add(first_chunk)) as *const MaybeUninit<T>,
                    self.buf_ptr(),
                    count - first_chunk,
                );
            }
            *self.tail.get() = (tail + count) % self.size;
        }
        self.lock.0.unlock();
        true
    }

    pub fn pop_batch(&self, dest: &mut [T]) -> usize {
        let max_count = dest.len();
        self.lock.0.lock();
        unsafe {
            let head = *self.head.get();
            let tail = *self.tail.get();
            if head == tail {
                self.lock.0.unlock();
                return 0;
            }
            let available = (self.size + tail - head) % self.size;
            let count = std::cmp::min(max_count, available);

            let first_chunk = std::cmp::min(count, self.size - head);
            std::ptr::copy_nonoverlapping(
                self.buf_ptr().add(head),
                dest.as_mut_ptr() as *mut MaybeUninit<T>,
                first_chunk,
            );
            if first_chunk < count {
                std::ptr::copy_nonoverlapping(
                    self.buf_ptr(),
                    (dest.as_mut_ptr().add(first_chunk)) as *mut MaybeUninit<T>,
                    count - first_chunk,
                );
            }
            *self.head.get() = (head + count) % self.size;
            self.lock.0.unlock();
            count
        }
    }

    pub fn len(&self) -> usize {
        self.lock.0.lock();
        let count = unsafe {
            let tail = *self.tail.get();
            let head = *self.head.get();
            (self.size + tail - head) % self.size
        };
        self.lock.0.unlock();
        count
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
