pub struct PriceBitset {
    data: Vec<u64>,
    size: usize,
}

impl PriceBitset {
    pub fn new(size: usize) -> Self {
        Self {
            data: vec![0u64; size.div_ceil(64)],
            size,
        }
    }

    #[inline]
    pub fn set(&mut self, index: usize) {
        if index < self.size {
            self.data[index / 64] |= 1u64 << (index % 64);
        }
    }

    #[inline]
    pub fn clear(&mut self, index: usize) {
        if index < self.size {
            self.data[index / 64] &= !(1u64 << (index % 64));
        }
    }

    #[inline]
    pub fn clear_all(&mut self) {
        for w in self.data.iter_mut() {
            *w = 0;
        }
    }

    #[inline]
    pub fn test(&self, index: usize) -> bool {
        if index >= self.size {
            return false;
        }
        (self.data[index / 64] & (1u64 << (index % 64))) != 0
    }

    /// Returns the first set bit at index >= `start`, or `self.size` if none.
    pub fn find_first_set(&self, start: usize) -> usize {
        if start >= self.size {
            return self.size;
        }
        let mut idx = start / 64;
        let bit = start % 64;
        let mask = !0u64 << bit;
        let word = self.data[idx] & mask;
        if word != 0 {
            return idx * 64 + word.trailing_zeros() as usize;
        }
        idx += 1;
        while idx < self.data.len() {
            if self.data[idx] != 0 {
                return idx * 64 + self.data[idx].trailing_zeros() as usize;
            }
            idx += 1;
        }
        self.size
    }

    /// Returns the highest set bit at index <= `start`, or `self.size` if none.
    pub fn find_first_set_down(&self, start: usize) -> usize {
        let mut start = start;
        if start >= self.size {
            start = self.size - 1;
        }
        let idx = start / 64;
        let bit = start % 64;
        let mask = if bit == 63 {
            !0u64
        } else {
            (1u64 << (bit + 1)) - 1
        };
        let word = self.data[idx] & mask;
        if word != 0 {
            return idx * 64 + (63 - word.leading_zeros() as usize);
        }
        let mut i = idx;
        while i > 0 {
            i -= 1;
            if self.data[i] != 0 {
                return i * 64 + (63 - self.data[i].leading_zeros() as usize);
            }
        }
        self.size
    }
}
