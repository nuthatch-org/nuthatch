pub fn run() {
    let edges = [0, 1, 2, 3, 4, 300, u64::MAX - 2, u64::MAX - 1, u64::MAX];
    for next in edges {
        for start in edges {
            super::emit(next, start);
        }
    }

    // Fixed seed for reproducibility. Exercise both sides of the clamp.
    let mut state = 0x9e3779b97f4a7c15u64;
    for _ in 0..4096 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        super::emit(state, state.rotate_left(32));
        super::emit(state, state.saturating_sub(3));
        super::emit(state, state.saturating_sub(1));
    }
}
