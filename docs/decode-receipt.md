# Decode receipt

Run `nuthatch bench decode` from an optimised build. It needs no RPC or nest.
One JSON object reports the 5,000-log ERC-20 Transfer fixture used by
`decode/benches/decode_hot.rs`: one warmup, then seven timed decode passes.

- `binary_with_shared_libs_bytes`: executable plus distinct loaded shared-library files, in bytes.
- `peak_rss_bytes`: operating-system process-lifetime high-water RSS, including CLI startup and fixture allocation.
- `median_logs_per_sec` and `median_wall_seconds`: median decode throughput and duration. Fixture creation and footprint inspection are excluded.

The receipt measures the executable actually invoked, so build profiles affect the
result. Linux discovers loaded libraries through /proc/self/maps; macOS uses dyld.
It fails if a loaded image cannot be sized, including macOS libraries stored only
in the dyld shared cache. Such a failure must not be reported as a zero library
footprint. This command does not produce or modify release artifacts.
