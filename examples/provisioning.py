"""Compare four decoder and link configurations on identical synthetic jobs."""

from math import isclose

from quickstart import simulate


# Slots, bandwidth (GB/s), expected completion and total decoder wait (µs).
CONFIGURATIONS = (
    (1, 1, 517.802, 1489.240),
    (4, 1, 274.150, 530.240),
    (1, 8, 513.994, 1502.680),
    (4, 8, 134.698, 8.272),
)


def compare():
    """Report wall time on the modeled machine and waiting across all decodes."""
    print("Decoder slots   GB/s   Completion (µs)   Aggregate decoder wait (µs)")
    for slots, bandwidth, expected_time, expected_wait in CONFIGURATIONS:
        result = simulate(slots=slots, bandwidth=bandwidth)
        elapsed = result.total_time_s * 1e6
        wait = result.stage_wait_time_s["QEC_DECODE"] * 1e6
        print(f"{slots:13d} {bandwidth:6d} {elapsed:17.3f} {wait:29.3f}")
        if not (isclose(elapsed, expected_time, abs_tol=0.0005)
                and isclose(wait, expected_wait, abs_tol=0.0005)):
            raise RuntimeError(f"Unexpected result at {slots} slots and {bandwidth} GB/s")


if __name__ == "__main__":
    compare()
