"""Compare syndrome-transfer wait and completion time at fixed service capacity."""

from quickstart import simulate


if __name__ == "__main__":
    print("Slots per buffer   Transfer wait (µs)   Completion (µs)")
    for slots in (2, 4, 8, 16):
        result = simulate(jobs=1, slots=1, bandwidth=8, buffer_slots=slots)
        wait = result.stage_wait_time_s["QEC_SYNDROME_TX"]
        print(f"{slots:16d} {wait * 1e6:20.3f} {result.total_time_s * 1e6:17.3f}")
