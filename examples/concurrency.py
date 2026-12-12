"""Hold the node fixed and vary how many jobs start together."""

from statistics import mean

from quickstart import simulate


if __name__ == "__main__":
    print("Jobs   Decodes   Mean completion (µs)   Last completion (µs)")
    for count in (1, 2, 4, 8):
        result = simulate(jobs=count, slots=4, bandwidth=8, buffer_slots=4)
        avg = mean(result.job_end_s.values())
        decodes = result.stage_count["QEC_DECODE"]
        print(f"{count:4d} {decodes:9d} {avg * 1e6:22.3f} {result.total_time_s * 1e6:22.3f}")
