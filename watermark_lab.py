from datetime import time

window_start = time(20, 2, 0)
window_end = time(20, 3, 0)

# WIN-003 happened at 20:02:36.
occurred_at = time(20, 2, 36)

test_watermarks = [
    time(20, 2, 30),
    time(20, 3, 0),
    time(20, 3, 5),
]

for watermark in test_watermarks:
    count = 1  # WIN-001 was already counted. Reset for each scenario.

    belongs_to_window = window_start <= occurred_at < window_end
    window_is_open = watermark < window_end

    if belongs_to_window and window_is_open:
        count += 1

    print(f"Watermark {watermark}: {count} messages")   