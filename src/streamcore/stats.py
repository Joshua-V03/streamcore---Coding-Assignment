"""Online statistics — IMPLEMENT THIS.

All three estimators must be BOUNDED MEMORY (independent of stream length) and
must pass `mypy --strict`. See README for the full contract and the accuracy /
memory gates the grader enforces.
"""

from __future__ import annotations

import math
from random import Random


class RunningStats:
    """Online mean/variance. O(1) memory. Must stay numerically accurate even on
    large-offset data (hint: the textbook sum-of-squares formula does not)."""

    def __init__(self) -> None:
        self._count: int = 0
        self._mean: float = 0.0
        self._m2: float = 0.0

    def push(self, x: float) -> None:
        self._count += 1
        delta = x - self._mean
        self._mean += delta / self._count
        delta2 = x - self._mean
        self._m2 += delta * delta2

    @property
    def count(self) -> int:
        return self._count

    @property
    def mean(self) -> float:
        if self._count == 0:
            return 0.0
        return self._mean

    @property
    def variance(self) -> float:
        """Population variance."""
        if self._count == 0:
            return 0.0
        return self._m2 / self._count

    @property
    def sample_variance(self) -> float:
        if self._count < 2:
            return 0.0
        return self._m2 / (self._count - 1)

    @property
    def stddev(self) -> float:
        return math.sqrt(self.variance)

    def merge(self, other: RunningStats) -> RunningStats:
        """Combine another partition's stats into this one, in O(1)."""
        if other._count == 0:
            return self
        if self._count == 0:
            self._count = other._count
            self._mean = other._mean
            self._m2 = other._m2
            return self

        total = self._count + other._count
        diff = other._mean - self._mean
        correction = diff * diff * self._count * other._count / total
        self._m2 = self._m2 + other._m2 + correction
        self._mean = (self._mean * self._count + other._mean * other._count) / total
        self._count = total
        return self


class ReservoirSampler:
    """Uniform fixed-size sample of `k` items from an unbounded stream, O(k)
    memory. The RNG is injected for deterministic tests. The sample must be
    statistically uniform over stream position."""

    __slots__ = ("_k", "_rng", "_reservoir", "_total_seen")

    def __init__(self, k: int, rng: Random | None = None) -> None:
        self._k: int = k
        self._rng: Random = rng if rng is not None else Random()
        self._reservoir: list[object] = []
        self._total_seen: int = 0

    def push(self, item: object) -> None:
        self._total_seen += 1
        if len(self._reservoir) < self._k:
            self._reservoir.append(item)
        else:
            j = self._rng.randint(0, self._total_seen - 1)
            if j < self._k:
                self._reservoir[j] = item

    @property
    def sample(self) -> list[object]:
        return list(self._reservoir)

    @property
    def seen(self) -> int:
        return self._total_seen


class P2Quantile:
    """Single-pass quantile estimator for quantile `p`, with O(1) memory (it must
    NOT store the stream). Accuracy is checked against the true quantile on known
    distributions within a tolerance."""

    __slots__ = ("_p", "_heights", "_positions", "_desired_positions", "_count")

    def __init__(self, p: float) -> None:
        self._p: float = p
        self._heights: list[float] = []
        self._positions: list[int] = []
        self._desired_positions: list[float] = []
        self._count: int = 0

    def _setup_markers(self) -> None:
        self._heights.sort()
        self._positions = [1, 2, 3, 4, 5]
        p = self._p
        self._desired_positions = [
            1.0,
            1.0 + 2.0 * p,
            1.0 + 4.0 * p,
            3.0 + 2.0 * p,
            5.0,
        ]

    def push(self, x: float) -> None:
        self._count += 1
        if self._count <= 5:
            self._heights.append(x)
            if self._count == 5:
                self._setup_markers()
            return

        heights = self._heights
        pos = self._positions
        desired = self._desired_positions

        # Find the cell that x falls into
        if x < heights[0]:
            heights[0] = x
            cell = 0
        elif x >= heights[4]:
            heights[4] = x
            cell = 3
        elif x < heights[1]:
            cell = 0
        elif x < heights[2]:
            cell = 1
        elif x < heights[3]:
            cell = 2
        else:
            cell = 3

        # Increment positions of markers to the right of the cell
        for i in range(cell + 1, 5):
            pos[i] += 1

        # Update desired positions
        desired[1] += self._p / 2.0
        desired[2] += self._p
        desired[3] += (1.0 + self._p) / 2.0
        desired[4] += 1.0

        for i in range (1, 4):
            drift = desired[i] - pos[i]
            needs_move_right = drift >= 1.0 and (pos[i + 1] - pos[i]) > 1
            needs_move_left = drift <= -1.0 and (pos[i] - pos[i - 1]) > 1

            if needs_move_right or needs_move_left:
                direction = 1 if drift > 0 else -1
                new_height = self._parabolic_adjust(i, direction)

                if heights[i - 1] < new_height < heights[i + 1]:
                    heights[i] = new_height
                else:
                    heights[i] = self._linear_adjust(i, direction)

                pos[i] += direction

    def _parabolic_adjust(self, i: int, direction: int) -> float:
        heights = self._heights
        pos = self._positions

        current_height = heights[i]
        current_pos = pos[i]

        left_pos = pos[i - 1]
        right_pos = pos[i + 1]
        left_height = heights[i - 1]
        right_height = heights[i + 1]

        right_part = (current_pos - left_pos + direction) * (right_height - current_height)
        right_part = right_part / (right_pos - current_pos)

        left_part = (right_pos - current_pos - direction) * (current_height - left_height)
        left_part = left_part / (current_pos - left_pos)

        result = current_height + (direction / (right_pos - left_pos)) * (right_part + left_part)
        return result

    def _linear_adjust(self, i: int, direction: int) -> float:
        heights = self._heights
        pos = self._positions
        neighbour = i + direction
        slope = (heights[neighbour] - heights[i]) / (pos[neighbour] - pos[i])
        return heights[i] + direction * slope

    @property
    def value(self) -> float:
        if self._count == 0:
            return 0.0

        if self._count < 5:
            sorted_values = sorted(self._heights)
            position = self._p * (len(sorted_values) - 1)
            lower_index = int(position)
            upper_index = min(lower_index + 1, len(sorted_values) - 1)
            fraction = position - lower_index
            return sorted_values[lower_index] + fraction * (
                sorted_values[upper_index] - sorted_values[lower_index]
            )

        return self._heights[2]