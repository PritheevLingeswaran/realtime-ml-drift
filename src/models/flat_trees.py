"""Many decision trees in one set of arrays.

All trees are walked at the same time, which makes scoring a few events much faster than calling
each tree. The arrays are also all that is needed to save a model and load it again, without pickle.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import numpy as np


@dataclass(frozen=True)
class Tree:
    """left and right are node numbers within this tree, and are ignored for leaves."""

    left: np.ndarray
    right: np.ndarray
    feature: np.ndarray
    threshold: np.ndarray
    value: np.ndarray
    is_leaf: np.ndarray
    depth: int


class FlatTrees:
    def __init__(self, trees: Iterable[Tree]) -> None:
        children, feature, threshold, value, roots = [], [], [], [], []
        offset = levels = 0
        for tree in trees:
            nodes = np.arange(len(tree.value))
            # A leaf points to itself, so events that arrive early simply wait there.
            left = np.where(tree.is_leaf, nodes, tree.left) + offset
            right = np.where(tree.is_leaf, nodes, tree.right) + offset
            children.append(np.stack([right, left], axis=1).ravel())
            feature.append(np.where(tree.is_leaf, 0, tree.feature))
            threshold.append(np.where(tree.is_leaf, 0.0, tree.threshold))
            value.append(tree.value)
            roots.append(offset)
            offset += len(nodes)
            levels = max(levels, tree.depth)
        self._set(
            np.concatenate(children),
            np.concatenate(feature),
            np.concatenate(threshold),
            np.concatenate(value),
            np.array(roots),
            levels,
        )

    def _set(
        self,
        children: np.ndarray,
        feature: np.ndarray,
        threshold: np.ndarray,
        value: np.ndarray,
        roots: np.ndarray,
        levels: int,
    ) -> None:
        self._children = children.astype(np.int64)
        self._feature = feature.astype(np.int64)
        self._threshold = threshold.astype(np.float64)
        self._value = value.astype(np.float64)
        self._roots = roots.astype(np.int64)
        self._levels = int(levels)

    def __len__(self) -> int:
        return len(self._roots)

    def sum_values(self, x: np.ndarray, start: float = 0.0) -> np.ndarray:
        """For each row, add the values of the leaves it reaches to `start`."""
        if len(x) == 1:
            # The same steps in one dimension take half the time.
            node, row = self._roots, x[0]
            for _ in range(self._levels):
                goes_left = row[self._feature[node]] <= self._threshold[node]
                node = self._children[2 * node + goes_left]
            values = np.concatenate([[start], self._value[node]])
            return np.add.accumulate(values)[-1:]
        rows = np.arange(len(x))[:, None]
        node = np.broadcast_to(self._roots, (len(x), len(self._roots)))
        for _ in range(self._levels):
            goes_left = x[rows, self._feature[node]] <= self._threshold[node]
            node = self._children[2 * node + goes_left]
        values = np.empty((len(x), len(self._roots) + 1))
        values[:, 0] = start
        values[:, 1:] = self._value[node]
        # Adding one tree after another gives the same rounding as scikit-learn.
        return np.add.accumulate(values, axis=1)[:, -1]

    def to_dict(self) -> dict[str, Any]:
        return {
            "children": self._children.tolist(),
            "feature": self._feature.tolist(),
            "threshold": self._threshold.tolist(),
            "value": self._value.tolist(),
            "roots": self._roots.tolist(),
            "levels": self._levels,
        }

    @classmethod
    def from_dict(cls, state: dict[str, Any]) -> FlatTrees:
        trees = cls.__new__(cls)
        arrays = [np.asarray(state[k]) for k in ("children", "feature", "threshold", "value", "roots")]
        trees._set(*arrays, state["levels"])
        return trees
