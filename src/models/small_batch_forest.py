"""Isolation Forest scores for a few events at a time.

scikit-learn calls every tree separately. For one event, nearly all of its ~2 ms is the overhead
of those 200 calls. Here one event walks down all trees at the same time. The scores are the same,
bit for bit. For large batches scikit-learn is faster.
"""

from __future__ import annotations

import numpy as np
from sklearn.ensemble import IsolationForest

from src.models.flat_trees import FlatTrees, Tree


def _average_path_length(n: np.ndarray) -> np.ndarray:
    """Expected depth that a leaf with n training rows would still add if it were split further."""
    out = np.zeros(len(n))
    out[n == 2] = 1.0
    big = n[n > 2].astype(float)
    out[n > 2] = 2.0 * (np.log(big - 1.0) + np.euler_gamma) - 2.0 * (big - 1.0) / big
    return out


def _isolation_tree(tree) -> Tree:
    is_leaf = tree.children_left < 0
    depth = np.ones(tree.node_count)
    for node in np.flatnonzero(~is_leaf):  # Parents come before their children.
        depth[tree.children_left[node]] = depth[tree.children_right[node]] = depth[node] + 1
    return Tree(
        left=tree.children_left,
        right=tree.children_right,
        feature=tree.feature,
        threshold=tree.threshold,
        value=depth + _average_path_length(tree.n_node_samples) - 1.0,
        is_leaf=is_leaf,
        depth=int(tree.max_depth),
    )


class SmallBatchForest:
    def __init__(self, model: IsolationForest) -> None:
        self._trees = FlatTrees(_isolation_tree(e.tree_) for e in model.estimators_)
        self._scale = len(self._trees) * _average_path_length(np.array([model.max_samples_]))[0]

    def score_samples(self, x: np.ndarray) -> np.ndarray:
        # Like scikit-learn, compare 32-bit values with 64-bit thresholds.
        depths = self._trees.sum_values(x.astype(np.float32).astype(np.float64))
        return -(2.0 ** (-depths / self._scale))
