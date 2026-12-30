"""Isolation Forest scores for a few events at a time.

scikit-learn calls every tree separately. For one event, nearly all of its ~2 ms is the overhead
of those 200 calls. Here all trees sit in one set of arrays, and one event walks down all of them
at the same time. The scores are the same, bit for bit. For large batches scikit-learn is faster.
"""

from __future__ import annotations

import numpy as np
from sklearn.ensemble import IsolationForest


def _average_path_length(n: np.ndarray) -> np.ndarray:
    """Expected depth that a leaf with n training rows would still add if it were split further."""
    out = np.zeros(len(n))
    out[n == 2] = 1.0
    big = n[n > 2].astype(float)
    out[n > 2] = 2.0 * (np.log(big - 1.0) + np.euler_gamma) - 2.0 * (big - 1.0) / big
    return out


class SmallBatchForest:
    def __init__(self, model: IsolationForest) -> None:
        left, right, feature, threshold, leaf_depth, roots = [], [], [], [], [], []
        offset = levels = 0
        for estimator in model.estimators_:
            tree = estimator.tree_
            nodes = np.arange(tree.node_count)
            is_leaf = tree.children_left < 0
            # A leaf points to itself, so events that arrive early simply wait there.
            left.append(np.where(is_leaf, nodes, tree.children_left) + offset)
            right.append(np.where(is_leaf, nodes, tree.children_right) + offset)
            feature.append(np.where(is_leaf, 0, tree.feature))
            threshold.append(tree.threshold)
            depth = np.ones(tree.node_count)
            for node in np.flatnonzero(~is_leaf):  # Parents come before their children.
                depth[tree.children_left[node]] = depth[tree.children_right[node]] = depth[node] + 1
            leaf_depth.append(depth + _average_path_length(tree.n_node_samples) - 1.0)
            roots.append(offset)
            offset += tree.node_count
            levels = max(levels, int(tree.max_depth))
        self._children = np.stack([np.concatenate(right), np.concatenate(left)], axis=1).ravel()
        self._feature = np.concatenate(feature)
        self._threshold = np.concatenate(threshold)
        self._leaf_depth = np.concatenate(leaf_depth)
        self._roots = np.array(roots)
        self._levels = levels
        self._scale = len(roots) * _average_path_length(np.array([model.max_samples_]))[0]

    def score_samples(self, x: np.ndarray) -> np.ndarray:
        # Like scikit-learn, compare 32-bit values with 64-bit thresholds.
        x32 = x.astype(np.float32).astype(np.float64)
        depths = np.empty(len(x32))
        for i, row in enumerate(x32):
            node = self._roots
            for _ in range(self._levels):
                goes_left = row[self._feature[node]] <= self._threshold[node]
                node = self._children[2 * node + goes_left]
            # Adding one tree after another gives the same rounding as scikit-learn.
            depths[i] = np.add.accumulate(self._leaf_depth[node])[-1]
        return -(2.0 ** (-depths / self._scale))
