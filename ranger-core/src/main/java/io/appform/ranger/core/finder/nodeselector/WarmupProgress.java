package io.appform.ranger.core.finder.nodeselector;

import io.appform.ranger.core.model.ServiceNode;
import lombok.experimental.UtilityClass;
import lombok.val;

import static io.appform.ranger.core.model.ServiceNode.MAX_WARMUP_DURATION_MS;

/** Linear warm-up progress of a node, based on how long it has been healthy. */
@UtilityClass
public class WarmupProgress {

    /**
     * Returns the node's healthy age as a fraction of its warm-up duration, clamped to [0, 1].
     * The node's own published duration wins over the fallback; future healthy timestamps yield zero
     * and a zero timestamp is interpreted as the Unix epoch.
     *
     * @param node the node whose healthy timestamp and published duration determine its progress
     * @param nowMs the current time in epoch milliseconds
     * @param fallbackDurationMs the duration used when the node publishes none; zero disables warm-up
     * @return the warm-up progress, or one when warm-up is disabled
     */
    public static double of(final ServiceNode<?> node, final long nowMs, final long fallbackDurationMs) {
        val warmupDurationMs = durationMs(node, fallbackDurationMs);
        if (warmupDurationMs <= 0) {
            return 1.0;
        }
        // Subtract as doubles to avoid overflow for extreme timestamps.
        val healthyAgeMs = Math.max(0.0, (double) nowMs - node.getHealthySinceTimeStamp());
        return Math.min(1.0, healthyAgeMs / warmupDurationMs);
    }

    // Published values come off the wire: negative means not published, oversized values are capped.
    private static long durationMs(final ServiceNode<?> node, final long fallbackDurationMs) {
        val published = node.getWarmupDurationMs();
        if (published == null || published < 0) {
            return fallbackDurationMs;
        }
        return Math.min(published, MAX_WARMUP_DURATION_MS);
    }
}
