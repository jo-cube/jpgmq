package io.jpgmq.rebalance

/**
 * Lifecycle state of a consumer member within a group.
 */
enum class MemberStatus {
    /** Member registered, waiting for rebalance to complete. poll() returns empty. */
    JOINING,
    /** Member has valid assignments, actively polling. */
    STABLE,
    /** Member is shutting down, releasing resources. */
    LEAVING
}
