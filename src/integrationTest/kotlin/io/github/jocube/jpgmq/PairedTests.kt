package io.github.jocube.jpgmq

internal class PairedConsumerTest : ConsumerTest() { override val multiple = true }
internal class PairedConsumerFaultTest : ConsumerFaultTest() { override val multiple = true }
internal class PairedEffectsTest : EffectsTest() { override val multiple = true }
internal class PairedRecoveryTest : RecoveryTest() { override val multiple = true }
internal class PairedMembershipTest : MembershipTest() { override val multiple = true }
internal class PairedTripTest : TripTest() { override val multiple = true }
internal class PairedRebuildTest : RebuildTest() { override val multiple = true }
internal class PairedCompactReadTest : CompactReadTest() { override val multiple = true }
internal class PairedRestartTest : RestartTest() { override val multiple = true }
internal class PairedTimeBasedGapTest : TimeBasedGapTest() { override val multiple = true }
internal class PairedTimeBasedTruncateTest : TimeBasedTruncateTest() { override val multiple = true }
internal class PairedReadPlanTest : ReadPlanTest() { override val multiple = true }
