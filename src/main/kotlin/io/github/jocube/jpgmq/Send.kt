package io.github.jocube.jpgmq

import io.opentelemetry.api.trace.SpanContext

internal enum class Readiness { GATHERING, TARGET, READY }

internal abstract class Batch(val topic: Topic, val messages: ArrayList<Message> = ArrayList()) {
    val work = Work()
    var bytes = messages.sumOf { it.bytes.toLong() }
        protected set

    fun accepts(count: Int, charge: Long): Boolean =
        messages.size + count <= MAX_RECORDS && bytes + charge <= MAX_CALL_BYTES
}

internal class SendBatch(topic: Topic, private val waiting: Waiting? = null) : Batch(topic) {
    val started = System.nanoTime()
    var origins: MutableSet<SpanContext>? = null
        private set
    var readiness = Readiness.GATHERING

    fun add(message: Message): SendFuture {
        messages.add(message)
        bytes += message.charge
        waiting?.add(1, message.charge)
        return SendFuture(work.result, messages.lastIndex)
    }

    fun link(origin: SpanContext) {
        val links = origins ?: HashSet<SpanContext>().also { origins = it }
        if (links.size < MAX_LINKS) links.add(origin)
    }

    fun leave() {
        waiting?.add(-messages.size, -bytes)
    }
}

// Charge even empty records, bounding both memory and admission count.
internal val Message.charge: Long get() = bytes.toLong() + 64
