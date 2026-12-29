/*
 * Copyright (C) 2017-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence

import akka.actor.Actor
import akka.actor.ActorLogging
import akka.actor.ActorRef
import akka.actor.Props
import akka.actor.Terminated
import akka.annotation.{ InternalApi, InternalStableApi }
import akka.persistence.telemetry.RecoveryPermitterInstrumentationProvider
import akka.util.MessageBuffer

/**
 * INTERNAL API
 */
@InternalApi private[akka] object RecoveryPermitter {
  def props(maxPermits: Int): Props =
    Props(new RecoveryPermitter(maxPermits))

  sealed trait Protocol
  sealed trait Request extends Protocol
  sealed trait Reply extends Protocol
  case object RequestRecoveryPermit extends Request
  case object RecoveryPermitGranted extends Reply
  case object ReturnRecoveryPermit extends Request

}

/**
 * INTERNAL API: When starting many persistent actors at the same time the journal
 * its data store is protected from being overloaded by limiting number
 * of recoveries that can be in progress at the same time.
 */
@InternalApi private[akka] class RecoveryPermitter(maxPermits: Int) extends Actor with ActorLogging {
  import RecoveryPermitter._

  // actors that have been granted a permit that they have not returned
  private var granted = Set.empty[ActorRef]

  @InternalStableApi
  private val pendingBuffer = MessageBuffer.empty
  // same actors as in the pendingBuffer
  private var pending = Set.empty[ActorRef]
  private var maxPendingStats = 0

  private val instrumentation = RecoveryPermitterInstrumentationProvider(context.system).instrumentation

  def receive: Actor.Receive = {
    case RequestRecoveryPermit =>
      // An actor that is restarted requests a permit again.
      val ref = sender()
      if (granted.contains(ref)) {
        // The grant may have been lost with the previous incarnation, for example in a full restart stash.
        // If an incarnation used it, this grant is extra. A later incarnation that waits in the queue can use
        // it, and then one recovery runs beyond maxPermits until it completes or is granted from the queue.
        ref ! RecoveryPermitGranted
      } else if (!pending.contains(ref)) {
        context.watch(ref)
        if (granted.size >= maxPermits) {
          if (pendingBuffer.isEmpty)
            log.debug("Exceeded max-concurrent-recoveries [{}]. First pending {}", maxPermits, ref)
          pendingBuffer.append(RequestRecoveryPermit, ref)
          pending += ref
          maxPendingStats = math.max(maxPendingStats, pendingBuffer.size)
          instrumentation.recoveryPermitterStatus(self, maxPermits, granted.size, pendingBuffer.size)
        } else {
          recoveryPermitGranted(ref)
        }
      }

    case ReturnRecoveryPermit =>
      val ref = sender()
      if (pending.contains(ref))
        log.debug(
          "Recovery permit returned by [{}], which waits for a permit. It used a grant that was sent again.",
          ref)
      else if (!granted.contains(ref))
        log.debug("Recovery permit returned by [{}], which holds no permit", ref)
      onReturnRecoveryPermit(ref)

    case Terminated(ref) =>
      // pre-mature termination should be rare
      onReturnRecoveryPermit(ref)
  }

  private def onReturnRecoveryPermit(ref: ActorRef): Unit = {
    context.unwatch(ref)
    if (pending.contains(ref)) {
      pending -= ref
      pendingBuffer.filterNot { case (_, r) => r == ref }
    } else if (granted.contains(ref)) {
      granted -= ref
      if (!pendingBuffer.isEmpty) {
        val next = pendingBuffer.head()._2
        pendingBuffer.dropHead()
        pending -= next
        recoveryPermitGranted(next)
      }
    }
    if (pendingBuffer.isEmpty && maxPendingStats > 0) {
      log.debug(
        "Drained pending recovery permit requests, max in progress was [{}], still [{}] in progress",
        granted.size + maxPendingStats,
        granted.size)
      maxPendingStats = 0
    }
    instrumentation.recoveryPermitterStatus(self, maxPermits, granted.size, pendingBuffer.size)
  }

  private def recoveryPermitGranted(ref: ActorRef): Unit = {
    granted += ref
    instrumentation.recoveryPermitterStatus(self, maxPermits, granted.size, pendingBuffer.size)
    ref ! RecoveryPermitGranted
  }

}
