/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed.state.scaladsl

import scala.concurrent.duration._

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

import akka.actor.testkit.typed.TestException
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.TestProbe
import akka.actor.typed.ActorRef
import akka.actor.typed.Behavior
import akka.actor.typed.PreRestart
import akka.actor.typed.Signal
import akka.actor.typed.SupervisorStrategy
import akka.actor.typed.internal.PoisonPill
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.Persistence
import akka.persistence.RecoveryPermitter
import akka.persistence.testkit.PersistenceTestKitDurableStateStorePlugin
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.state.RecoveryCompleted
import akka.persistence.typed.state.internal.DurableStateBehaviorImpl
import akka.persistence.typed.state.internal.InternalProtocol
import akka.testkit.{ TestProbe => ClassicTestProbe }

object DurableStateLateResponseSpec {

  // the signal handler throws for it, which restarts the entity
  case object Fail extends Signal

  // The signal handler sends these to the probe for RecoveryCompleted and PreRestart. A probe cannot receive a signal.
  case object Recovered
  case object Restarting

  object Entity {
    sealed trait Command
    final case class Get(n: Int, replyTo: ActorRef[Int]) extends Command

    def apply(persistenceId: PersistenceId, probe: ActorRef[Any]): Behavior[Command] =
      DurableStateBehavior[Command, Int](
        persistenceId,
        emptyState = 0,
        commandHandler = (_, command) =>
          command match {
            case Get(n, replyTo) => Effect.reply(replyTo)(n)
          }).receiveSignal {
        case (_, Fail)              => throw TestException("fail")
        case (_, RecoveryCompleted) => probe ! Recovered
        case (_, PreRestart)        => probe ! Restarting
      }
  }

  def config: Config =
    ConfigFactory.parseString("""
        akka.persistence.max-concurrent-recoveries = 1
        """).withFallback(PersistenceTestKitDurableStateStorePlugin.config)
}

class DurableStateLateResponseSpec
    extends ScalaTestWithActorTestKit(DurableStateLateResponseSpec.config)
    with AnyWordSpecLike
    with LogCapturing {

  import DurableStateLateResponseSpec._
  import Entity._

  private var idCounter = 0
  private def nextPersistenceId(): PersistenceId = {
    idCounter += 1
    PersistenceId.ofUniqueId(s"durable-late-response-$idCounter")
  }

  private def send(actor: ActorRef[Command], msg: Any): Unit =
    actor.unsafeUpcast[Any] ! msg

  // The entity replies to GetPersistenceId in every state, after the messages that it has received before. Expects the
  // messages in `before` ahead of that reply.
  private def barrier(
      actor: ActorRef[Command],
      persistenceId: PersistenceId,
      probe: TestProbe[Any],
      before: Any*): Unit = {
    send(actor, DurableStateBehaviorImpl.GetPersistenceId(probe.ref))
    before.foreach(probe.expectMessage(_))
    probe.expectMessage(persistenceId)
  }

  // A classic probe that holds the only recovery permit, so that a new incarnation of the entity waits for it in
  // RequestingRecoveryPermit.
  private final class PermitHolder {
    private val permitter = Persistence(system).recoveryPermitter
    private val holder = ClassicTestProbe()(system.toClassic)
    private var returned = false

    def take(): Unit = {
      permitter.tell(RecoveryPermitter.RequestRecoveryPermit, holder.ref)
      holder.expectMsg(10.seconds, RecoveryPermitter.RecoveryPermitGranted)
    }

    def release(): Unit = {
      returned = true
      permitter.tell(RecoveryPermitter.ReturnRecoveryPermit, holder.ref)
    }

    // The permitter watches the probe. When the probe stops, the permitter takes back the permit that the probe holds,
    // or drops the request that waits. A probe that has returned the permit is not stopped, because its termination
    // can reach the permitter ahead of the return.
    def close(): Unit =
      if (!returned) system.toClassic.stop(holder.ref)
  }

  private def withPermitHolder(test: PermitHolder => Unit): Unit = {
    val permit = new PermitHolder
    try test(permit)
    finally permit.close()
  }

  // Spawns the entity, takes the permit after the first recovery and restarts the entity. Then sends RecoveryTimeout
  // as the recovery timer of the earlier incarnation sends it. The new incarnation waits for the permit.
  private def restartWithLateTimeout(
      persistenceId: PersistenceId,
      probe: TestProbe[Any],
      permit: PermitHolder): ActorRef[Command] = {
    val actor = spawn(
      Behaviors.supervise(Entity(persistenceId, probe.ref)).onFailure[TestException](SupervisorStrategy.restart))
    probe.expectMessage(Recovered)
    permit.take()
    send(actor, Fail)
    probe.expectMessage(Restarting)
    send(actor, InternalProtocol.RecoveryTimeout)
    actor
  }

  "A durable state entity" must {

    "handle a command after a recovery timeout from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val actor = restartWithLateTimeout(persistenceId, probe, permit)
      actor ! Get(0, probe.ref)
      barrier(actor, persistenceId, probe)
      permit.release()
      probe.expectMessage(Recovered)
      barrier(actor, persistenceId, probe, 0)
    }

    "stop on a PoisonPill after a recovery timeout from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val actor = restartWithLateTimeout(persistenceId, probe, permit)
      actor.toClassic ! PoisonPill
      barrier(actor, persistenceId, probe)
      permit.release()
      probe.expectMessage(Recovered)
      probe.expectTerminated(actor)
    }
  }
}
