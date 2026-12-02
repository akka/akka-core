/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed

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
import akka.persistence.testkit.PersistenceTestKitPlugin
import akka.persistence.typed.internal.EventSourcedBehaviorImpl
import akka.persistence.typed.scaladsl.Effect
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.testkit.{ TestProbe => ClassicTestProbe }

object EventSourcedRestartDuringUnstashSpec {

  // more than the limit of the recursive unstash, so that the entity unstashes them in more than one batch
  val NumberOfCommands = 150

  // the signal handler throws for it, which restarts the entity
  case object Fail extends Signal

  // The signal handler sends these to the probe for RecoveryCompleted and PreRestart. A probe cannot receive a signal.
  case object Recovered
  case object Restarting

  object Entity {
    sealed trait Command
    final case class Get(n: Int, replyTo: ActorRef[Int]) extends Command
    // sends Fail to the entity
    final case class FailSelf(self: ActorRef[Command]) extends Command
    final case class Release(replyTo: ActorRef[String]) extends Command

    // The state says whether the entity is released. Until then it stashes Get and FailSelf.
    def apply(persistenceId: PersistenceId, probe: ActorRef[Any]): Behavior[Command] =
      EventSourcedBehavior[Command, String, Boolean](
        persistenceId,
        emptyState = false,
        commandHandler = (released, command) =>
          command match {
            case Release(replyTo) =>
              Effect.persist[String, Boolean]("released").thenReply(replyTo)(_ => "released").thenUnstashAll()
            case _ if !released =>
              Effect.stash()
            case Get(n, replyTo) =>
              Effect.reply(replyTo)(n)
            case FailSelf(self) =>
              self.unsafeUpcast[Any] ! Fail
              Effect.none
          },
        eventHandler = (_, _) => true).receiveSignal {
        case (_, Fail)              => throw TestException("fail")
        case (_, RecoveryCompleted) => probe ! Recovered
        case (_, PreRestart)        => probe ! Restarting
      }
  }

  def config: Config =
    ConfigFactory.parseString("""
        akka.persistence.max-concurrent-recoveries = 1
        """).withFallback(PersistenceTestKitPlugin.config)
}

class EventSourcedRestartDuringUnstashSpec
    extends ScalaTestWithActorTestKit(EventSourcedRestartDuringUnstashSpec.config)
    with AnyWordSpecLike
    with LogCapturing {

  import EventSourcedRestartDuringUnstashSpec._
  import Entity._

  private var idCounter = 0
  private def nextPersistenceId(): PersistenceId = {
    idCounter += 1
    PersistenceId.ofUniqueId(s"restart-during-unstash-$idCounter")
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
    send(actor, EventSourcedBehaviorImpl.GetPersistenceId(probe.ref))
    before.foreach(probe.expectMessage(_))
    probe.expectMessage(persistenceId)
  }

  // The test holds the only recovery permit, so that a new incarnation of the entity waits for it in
  // RequestingRecoveryPermit.
  private final class HeldPermit {
    private val permitter = Persistence(system).recoveryPermitter
    private val holder = ClassicTestProbe()(system.toClassic)
    private var held = true
    permitter.tell(RecoveryPermitter.RequestRecoveryPermit, holder.ref)
    holder.expectMsg(RecoveryPermitter.RecoveryPermitGranted)

    def release(): Unit =
      if (held) {
        held = false
        permitter.tell(RecoveryPermitter.ReturnRecoveryPermit, holder.ref)
      }
  }

  // Spawns the entity and takes the recovery permit after the first recovery. Then the entity unstashes
  // NumberOfCommands commands, and restarts between two batches of the unstash. Runs `test` when the entity has
  // received PreRestart. Returns the permit at the end, if `test` has not returned it.
  private def restartDuringUnstash(persistenceId: PersistenceId, probe: TestProbe[Any], strategy: SupervisorStrategy)(
      test: (ActorRef[Command], HeldPermit) => Unit): Unit = {
    val actor = spawn(Behaviors.supervise(Entity(persistenceId, probe.ref)).onFailure[TestException](strategy))
    probe.expectMessage(Recovered)
    val permit = new HeldPermit
    try {
      // FailSelf is unstashed first. When the unstash reaches the limit, Fail is in the mailbox ahead of
      // ContinueUnstash.
      actor ! FailSelf(actor)
      (1 to NumberOfCommands).foreach(n => actor ! Get(n, probe.ref))
      actor ! Release(probe.ref)
      probe.expectMessage("released")
      val replies = Iterator.continually(probe.receiveMessage()).takeWhile(_ != Restarting).toVector
      withClue("The restart must come in the middle of the unstash: ") {
        replies should not be empty
        replies.size should be < NumberOfCommands
        replies shouldBe (1 to replies.size)
      }
      test(actor, permit)
    } finally permit.release()
  }

  "An event sourced entity" must {

    "handle a command that arrives during recovery after a restart in the middle of an unstash" in {
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      restartDuringUnstash(persistenceId, probe, SupervisorStrategy.restart) { (actor, permit) =>
        actor ! Get(0, probe.ref)
        barrier(actor, persistenceId, probe)
        permit.release()
        probe.expectMessage(Recovered)
        barrier(actor, persistenceId, probe, 0)
      }
    }

    "stop on a PoisonPill that arrives during recovery after a restart in the middle of an unstash" in {
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      restartDuringUnstash(persistenceId, probe, SupervisorStrategy.restart) { (actor, permit) =>
        actor.toClassic ! PoisonPill
        barrier(actor, persistenceId, probe)
        permit.release()
        probe.expectMessage(Recovered)
        probe.expectTerminated(actor)
      }
    }

    "keep the order of commands after a restart in the middle of an unstash" in {
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      restartDuringUnstash(persistenceId, probe, SupervisorStrategy.restart) { (actor, permit) =>
        actor ! Get(0, probe.ref)
        barrier(actor, persistenceId, probe)
        permit.release()
        probe.expectMessage(Recovered)
        actor ! Get(1000, probe.ref)
        probe.receiveMessages(2) shouldBe Seq(0, 1000)
      }
    }

    "handle a command after a restart with backoff in the middle of an unstash" in {
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val strategy = SupervisorStrategy.restartWithBackoff(200.millis, 200.millis, 0.0)
      restartDuringUnstash(persistenceId, probe, strategy) { (actor, permit) =>
        // The ContinueUnstash is in the mailbox when the backoff starts. The supervisor stashes it and delivers it to
        // the new incarnation. Get(0) comes after it, from that stash or from the mailbox.
        actor ! Get(0, probe.ref)
        barrier(actor, persistenceId, probe)
        permit.release()
        probe.expectMessage(Recovered)
        barrier(actor, persistenceId, probe, 0)
      }
    }
  }
}
