/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration._

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

import akka.Done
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
import akka.actor.typed.scaladsl.StashOverflowException
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.Persistence
import akka.persistence.RecoveryPermitter
import akka.persistence.query.PersistenceQuery
import akka.persistence.testkit.PersistenceTestKitPlugin
import akka.persistence.testkit.query.scaladsl.PersistenceTestKitReadJournal
import akka.persistence.testkit.scaladsl.PersistenceTestKit
import akka.persistence.typed.internal.EventSourcedBehaviorImpl
import akka.persistence.typed.internal.PublishedEventImpl
import akka.persistence.typed.internal.ReplicatedPublishedEventMetaData
import akka.persistence.typed.internal.VersionVector
import akka.persistence.typed.scaladsl.Effect
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.persistence.typed.scaladsl.ReplicatedEventSourcing
import akka.stream.scaladsl.Sink
import akka.testkit.{ TestProbe => ClassicTestProbe }

object EventSourcedLateResultSpec {

  val EntityType = "LateResult"
  val DCA = ReplicaId("DC-A")
  val DCB = ReplicaId("DC-B")

  // the signal handler throws for it, which restarts the entity
  case object Fail extends Signal

  // The signal handler sends these to the probe for RecoveryCompleted and PreRestart. A probe cannot receive a signal.
  case object Recovered
  case object Restarting

  object Entity {
    sealed trait Command
    final case class Add(event: String, replyTo: ActorRef[String]) extends Command
    // persists the event with Effect.async when the future is completed
    final case class AddWhen(event: String, when: Future[Done], replyTo: ActorRef[String]) extends Command
    final case class Get(replyTo: ActorRef[Set[String]]) extends Command

    def apply(persistenceId: PersistenceId, probe: ActorRef[Any]): EventSourcedBehavior[Command, String, Set[String]] =
      EventSourcedBehavior[Command, String, Set[String]](
        persistenceId,
        Set.empty,
        (state, command) =>
          command match {
            case Add(event, replyTo) =>
              Effect.persist(event).thenRun(_ => replyTo ! event)
            case AddWhen(event, when, replyTo) =>
              Effect.async[String, Set[String]](when.map(_ =>
                Effect.persist[String, Set[String]](event).thenRun(_ => replyTo ! event))(ExecutionContext.parasitic))
            case Get(replyTo) =>
              replyTo ! state
              Effect.none
          },
        (state, event) => state + event).receiveSignal {
        case (_, Fail)              => throw TestException("fail")
        case (_, RecoveryCompleted) => probe ! Recovered
        case (_, PreRestart)        => probe ! Restarting
      }

    // the interceptor sends the future that it returns to the interceptProbe, and the test completes it
    def replicated(entityId: String, probe: ActorRef[Any], interceptProbe: ActorRef[Promise[Done]]): Behavior[Command] =
      ReplicatedEventSourcing.commonJournalConfig(
        ReplicationId(EntityType, entityId, DCA),
        Set(DCA, DCB),
        PersistenceTestKitReadJournal.Identifier) { replicationContext =>
        Entity(replicationContext.persistenceId, probe).withReplicatedEventInterceptor { (_, _, _, _) =>
          val intercepted = Promise[Done]()
          interceptProbe ! intercepted
          intercepted.future
        }
      }
  }

  def config: Config =
    ConfigFactory.parseString("""
        akka.persistence.typed.stash-overflow-strategy = fail
        """).withFallback(PersistenceTestKitPlugin.config)
}

abstract class AbstractEventSourcedLateResultSpec(config: Config)
    extends ScalaTestWithActorTestKit(config)
    with AnyWordSpecLike
    with LogCapturing {

  import EventSourcedLateResultSpec._
  import Entity._

  private var idCounter = 0
  protected def nextEntityId(): String = {
    idCounter += 1
    s"${getClass.getSimpleName}-$idCounter"
  }

  private val persistenceTestKit = PersistenceTestKit(system)

  protected def persisted(persistenceId: PersistenceId): Seq[Any] =
    persistenceTestKit.persistedInStorage(persistenceId.id)

  protected def send(actor: ActorRef[_], msg: Any): Unit =
    actor.asInstanceOf[ActorRef[Any]] ! msg

  protected def supervised(
      behavior: Behavior[Command],
      strategy: SupervisorStrategy = SupervisorStrategy.restart): Behavior[Command] =
    Behaviors.supervise(behavior).onFailure[TestException](strategy)

  // The entity replies to GetPersistenceId in every state. The reply comes after the messages that the entity has
  // sent to the probe before.
  protected def barrier(actor: ActorRef[_], persistenceId: PersistenceId, probe: TestProbe[Any]): Unit = {
    send(actor, EventSourcedBehaviorImpl.GetPersistenceId(probe.ref))
    probe.expectMessage(persistenceId)
  }

  protected def restart(actor: ActorRef[_], probe: TestProbe[Any]): Unit = {
    send(actor, Fail)
    probe.expectMessage(Restarting)
    probe.expectMessage(Recovered)
  }
}

class EventSourcedLateResultSpec extends AbstractEventSourcedLateResultSpec(EventSourcedLateResultSpec.config) {

  import EventSourcedLateResultSpec._
  import Entity._

  // without reply address, as from a lossy transport
  private def publishedEvent(entityId: String, seqNr: Long, event: String): PublishedEventImpl =
    PublishedEventImpl(
      ReplicationId(EntityType, entityId, DCB).persistenceId,
      seqNr,
      event,
      System.currentTimeMillis(),
      Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector(DCB.id, seqNr), None)),
      None)

  private def events(persistenceId: PersistenceId): Seq[(Long, Any)] =
    PersistenceQuery(system)
      .readJournalFor[PersistenceTestKitReadJournal](PersistenceTestKitReadJournal.Identifier)
      .currentEventsByPersistenceId(persistenceId.id, 0L, Long.MaxValue)
      .map(env => env.sequenceNr -> env.event)
      .runWith(Sink.seq)
      .futureValue

  // the published event b1 from DCB calls the interceptor, which returns the future that the test completes
  private def interceptB1(
      actor: ActorRef[Command],
      entityId: String,
      persistenceId: PersistenceId,
      probe: TestProbe[Any],
      interceptProbe: TestProbe[Promise[Done]]): Promise[Done] = {
    send(actor, publishedEvent(entityId, 1L, "b1"))
    val intercepted = interceptProbe.receiveMessage()
    barrier(actor, persistenceId, probe)
    intercepted
  }

  private val oldResults: Seq[(String, Promise[Done] => Unit)] =
    Seq("success" -> (_.success(Done)), "failure" -> (_.failure(TestException("old future failed"))))

  "An event sourced entity" must {

    oldResults.foreach {
      case (kind, completeOld) =>
        s"ignore the result of Effect.async from before a restart, with $kind" in {
          val probe = createTestProbe[Any]()
          val pid = PersistenceId.ofUniqueId(nextEntityId())
          val actor = spawn(supervised(Entity(pid, probe.ref)))
          probe.expectMessage(Recovered)

          val oldWhen = Promise[Done]()
          actor ! AddWhen("old", oldWhen.future, probe.ref)
          barrier(actor, pid, probe)
          restart(actor, probe)

          val newWhen = Promise[Done]()
          actor ! AddWhen("new", newWhen.future, probe.ref)
          barrier(actor, pid, probe)

          completeOld(oldWhen)
          // no reply and no restart
          barrier(actor, pid, probe)

          newWhen.success(Done)
          probe.expectMessage("new")
          persisted(pid) shouldBe Seq("new")
        }

        s"ignore the result of an interceptor from before a restart, with $kind" in {
          val entityId = nextEntityId()
          val pid = ReplicationId(EntityType, entityId, DCA).persistenceId
          val probe = createTestProbe[Any]()
          val interceptProbe = createTestProbe[Promise[Done]]()
          val actor = spawn(supervised(Entity.replicated(entityId, probe.ref, interceptProbe.ref)))
          probe.expectMessage(Recovered)

          val oldIntercepted = interceptB1(actor, entityId, pid, probe, interceptProbe)
          restart(actor, probe)

          actor ! Add("x", probe.ref)
          probe.expectMessage("x")
          val newIntercepted = interceptB1(actor, entityId, pid, probe, interceptProbe)

          completeOld(oldIntercepted)
          // no restart
          barrier(actor, pid, probe)
          events(pid) shouldBe Seq(1L -> "x")

          newIntercepted.success(Done)
          actor ! Get(probe.ref)
          probe.expectMessage(Set("x", "b1"))
          events(pid) shouldBe Seq(1L -> "x", 2L -> "b1")
        }
    }

    "ignore a result of the other kind, Effect.async while waiting for an interceptor" in {
      val entityId = nextEntityId()
      val pid = ReplicationId(EntityType, entityId, DCA).persistenceId
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[Promise[Done]]()
      val actor = spawn(supervised(Entity.replicated(entityId, probe.ref, interceptProbe.ref)))
      probe.expectMessage(Recovered)

      val oldWhen = Promise[Done]()
      actor ! AddWhen("old", oldWhen.future, probe.ref)
      barrier(actor, pid, probe)
      restart(actor, probe)

      val newIntercepted = interceptB1(actor, entityId, pid, probe, interceptProbe)
      oldWhen.success(Done)
      barrier(actor, pid, probe)

      newIntercepted.success(Done)
      actor ! Get(probe.ref)
      probe.expectMessage(Set("b1"))
      events(pid) shouldBe Seq(1L -> "b1")
    }

    "ignore a result of the other kind, an interceptor while waiting for Effect.async" in {
      val entityId = nextEntityId()
      val pid = ReplicationId(EntityType, entityId, DCA).persistenceId
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[Promise[Done]]()
      val actor = spawn(supervised(Entity.replicated(entityId, probe.ref, interceptProbe.ref)))
      probe.expectMessage(Recovered)

      val oldIntercepted = interceptB1(actor, entityId, pid, probe, interceptProbe)
      restart(actor, probe)

      val newWhen = Promise[Done]()
      actor ! AddWhen("new", newWhen.future, probe.ref)
      barrier(actor, pid, probe)
      oldIntercepted.success(Done)
      barrier(actor, pid, probe)

      newWhen.success(Done)
      probe.expectMessage("new")
      events(pid) shouldBe Seq(1L -> "new")
    }

    "ignore a result when idle" in {
      val probe = createTestProbe[Any]()
      val pid = PersistenceId.ofUniqueId(nextEntityId())
      val actor = spawn(supervised(Entity(pid, probe.ref)))
      probe.expectMessage(Recovered)

      val oldWhen = Promise[Done]()
      actor ! AddWhen("old", oldWhen.future, probe.ref)
      barrier(actor, pid, probe)
      restart(actor, probe)

      oldWhen.success(Done)
      barrier(actor, pid, probe)

      actor ! Add("new", probe.ref)
      probe.expectMessage("new")
      persisted(pid) shouldBe Seq("new")
    }

    "ignore a result after a stash overflow" in {
      val probe = createTestProbe[Any]()
      val pid = PersistenceId.ofUniqueId(nextEntityId())
      val actor = spawn(
        Behaviors
          .supervise(Entity(pid, probe.ref).withStashCapacity(1))
          .onFailure[StashOverflowException](SupervisorStrategy.restart))
      probe.expectMessage(Recovered)

      val oldWhen = Promise[Done]()
      actor ! AddWhen("old", oldWhen.future, probe.ref)
      actor ! Add("stashed", probe.ref)
      // the stash is full
      actor ! Add("overflow", probe.ref)
      probe.expectMessage(Restarting)
      probe.expectMessage(Recovered)

      val newWhen = Promise[Done]()
      actor ! AddWhen("new", newWhen.future, probe.ref)
      barrier(actor, pid, probe)
      oldWhen.success(Done)
      barrier(actor, pid, probe)

      newWhen.success(Done)
      probe.expectMessage("new")
      persisted(pid) shouldBe Seq("new")
    }

    "ignore a result that arrives during a restart with backoff" in {
      val probe = createTestProbe[Any]()
      val pid = PersistenceId.ofUniqueId(nextEntityId())
      val actor = spawn(
        supervised(
          Entity(pid, probe.ref),
          SupervisorStrategy.restartWithBackoff(minBackoff = 200.millis, maxBackoff = 200.millis, randomFactor = 0.0)))
      probe.expectMessage(Recovered)

      val oldWhen = Promise[Done]()
      actor ! AddWhen("old", oldWhen.future, probe.ref)
      barrier(actor, pid, probe)
      send(actor, Fail)
      probe.expectMessage(Restarting)

      oldWhen.success(Done)
      actor ! Add("new", probe.ref)
      probe.expectMessage(Recovered)
      probe.expectMessage("new")
      persisted(pid) shouldBe Seq("new")
    }

    "handle the result after resume" in {
      val probe = createTestProbe[Any]()
      val pid = PersistenceId.ofUniqueId(nextEntityId())
      val actor = spawn(supervised(Entity(pid, probe.ref), SupervisorStrategy.resume))
      probe.expectMessage(Recovered)

      val oldWhen = Promise[Done]()
      actor ! AddWhen("old", oldWhen.future, probe.ref)
      barrier(actor, pid, probe)
      send(actor, Fail)
      barrier(actor, pid, probe)

      oldWhen.success(Done)
      probe.expectMessage("old")
      persisted(pid) shouldBe Seq("old")
    }
  }
}

object EventSourcedLateResultPermitSpec {
  def config: Config =
    ConfigFactory.parseString("""
        akka.persistence.max-concurrent-recoveries = 1
        """).withFallback(PersistenceTestKitPlugin.config)
}

class EventSourcedLateResultPermitSpec
    extends AbstractEventSourcedLateResultSpec(EventSourcedLateResultPermitSpec.config) {

  import EventSourcedLateResultSpec._
  import Entity._

  private val recoveryPermitter = Persistence(system).recoveryPermitter

  "An event sourced entity" must {

    Seq("a command" -> false, "PoisonPill" -> true).foreach {
      case (next, poisonPill) =>
        s"ignore a result while waiting for the recovery permit, followed by $next" in {
          val probe = createTestProbe[Any]()
          val pid = PersistenceId.ofUniqueId(nextEntityId())
          val actor = spawn(supervised(Entity(pid, probe.ref)))
          probe.expectMessage(Recovered)

          val oldWhen = Promise[Done]()
          actor ! AddWhen("old", oldWhen.future, probe.ref)
          barrier(actor, pid, probe)

          // hold the only permit, so that the restarted entity waits for it
          val permitHolder = ClassicTestProbe()(system.toClassic)
          recoveryPermitter.tell(RecoveryPermitter.RequestRecoveryPermit, permitHolder.ref)
          permitHolder.expectMsg(RecoveryPermitter.RecoveryPermitGranted)

          send(actor, Fail)
          probe.expectMessage(Restarting)
          barrier(actor, pid, probe)

          oldWhen.success(Done)
          if (poisonPill) actor.toClassic ! PoisonPill
          else actor ! Add("new", probe.ref)
          recoveryPermitter.tell(RecoveryPermitter.ReturnRecoveryPermit, permitHolder.ref)

          probe.expectMessage(Recovered)
          if (poisonPill) {
            probe.expectTerminated(actor)
            persisted(pid) shouldBe empty
          } else {
            probe.expectMessage("new")
            persisted(pid) shouldBe Seq("new")
          }
        }
    }
  }
}
