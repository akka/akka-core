/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed

import java.util.concurrent.ConcurrentHashMap

import scala.concurrent.duration._
import scala.reflect.ClassTag

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

import akka.{ actor => classic }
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
import akka.persistence.AtomicWrite
import akka.persistence.DeleteMessagesSuccess
import akka.persistence.DeleteSnapshotsSuccess
import akka.persistence.JournalProtocol.DeleteMessagesTo
import akka.persistence.JournalProtocol.RecoverySuccess
import akka.persistence.JournalProtocol.ReplayMessages
import akka.persistence.JournalProtocol.ReplayedMessage
import akka.persistence.JournalProtocol.WriteMessageFailure
import akka.persistence.JournalProtocol.WriteMessageSuccess
import akka.persistence.JournalProtocol.WriteMessages
import akka.persistence.JournalProtocol.WriteMessagesFailed
import akka.persistence.JournalProtocol.WriteMessagesSuccessful
import akka.persistence.Persistence
import akka.persistence.PersistentRepr
import akka.persistence.RecoveryPermitter
import akka.persistence.SaveSnapshotSuccess
import akka.persistence.SelectedSnapshot
import akka.persistence.SnapshotProtocol.DeleteSnapshots
import akka.persistence.SnapshotProtocol.LoadSnapshot
import akka.persistence.SnapshotProtocol.LoadSnapshotResult
import akka.persistence.SnapshotProtocol.SaveSnapshot
import akka.persistence.typed.internal.EventSourcedBehaviorImpl
import akka.persistence.typed.internal.InternalProtocol
import akka.persistence.typed.scaladsl.Effect
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.persistence.typed.scaladsl.RetentionCriteria
import akka.testkit.{ TestProbe => ClassicTestProbe }

object EventSourcedLateResponseSpec {

  // the signal handler throws for it, which restarts the entity
  case object Fail extends Signal

  // The signal handler sends these to the probe. A probe cannot receive a signal.
  case object Recovered
  case object Restarting
  case object EventsDeleted
  case object SnapshotsDeleted

  object Entity {
    sealed trait Command
    final case class Get(n: Int, replyTo: ActorRef[Int]) extends Command
    final case class Persist(k: Int) extends Command

    // The state is the number of events.
    def apply(persistenceId: PersistenceId, probe: ActorRef[Any]): EventSourcedBehavior[Command, String, Int] =
      EventSourcedBehavior[Command, String, Int](
        persistenceId,
        emptyState = 0,
        commandHandler = (_, command) =>
          command match {
            case Get(n, replyTo) => Effect.reply(replyTo)(n)
            case Persist(k)      => Effect.persist(Vector.fill(k)("event"))
          },
        eventHandler = (count, _) => count + 1).receiveSignal {
        case (_, Fail)                        => throw TestException("fail")
        case (_, RecoveryCompleted)           => probe ! Recovered
        case (_, PreRestart)                  => probe ! Restarting
        case (_, DeleteEventsCompleted(_))    => probe ! EventsDeleted
        case (_, DeleteSnapshotsCompleted(_)) => probe ! SnapshotsDeleted
      }
  }

  // A request of the entity to the journal or the snapshot store, and the actor that the response goes to.
  final case class Request(request: Any, replyTo: classic.ActorRef)

  // The test registers the probe for the persistence id of its entity.
  val requestProbes = new ConcurrentHashMap[String, ActorRef[Request]]

  private def forward(persistenceId: String, request: Any, replyTo: classic.ActorRef): Unit =
    requestProbes.get(persistenceId) ! Request(request, replyTo)

  // Sends each request to the test, which answers it.
  class Journal extends classic.Actor {
    override def receive: Receive = {
      case w: WriteMessages =>
        forward(w.messages.head.asInstanceOf[AtomicWrite].persistenceId, w, w.persistentActor)
      case r: ReplayMessages   => forward(r.persistenceId, r, r.persistentActor)
      case d: DeleteMessagesTo => forward(d.persistenceId, d, d.persistentActor)
    }
  }

  // Sends each request to the test, which answers it.
  class SnapshotStore extends classic.Actor {
    override def receive: Receive = {
      case l: LoadSnapshot    => forward(l.persistenceId, l, sender())
      case s: SaveSnapshot    => forward(s.metadata.persistenceId, s, sender())
      case d: DeleteSnapshots => forward(d.persistenceId, d, sender())
    }
  }

  def config: Config =
    ConfigFactory.parseString(s"""
        akka.persistence.max-concurrent-recoveries = 1
        akka.persistence.journal.plugin = "late-response-journal"
        akka.persistence.snapshot-store.plugin = "late-response-snapshot-store"
        late-response-journal {
          class = "${classOf[Journal].getName}"
          recovery-event-timeout = 1s
        }
        late-response-snapshot-store {
          class = "${classOf[SnapshotStore].getName}"
        }
        """)
}

class EventSourcedLateResponseSpec
    extends ScalaTestWithActorTestKit(EventSourcedLateResponseSpec.config)
    with AnyWordSpecLike
    with LogCapturing {

  import EventSourcedLateResponseSpec._
  import Entity._

  private val backoff = SupervisorStrategy.restartWithBackoff(200.millis, 200.millis, 0.0)

  private var idCounter = 0
  private def nextPersistenceId(): PersistenceId = {
    idCounter += 1
    PersistenceId.ofUniqueId(s"late-response-$idCounter")
  }

  private def send(actor: ActorRef[Command], msg: Any): Unit =
    actor.unsafeUpcast[Any] ! msg

  private def restarting(behavior: Behavior[Command]): Behavior[Command] =
    Behaviors.supervise(behavior).onFailure[TestException](SupervisorStrategy.restart)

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

  // Receives the requests of the entity to the journal and the snapshot store. Holds the events and the snapshot that
  // the test has answered as written or saved, and replays them in a recovery.
  private final class Store(persistenceId: PersistenceId) {
    private val probe = createTestProbe[Request]()
    requestProbes.put(persistenceId.id, probe.ref)
    private var events = Vector.empty[PersistentRepr]
    private var snapshot: Option[SelectedSnapshot] = None

    def expectRequest[T](implicit tag: ClassTag[T]): (T, classic.ActorRef) = {
      val request = probe.expectMessageType[Request]
      request.request match {
        case r: T  => (r, request.replyTo)
        case other => fail(s"Expected a request of type [${tag.runtimeClass.getName}], got [$other]")
      }
    }

    def answerRecovery(): Unit = {
      val (load, loadReplyTo) = expectRequest[LoadSnapshot]
      loadReplyTo ! LoadSnapshotResult(snapshot, load.toSequenceNr)
      val (replay, replayReplyTo) = expectRequest[ReplayMessages]
      events
        .filter(e => e.sequenceNr >= replay.fromSequenceNr && e.sequenceNr <= replay.toSequenceNr)
        .foreach(e => replayReplyTo ! ReplayedMessage(e))
      replayReplyTo ! RecoverySuccess(events.lastOption.map(_.sequenceNr).getOrElse(0L))
    }

    private def written(write: WriteMessages): Vector[PersistentRepr] =
      write.messages.toVector.flatMap {
        case a: AtomicWrite => a.payload
        case other          => fail(s"Unexpected write [$other]")
      }

    def writeSucceeded(write: WriteMessages): Unit = {
      val reprs = written(write)
      events ++= reprs
      write.persistentActor ! WriteMessagesSuccessful
      reprs.foreach(r => write.persistentActor ! WriteMessageSuccess(r, write.actorInstanceId))
    }

    def writeFailed(write: WriteMessages): Unit = {
      val reprs = written(write)
      val cause = TestException("write failed")
      write.persistentActor ! WriteMessagesFailed(cause, reprs.size)
      reprs.foreach(r => write.persistentActor ! WriteMessageFailure(r, cause, write.actorInstanceId))
    }

    def snapshotSaved(save: SaveSnapshot, replyTo: classic.ActorRef): Unit = {
      snapshot = Some(SelectedSnapshot(save.metadata, save.snapshot))
      replyTo ! SaveSnapshotSuccess(save.metadata)
    }
  }

  // A classic probe that holds the only recovery permit, so that a new incarnation of the entity waits for it in
  // RequestingRecoveryPermit.
  private final class PermitHolder {
    private val permitter = Persistence(system).recoveryPermitter
    private val holder = ClassicTestProbe()(system.toClassic)
    private var returned = false

    // Waits until the permitter grants the permit, also when the entity holds it at first.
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

  // Spawns the entity and answers its first recovery.
  private def spawnRecovered(behavior: Behavior[Command], store: Store, probe: TestProbe[Any]): ActorRef[Command] = {
    val actor = spawn(behavior)
    store.answerRecovery()
    probe.expectMessage(Recovered)
    actor
  }

  // The new incarnation waits for the permit and has received the late message. Sends Get(0), returns the permit and
  // answers the recovery. The reply 0 must come before the reply to the barrier.
  private def expectCommandHandled(
      actor: ActorRef[Command],
      persistenceId: PersistenceId,
      store: Store,
      probe: TestProbe[Any],
      permit: PermitHolder): Unit = {
    actor ! Get(0, probe.ref)
    barrier(actor, persistenceId, probe)
    permit.release()
    store.answerRecovery()
    probe.expectMessage(Recovered)
    barrier(actor, persistenceId, probe, 0)
  }

  "An event sourced entity" must {

    "handle a command after a write response from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val actor = spawnRecovered(restarting(Entity(persistenceId, probe.ref)), store, probe)
      permit.take()
      actor ! Persist(1)
      val (write, _) = store.expectRequest[WriteMessages]
      send(actor, Fail)
      probe.expectMessage(Restarting)
      store.writeSucceeded(write)
      expectCommandHandled(actor, persistenceId, store, probe, permit)
    }

    "stop on a PoisonPill after a write response from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val actor = spawnRecovered(restarting(Entity(persistenceId, probe.ref)), store, probe)
      permit.take()
      actor ! Persist(1)
      val (write, _) = store.expectRequest[WriteMessages]
      send(actor, Fail)
      probe.expectMessage(Restarting)
      store.writeSucceeded(write)
      actor.toClassic ! PoisonPill
      barrier(actor, persistenceId, probe)
      permit.release()
      store.answerRecovery()
      probe.expectMessage(Recovered)
      probe.expectTerminated(actor)
    }

    "keep the order of commands after a write response from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val actor = spawnRecovered(restarting(Entity(persistenceId, probe.ref)), store, probe)
      permit.take()
      actor ! Persist(1)
      val (write, _) = store.expectRequest[WriteMessages]
      send(actor, Fail)
      probe.expectMessage(Restarting)
      store.writeSucceeded(write)
      actor ! Get(0, probe.ref)
      barrier(actor, persistenceId, probe)
      permit.release()
      store.answerRecovery()
      probe.expectMessage(Recovered)
      actor ! Get(1000, probe.ref)
      probe.receiveMessages(2) shouldBe Seq(0, 1000)
    }

    "handle commands in order after a write failure from before a restart with backoff" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val actor = spawnRecovered(Entity(persistenceId, probe.ref).onPersistFailure(backoff), store, probe)
      permit.take()
      actor ! Persist(2)
      val (write, _) = store.expectRequest[WriteMessages]
      // The entity stashes Get(1) while it waits for the write. The internal stash survives a restart after a failed
      // write, so Get(1) comes ahead of the late response there.
      actor ! Get(1, probe.ref)
      // The first WriteMessageFailure fails the entity. The supervisor stashes the second one during the backoff and
      // delivers it to the new incarnation.
      store.writeFailed(write)
      probe.expectMessage(Restarting)
      actor ! Get(2, probe.ref)
      actor ! Get(3, probe.ref)
      barrier(actor, persistenceId, probe)
      permit.release()
      store.answerRecovery()
      probe.expectMessage(Recovered)
      actor ! Get(4, probe.ref)
      probe.receiveMessages(4) shouldBe Seq(1, 2, 3, 4)
    }

    "handle a command after a replay response from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val actor = spawn(Entity(persistenceId, probe.ref).onPersistFailure(backoff))
      val (load, loadReplyTo) = store.expectRequest[LoadSnapshot]
      loadReplyTo ! LoadSnapshotResult(None, load.toSequenceNr)
      val (_, replayReplyTo) = store.expectRequest[ReplayMessages]
      // the replay times out, and the entity returns the permit and fails
      permit.take()
      probe.expectMessage(Restarting)
      replayReplyTo ! RecoverySuccess(0L)
      expectCommandHandled(actor, persistenceId, store, probe, permit)
    }

    "handle a command after a snapshot load result from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val actor = spawn(Entity(persistenceId, probe.ref).onPersistFailure(backoff))
      val (load, loadReplyTo) = store.expectRequest[LoadSnapshot]
      // the snapshot load times out, and the entity returns the permit and fails
      permit.take()
      probe.expectMessage(Restarting)
      loadReplyTo ! LoadSnapshotResult(None, load.toSequenceNr)
      expectCommandHandled(actor, persistenceId, store, probe, permit)
    }

    "handle a command after a snapshot save response from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val behavior = Entity(persistenceId, probe.ref).snapshotWhen((_, _, _) => true)
      val actor = spawnRecovered(restarting(behavior), store, probe)
      permit.take()
      actor ! Persist(1)
      val (write, _) = store.expectRequest[WriteMessages]
      store.writeSucceeded(write)
      val (save, saveReplyTo) = store.expectRequest[SaveSnapshot]
      send(actor, Fail)
      probe.expectMessage(Restarting)
      store.snapshotSaved(save, saveReplyTo)
      expectCommandHandled(actor, persistenceId, store, probe, permit)
    }

    "not signal an event deletion from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val behavior =
        Entity(persistenceId, probe.ref).snapshotWhen((_, _, _) => true, deleteEventsOnSnapshot = true)
      val actor = spawnRecovered(restarting(behavior), store, probe)
      permit.take()
      actor ! Persist(1)
      val (write, _) = store.expectRequest[WriteMessages]
      store.writeSucceeded(write)
      val (save, saveReplyTo) = store.expectRequest[SaveSnapshot]
      store.snapshotSaved(save, saveReplyTo)
      val (delete, deleteReplyTo) = store.expectRequest[DeleteMessagesTo]
      send(actor, Fail)
      probe.expectMessage(Restarting)
      deleteReplyTo ! DeleteMessagesSuccess(delete.toSequenceNr)
      // EventsDeleted would come ahead of the reply 0
      expectCommandHandled(actor, persistenceId, store, probe, permit)
    }

    "not signal a snapshot deletion from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val behavior = Entity(persistenceId, probe.ref).withRetention(RetentionCriteria.snapshotEvery(1, 1))
      val actor = spawnRecovered(restarting(behavior), store, probe)
      permit.take()
      actor ! Persist(2)
      val (write, _) = store.expectRequest[WriteMessages]
      store.writeSucceeded(write)
      val (save, saveReplyTo) = store.expectRequest[SaveSnapshot]
      store.snapshotSaved(save, saveReplyTo)
      val (delete, deleteReplyTo) = store.expectRequest[DeleteSnapshots]
      send(actor, Fail)
      probe.expectMessage(Restarting)
      deleteReplyTo ! DeleteSnapshotsSuccess(delete.criteria)
      // SnapshotsDeleted would come ahead of the reply 0
      expectCommandHandled(actor, persistenceId, store, probe, permit)
    }

    "handle a command after a recovery timer tick from before a restart" in withPermitHolder { permit =>
      val persistenceId = nextPersistenceId()
      val probe = createTestProbe[Any]()
      val store = new Store(persistenceId)
      val actor = spawnRecovered(restarting(Entity(persistenceId, probe.ref)), store, probe)
      permit.take()
      send(actor, Fail)
      probe.expectMessage(Restarting)
      // as the recovery timer of the earlier incarnation sends it
      send(actor, InternalProtocol.RecoveryTickEvent(snapshot = false))
      expectCommandHandled(actor, persistenceId, store, probe, permit)
    }
  }
}
