/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed

import scala.annotation.tailrec
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

import akka.Done
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import akka.actor.typed.Behavior
import akka.actor.typed.internal.PoisonPill
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.DeleteMessagesSuccess
import akka.persistence.DeleteSnapshotsSuccess
import akka.persistence.SelectedSnapshot
import akka.persistence.{ SnapshotMetadata => ClassicSnapshotMetadata }
import akka.persistence.{ SnapshotSelectionCriteria => ClassicSnapshotSelectionCriteria }
import akka.persistence.snapshot.SnapshotStore
import akka.persistence.testkit.PersistenceTestKitPlugin
import akka.persistence.testkit.query.scaladsl.PersistenceTestKitReadJournal
import akka.persistence.testkit.scaladsl.PersistenceTestKit
import akka.persistence.typed.internal.EventSourcedBehaviorImpl
import akka.persistence.typed.internal.InternalProtocol
import akka.persistence.typed.internal.InternalProtocol.ReplicatedEventEnvelope
import akka.persistence.typed.internal.PublishedEventImpl
import akka.persistence.typed.internal.ReplicatedEvent
import akka.persistence.typed.internal.ReplicatedEventAck
import akka.persistence.typed.internal.ReplicatedPublishedEventMetaData
import akka.persistence.typed.internal.Running
import akka.persistence.typed.internal.VersionVector
import akka.persistence.typed.scaladsl.Effect
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.persistence.typed.scaladsl.ReplicatedEventSourcing

object ReplicatedEventStashSpec {

  val EntityType = "ReplicatedEventStashSpec"

  // Published on the event stream when the snapshot store starts to save a snapshot.
  // The save completes when the test completes the promise.
  final case class SavingSnapshot(persistenceId: String, sequenceNr: Long, done: Promise[Unit])

  // Keeps no snapshot, so recovery replays all events.
  class ControlledSnapshotStore extends SnapshotStore {
    override def loadAsync(
        persistenceId: String,
        criteria: ClassicSnapshotSelectionCriteria): Future[Option[SelectedSnapshot]] =
      Future.successful(None)

    override def saveAsync(metadata: ClassicSnapshotMetadata, snapshot: Any): Future[Unit] = {
      val done = Promise[Unit]()
      context.system.eventStream.publish(SavingSnapshot(metadata.persistenceId, metadata.sequenceNr, done))
      done.future
    }

    override def deleteAsync(metadata: ClassicSnapshotMetadata): Future[Unit] =
      Future.successful(())

    override def deleteAsync(persistenceId: String, criteria: ClassicSnapshotSelectionCriteria): Future[Unit] =
      Future.successful(())
  }

  def config: Config =
    PersistenceTestKitPlugin.config.withFallback(ConfigFactory.parseString(s"""
      akka.persistence.snapshot-store.plugin = "controlled-snapshot-store"
      controlled-snapshot-store.class = "${classOf[ControlledSnapshotStore].getName}"
      """))

  // Stores a snapshot after an event that starts with "snap".
  object StashBehavior {
    sealed trait Command
    final case class Add(text: String, replyTo: ActorRef[Done]) extends Command
    // Persists the text when the future is completed. Messages that arrive before that are stashed.
    final case class AddWhen(text: String, when: Future[Done], replyTo: ActorRef[Done]) extends Command
    final case class Get(replyTo: ActorRef[Set[String]]) extends Command
    // Sends the message to the entity, and persists nothing.
    final case class SendToSelf(msg: Any) extends Command

    // a test probe does not accept a signal as a message
    final case class DeleteSignal(signal: EventSourcedSignal)

    def apply(
        entityId: String,
        replicaId: ReplicaId,
        allReplicas: Set[ReplicaId],
        deleteSignals: Option[ActorRef[DeleteSignal]] = None): Behavior[Command] =
      Behaviors.setup { ctx =>
        ReplicatedEventSourcing.commonJournalConfig(
          ReplicationId(EntityType, entityId, replicaId),
          allReplicas,
          PersistenceTestKitReadJournal.Identifier) { replicationContext =>
          EventSourcedBehavior[Command, String, Set[String]](
            replicationContext.persistenceId,
            Set.empty,
            (state, command) =>
              command match {
                case Add(text, replyTo) =>
                  Effect.persist(text).thenRun(_ => replyTo ! Done)
                case AddWhen(text, when, replyTo) =>
                  Effect.async[String, Set[String]](when.map(_ =>
                    Effect.persist[String, Set[String]](text).thenRun(_ => replyTo ! Done))(ExecutionContext.parasitic))
                case Get(replyTo) =>
                  replyTo ! state
                  Effect.none
                case SendToSelf(msg) =>
                  ctx.self.unsafeUpcast[Any] ! msg
                  Effect.none
              },
            (state, event) => state + event).snapshotWhen((_, event, _) => event.startsWith("snap")).receiveSignal {
            case (_, signal: DeleteEventsCompleted)    => deleteSignals.foreach(_ ! DeleteSignal(signal))
            case (_, signal: DeleteSnapshotsCompleted) => deleteSignals.foreach(_ ! DeleteSignal(signal))
          }
        }
      }
  }
}

class ReplicatedEventStashSpec
    extends ScalaTestWithActorTestKit(ReplicatedEventStashSpec.config)
    with AnyWordSpecLike
    with LogCapturing {

  import ReplicatedEventStashSpec._
  import ReplicatedEventStashSpec.StashBehavior._

  private val DCA = ReplicaId("DC-A")
  private val DCB = ReplicaId("DC-B")
  private val DCC = ReplicaId("DC-C")
  // The entity starts a replication stream for B and one for C. Each stream sends GetSeenSequenceNr to the entity
  // when it starts, at a time that the tests do not control.
  private val AllReplicas = Set(DCA, DCB, DCC)

  private var idCounter = 0
  private def nextEntityId(): String = {
    idCounter += 1
    s"stash-$idCounter"
  }

  private val persistenceTestKit = PersistenceTestKit(system)

  private def persistenceId(id: String): String =
    ReplicationId(EntityType, id, DCA).persistenceId.id

  private def persisted(id: String): Seq[Any] =
    persistenceTestKit.persistedInStorage(persistenceId(id))

  // Classic subscribe completes before it returns, so the probe is subscribed before the first entity starts.
  private val snapshotProbe = createTestProbe[SavingSnapshot]()
  system.toClassic.eventStream.subscribe(snapshotProbe.ref.toClassic, classOf[SavingSnapshot])

  // The entity is storing the snapshot when this returns. It handles the messages that the test sends after this
  // when the snapshot has been stored.
  @tailrec private def savingSnapshot(id: String): SavingSnapshot = {
    val saving = snapshotProbe.receiveMessage()
    if (saving.persistenceId == persistenceId(id)) saving
    else savingSnapshot(id)
  }

  private def spawnEntity(id: String): ActorRef[Command] =
    spawn(StashBehavior(id, DCA, AllReplicas))

  private def streamEvent(
      origin: ReplicaId,
      seqNr: Long,
      event: String,
      ack: ActorRef[ReplicatedEventAck.type]): ReplicatedEventEnvelope[String] =
    ReplicatedEventEnvelope(ReplicatedEvent(event, None, origin, seqNr, VersionVector(origin.id, seqNr)), ack)

  // without a reply address, the event is from a lossy transport
  private def publishedEvent(
      id: String,
      origin: ReplicaId,
      seqNr: Long,
      event: String,
      replyTo: Option[ActorRef[Done]] = None): PublishedEventImpl =
    PublishedEventImpl(
      ReplicationId(EntityType, id, origin).persistenceId,
      seqNr,
      event,
      System.currentTimeMillis(),
      Some(new ReplicatedPublishedEventMetaData(origin, VersionVector(origin.id, seqNr), None)),
      replyTo)

  private def send(actor: ActorRef[_], msg: Any): Unit =
    actor.asInstanceOf[ActorRef[Any]] ! msg

  private type Message = (String, (String, ActorRef[Any]) => Any, Seq[Any])

  // b1 of replica B, and what the entity sends to the reply address when it handles the event
  private val streamB1: Message =
    (
      "an event from the replication stream",
      (_, replyTo) => streamEvent(DCB, 1L, "b1", replyTo),
      Seq(ReplicatedEventAck))
  private val publishedB1: Message =
    ("a published event", (id, _) => publishedEvent(id, DCB, 1L, "b1"), Nil)
  private val publishedB1WithReply: Message =
    (
      "a published event with a reply address",
      (id, replyTo) => publishedEvent(id, DCB, 1L, "b1", Some(replyTo)),
      Seq(Done))

  // messages that persist nothing, when b1 of replica B has been persisted, and their replies
  private val messagesThatPersistNothing: Seq[Message] = Seq(
    (
      "a duplicate from the replication stream",
      (_, replyTo) => streamEvent(DCB, 1L, "b1-again", replyTo),
      Seq(ReplicatedEventAck)),
    ("a published duplicate", (id, _) => publishedEvent(id, DCB, 1L, "b1-again"), Nil),
    ("GetSeenSequenceNr", (_, replyTo) => EventSourcedBehaviorImpl.GetSeenSequenceNr(DCB, replyTo), Seq(1L)))

  private val queries: Seq[(String, ActorRef[Any] => Any)] = Seq(
    "GetSeenSequenceNr" -> (replyTo => EventSourcedBehaviorImpl.GetSeenSequenceNr(DCB, replyTo)),
    "GetVersion" -> (replyTo => EventSourcedBehaviorImpl.GetVersion(replyTo)))

  "A Replicated Event Sourced actor" must {

    Seq(streamB1, publishedB1, publishedB1WithReply).foreach {
      case (kind, event, replies) =>
        s"handle a replicated event that is received while a snapshot is stored, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val lastProbe = createTestProbe[Done]()
          val actor = spawnEntity(id)

          actor ! Add("snap", probe.ref)
          val saving = savingSnapshot(id)
          actor ! Add("x1", probe.ref)
          send(actor, event(id, probe.ref))
          actor ! Add("x2", lastProbe.ref)
          saving.done.success(())

          lastProbe.expectMessage(Done)
          persisted(id) shouldBe Seq("snap", "x1", "b1", "x2")
          // The replies to snap and x1 come after the snapshot has been stored. The reply to the event comes after
          // them, so the event is not acknowledged before the snapshot has been stored.
          probe.receiveMessages(2 + replies.size) shouldBe Seq(Done, Done) ++ replies
        }
    }

    "not lose a replicated event that is received while a snapshot is stored" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val ackProbe = createTestProbe[ReplicatedEventAck.type]()
      val stateProbe = createTestProbe[Set[String]]()
      val actor = spawnEntity(id)

      actor ! Add("snap", probe.ref)
      val saving = savingSnapshot(id)
      send(actor, streamEvent(DCB, 1L, "b1", ackProbe.ref))
      actor ! Add("x1", probe.ref)
      saving.done.success(())
      probe.receiveMessages(2)

      // the next event of B
      send(actor, streamEvent(DCB, 2L, "b2", ackProbe.ref))
      actor ! Get(stateProbe.ref)
      stateProbe.receiveMessage()

      persisted(id) shouldBe Seq("snap", "b1", "x1", "b2")
      ackProbe.receiveMessages(2)
    }

    "handle replicated events of several replicas in order while a snapshot is stored" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val ackProbe = createTestProbe[ReplicatedEventAck.type]()
      val actor = spawnEntity(id)

      actor ! Add("snap", probe.ref)
      val saving = savingSnapshot(id)
      send(actor, publishedEvent(id, DCC, 1L, "c1"))
      send(actor, streamEvent(DCB, 1L, "b1", ackProbe.ref))
      send(actor, streamEvent(DCB, 2L, "b2", ackProbe.ref))
      actor ! Add("x1", probe.ref)
      saving.done.success(())

      probe.receiveMessages(2)
      persisted(id) shouldBe Seq("snap", "c1", "b1", "b2", "x1")
      ackProbe.receiveMessages(2)
    }

    // The entity unstashes SendToSelf first, so the event is in the mailbox before the message that continues the
    // unstash after the recursion limit. The entity receives the event while it waits for that message.
    Seq(streamB1, publishedB1, publishedB1WithReply).foreach {
      case (kind, event, replies) =>
        s"handle a replicated event while a long stash is unstashed, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val getProbe = createTestProbe[Set[String]]()
          val actor = spawnEntity(id)

          val when = Promise[Done]()
          actor ! AddWhen("first", when.future, probe.ref)
          actor ! SendToSelf(event(id, probe.ref))
          // more than the limit of recursive unstash
          val gets = Running.MaxRecursiveUnstash + 50
          (1 to gets).foreach(_ => actor ! Get(getProbe.ref))
          actor ! Add("x1", probe.ref)
          when.success(Done)

          probe.receiveMessages(2) shouldBe Seq(Done, Done)
          getProbe.receiveMessages(gets)
          // handled when the event has been persisted
          actor ! Get(getProbe.ref)
          getProbe.receiveMessage()
          persisted(id) shouldBe Seq("first", "x1", "b1")
          probe.receiveMessages(replies.size) shouldBe replies
        }
    }

    queries.foreach {
      case (name, query) =>
        s"handle stashed commands after $name" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val queryProbe = createTestProbe[Any]()
          val actor = spawnEntity(id)

          actor ! Add("snap", probe.ref)
          val saving = savingSnapshot(id)
          send(actor, query(queryProbe.ref))
          actor ! Add("x1", probe.ref)
          actor ! Add("x2", probe.ref)
          saving.done.success(())

          queryProbe.receiveMessage()
          actor ! Add("x3", probe.ref)
          probe.receiveMessages(4)
          persisted(id) shouldBe Seq("snap", "x1", "x2", "x3")
        }
    }

    "handle stashed commands after GetSeenSequenceNr, without another message" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val queryProbe = createTestProbe[Long]()
      val actor = spawnEntity(id)

      actor ! Add("snap", probe.ref)
      val saving = savingSnapshot(id)
      send(actor, EventSourcedBehaviorImpl.GetSeenSequenceNr(DCB, queryProbe.ref))
      actor ! Add("x1", probe.ref)
      actor ! Add("x2", probe.ref)
      saving.done.success(())

      queryProbe.expectMessage(0L)
      probe.receiveMessages(3)
      persisted(id) shouldBe Seq("snap", "x1", "x2")
    }

    messagesThatPersistNothing.foreach {
      case (kind, message, replies) =>
        s"stop on PoisonPill that is received while a snapshot is stored, when the last stashed message is $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val actor = spawnEntity(id)
          send(actor, publishedEvent(id, DCB, 1L, "b1"))

          actor ! Add("snap", probe.ref)
          val saving = savingSnapshot(id)
          actor ! Add("x1", probe.ref)
          send(actor, message(id, probe.ref))
          actor.toClassic ! PoisonPill
          saving.done.success(())

          probe.receiveMessages(2) shouldBe Seq(Done, Done)
          persisted(id) shouldBe Seq("b1", "snap", "x1")
          probe.receiveMessages(replies.size) shouldBe replies
          probe.expectTerminated(actor)
        }
    }

    Seq(streamB1, publishedB1).foreach {
      case (kind, event, _) =>
        s"not handle a replicated event that is received after PoisonPill while a snapshot is stored, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val actor = spawnEntity(id)

          actor ! Add("snap", probe.ref)
          val saving = savingSnapshot(id)
          actor.toClassic ! PoisonPill
          send(actor, event(id, probe.ref))
          saving.done.success(())

          probe.expectMessage(Done)
          probe.expectTerminated(actor)
          persisted(id) shouldBe Seq("snap")
        }
    }

    // As in the long stash test. The entity receives PoisonPill and then the event while it waits for the message
    // that continues the unstash. It handles the messages that were stashed before PoisonPill, and then stops.
    Seq(streamB1, publishedB1, publishedB1WithReply).foreach {
      case (kind, event, _) =>
        s"not handle a replicated event that is received after PoisonPill while a long stash is unstashed, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val getProbe = createTestProbe[Set[String]]()
          val actor = spawnEntity(id)

          val when = Promise[Done]()
          actor ! AddWhen("first", when.future, probe.ref)
          actor ! SendToSelf(PoisonPill)
          actor ! SendToSelf(event(id, probe.ref))
          (1 to Running.MaxRecursiveUnstash + 50).foreach(_ => actor ! Get(getProbe.ref))
          actor ! Add("x1", probe.ref)
          when.success(Done)

          probe.receiveMessages(2) shouldBe Seq(Done, Done)
          probe.expectTerminated(actor)
          persisted(id) shouldBe Seq("first", "x1")
        }
    }

    // As in the long stash test. The response is in the mailbox before the message that continues the unstash.
    // A real response arrives there when a delete of retention completes during a long unstash.
    Seq[(String, InternalProtocol, EventSourcedSignal)](
      ("events", InternalProtocol.JournalResponse(DeleteMessagesSuccess(1L)), DeleteEventsCompleted(1L)),
      (
        "snapshots",
        InternalProtocol.SnapshotterResponse(
          DeleteSnapshotsSuccess(ClassicSnapshotSelectionCriteria(maxSequenceNr = 1L))),
        DeleteSnapshotsCompleted(DeletionTarget.Criteria(SnapshotSelectionCriteria.latest.withMaxSequenceNr(1L)))))
      .foreach {
        case (kind, response, signal) =>
          s"handle the response to a delete of $kind while a long stash is unstashed" in {
            val id = nextEntityId()
            val probe = createTestProbe[Any]()
            val getProbe = createTestProbe[Set[String]]()
            val signalProbe = createTestProbe[DeleteSignal]()
            val actor = spawn(StashBehavior(id, DCA, AllReplicas, Some(signalProbe.ref)))

            val when = Promise[Done]()
            actor ! AddWhen("first", when.future, probe.ref)
            actor ! SendToSelf(response)
            (1 to Running.MaxRecursiveUnstash + 50).foreach(_ => actor ! Get(getProbe.ref))
            actor ! Add("x1", probe.ref)
            when.success(Done)

            signalProbe.expectMessage(DeleteSignal(signal))
            probe.receiveMessages(2) shouldBe Seq(Done, Done)
            persisted(id) shouldBe Seq("first", "x1")
          }
      }
  }

}
