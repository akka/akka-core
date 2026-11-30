/*
 * Copyright (C) 2020-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed

import org.scalatest.wordspec.AnyWordSpecLike

import akka.Done
import akka.actor.testkit.typed.TestException
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import akka.actor.typed.Behavior
import akka.actor.typed.PostStop
import akka.actor.typed.Signal
import akka.actor.typed.Terminated
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.CompositeMetadata
import akka.persistence.testkit.PersistenceTestKitPlugin
import akka.persistence.testkit.query.scaladsl.PersistenceTestKitReadJournal
import akka.persistence.testkit.scaladsl.PersistenceTestKit
import akka.persistence.typed.internal.InternalProtocol.ReplicatedEventEnvelope
import akka.persistence.typed.internal.ReplicatedEvent
import akka.persistence.typed.internal.ReplicatedEventAck
import akka.persistence.typed.internal.ReplicatedEventMetadata
import akka.persistence.typed.internal.{ ReplicatedPublishedEventMetaData, VersionVector }
import akka.persistence.typed.scaladsl.Effect
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.persistence.typed.scaladsl.ReplicatedEventSourcing
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration.DurationInt

import akka.persistence.typed.scaladsl.EventWithMetadata

object ReplicatedEventPublishingSpec {

  val EntityType = "EventPublishingSpec"

  object MyReplicatedBehavior {
    trait Command
    case class Add(text: String, replyTo: ActorRef[Done]) extends Command
    // Persists the text when the future is completed. Messages that arrive before that are stashed.
    case class AddWhen(text: String, when: Future[Done], replyTo: ActorRef[Done]) extends Command
    case class Get(replyTo: ActorRef[Set[String]]) extends Command
    case class GetMetadata(replyTo: ActorRef[Option[String]]) extends Command
    case object Stop extends Command

    def apply(
        entityId: String,
        replicaId: ReplicaId,
        allReplicas: Set[ReplicaId],
        modifyBehavior: EventSourcedBehavior[Command, String, Set[String]] => EventSourcedBehavior[
          Command,
          String,
          Set[String]] = identity): Behavior[Command] =
      Behaviors.setup { ctx =>
        ReplicatedEventSourcing.commonJournalConfig(
          ReplicationId(EntityType, entityId, replicaId),
          allReplicas,
          PersistenceTestKitReadJournal.Identifier)(
          replicationContext =>
            modifyBehavior(EventSourcedBehavior[Command, String, Set[String]](
              replicationContext.persistenceId,
              Set.empty,
              (state, command) =>
                command match {
                  case Add(string, replyTo) =>
                    ctx.log.debug("Persisting [{}]", string)
                    Effect.persist(string).thenRun { _ =>
                      ctx.log.debug("Ack:ing [{}]", string)
                      replyTo ! Done
                    }
                  case AddWhen(string, when, replyTo) =>
                    Effect.async[String, Set[String]](
                      when.map(_ => Effect.persist[String, Set[String]](string).thenRun(_ => replyTo ! Done))(
                        ExecutionContext.parasitic))
                  case Get(replyTo) =>
                    replyTo ! state
                    Effect.none
                  case GetMetadata(replyTo) =>
                    replyTo ! EventSourcedBehavior.currentMetadata[String](ctx)
                    Effect.none
                  case Stop =>
                    Effect.stop()
                  case unexpected => throw new RuntimeException(s"Unexpected: $unexpected")
                },
              (state, string) => state + string)))
      }

    def externalReplication(entityId: String, replicaId: ReplicaId, allReplicas: Set[ReplicaId]): Behavior[Command] =
      Behaviors.setup { ctx =>
        ReplicatedEventSourcing.externalReplication(ReplicationId(EntityType, entityId, replicaId), allReplicas)(
          replicationContext =>
            EventSourcedBehavior[Command, String, Set[String]](
              replicationContext.persistenceId,
              Set.empty,
              (state, command) =>
                command match {
                  case Add(string, replyTo) =>
                    ctx.log.debug("Persisting [{}]", string)
                    Effect.persist(string).thenRun { _ =>
                      ctx.log.debug("Ack:ing [{}]", string)
                      replyTo ! Done
                    }
                  case Get(replyTo) =>
                    replyTo ! state
                    Effect.none
                  case Stop =>
                    Effect.stop()
                  case unexpected => throw new RuntimeException(s"Unexpected: $unexpected")
                },
              (state, string) => state + string))
      }
  }
}

class ReplicatedEventPublishingSpec
    extends ScalaTestWithActorTestKit(PersistenceTestKitPlugin.config)
    with AnyWordSpecLike
    with LogCapturing {

  val DCA = ReplicaId("DC-A")
  val DCB = ReplicaId("DC-B")
  val DCC = ReplicaId("DC-C")

  private var idCounter = 0
  def nextEntityId(): String = {
    idCounter += 1
    s"myId$idCounter"
  }

  import ReplicatedEventPublishingSpec._

  private val persistenceTestKit = PersistenceTestKit(system)

  // without reply address, as from a lossy transport
  private def publishedEvent(
      entityId: String,
      origin: ReplicaId,
      seqNr: Long,
      event: String,
      entityType: String = EntityType,
      metadata: Option[Any] = None): internal.PublishedEventImpl =
    internal.PublishedEventImpl(
      ReplicationId(entityType, entityId, origin).persistenceId,
      seqNr,
      event,
      System.currentTimeMillis(),
      Some(new ReplicatedPublishedEventMetaData(origin, VersionVector(origin.id, seqNr), metadata)),
      None)

  // the metadata that the origin replica publishes with an event
  private def originMetadata(origin: ReplicaId, seqNr: Long, entries: Any*): Option[Any] =
    CompositeMetadata.construct(
      ReplicatedEventMetadata(origin, seqNr, VersionVector(origin.id, seqNr), concurrent = false) +: entries)

  // the interceptor gets the event and the metadata that it sees,
  // and the signal probe gets PostStop and Terminated with the metadata that the signal handler sees
  private def spawnWithMetadataInterceptor(
      entityId: String,
      intercept: (String, Option[String]) => Future[Done],
      signalProbe: Option[ActorRef[(Signal, Option[String])]] = None,
      watch: Option[ActorRef[_]] = None): ActorRef[MyReplicatedBehavior.Command] =
    spawn(Behaviors.setup[MyReplicatedBehavior.Command] { ctx =>
      watch.foreach(ctx.watch(_))
      MyReplicatedBehavior(entityId, DCA, Set(DCA, DCB), modifyBehavior = _.withReplicatedEventInterceptor {
        (_, event, _, _) =>
          intercept(event, EventSourcedBehavior.currentMetadata[String](ctx))
      }.receiveSignal {
        case (_, signal @ (PostStop | Terminated(_))) =>
          signalProbe.foreach(_ ! (signal -> EventSourcedBehavior.currentMetadata[String](ctx)))
      })
    })

  "An Replicated Event Sourced actor" must {
    "move forward when a published event from a replica is received" in {
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB)))
      val probe = createTestProbe[Any]()
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three"))
    }

    "reply with an ack for a published event if requested" in {
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior.externalReplication(id, DCA, Set(DCA, DCB)))
      val probe = createTestProbe[Any]()

      val ackProbe = createTestProbe[Done]()
      val persistenceId = ReplicationId(EntityType, id, DCB).persistenceId
      // a published event from another replica
      val publishedEvent = internal.PublishedEventImpl(
        persistenceId,
        1L,
        "one",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        Some(ackProbe.ref))
      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent
      ackProbe.receiveMessage()

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one"))

      // also if we publish it again, we ack since we have seen and persisted it
      // even if we deduplicate and don't write anything
      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent
      ackProbe.receiveMessage()

      // nothing changed
      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one"))
    }

    "ignore a published event from a replica is received over a lossy transport when there is a gap in sequence numbers" in {
      // The event could be valid, but we cannot accept it since the lossy transport
      // means an event with seqnr 1 could have been lost, and writing 2 would mean we lose data
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB)))
      val probe = createTestProbe[Any]()
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        2L, // missing 1L
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "three"))
    }

    "accept a published event from a replica is received over a non-lossy transport when there is a gap in sequence numbers" in {
      // scenario:
      // DCB saw a replicated event from DCA first, so already used 1 as seq nr for that
      // then does a write of its own that is now replicating over to DCA - DCA has not seen
      // DCB -> 1 but should still accept the update since the transport is not lossy
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB)))
      val probe = createTestProbe[Any]()
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        2L, // missing 1L
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        Some(probe.ref))
      probe.expectMessage(Done)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three"))
    }

    "accept a published event from an unknown replica" in {
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB)))
      val probe = createTestProbe[Any]()
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCC).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCC, VersionVector.empty, None)),
        None)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three"))
    }

    "ignore an already seen event from a replica" in {
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB)))
      val probe = createTestProbe[Any]()
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, "myId4", DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      // simulate another published event from that replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two-again", // ofc this would be the same in the real world, different just so we can detect
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)

      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three"))
    }

    "handle published events after replay" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val replicatedBehavior = MyReplicatedBehavior(id, DCA, Set(DCA, DCB))
      val incarnation1 = spawn(replicatedBehavior)
      incarnation1 ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      incarnation1 ! MyReplicatedBehavior.Stop
      probe.expectTerminated(incarnation1)

      val incarnation2 = spawn(replicatedBehavior)

      incarnation2 ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one"))
      // replay completed

      // simulate a published event from another replica
      incarnation2.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)

      incarnation2 ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      incarnation2 ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three"))
    }

    "handle published events before and after replay" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val replicatedBehaviorA = MyReplicatedBehavior(id, DCA, Set(DCA, DCB))
      val incarnationA1 = spawn(replicatedBehaviorA)
      incarnationA1 ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      incarnationA1.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)

      incarnationA1 ! MyReplicatedBehavior.Stop
      probe.expectTerminated(incarnationA1)

      val incarnationA2 = spawn(replicatedBehaviorA)

      // simulate a published event from another replica
      incarnationA2.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        2L,
        "three",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)

      incarnationA2 ! MyReplicatedBehavior.Add("four", probe.ref)
      probe.expectMessage(Done)

      incarnationA2 ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three", "four"))
    }

    "intercept published replicated events between two entities" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      case class Intercepted(origin: ReplicaId, seqNr: Long, event: String)
      val interceptProbe = createTestProbe[Intercepted]()
      val addInterceptor
          : EventSourcedBehavior[MyReplicatedBehavior.Command, String, Set[String]] => EventSourcedBehavior[
            MyReplicatedBehavior.Command,
            String,
            Set[String]] =
        _.withReplicatedEventInterceptor { (_, event, origin, seqNr) =>
          interceptProbe.ref ! Intercepted(origin, seqNr, event)
          Future.successful(Done)
        }
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), modifyBehavior = addInterceptor))
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three"))
      interceptProbe.receiveMessage() shouldEqual Intercepted(DCB, 2L, "two")
    }

    "intercept and delay published replicated events between two entities" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      case class Intercepted(origin: ReplicaId, seqNr: Long, event: String)
      val interceptProbe = createTestProbe[Intercepted]()
      implicit val ec: ExecutionContext = system.executionContext
      val addInterceptor
          : EventSourcedBehavior[MyReplicatedBehavior.Command, String, Set[String]] => EventSourcedBehavior[
            MyReplicatedBehavior.Command,
            String,
            Set[String]] =
        _.withReplicatedEventInterceptor { (_, event, origin, seqNr) =>
          interceptProbe.ref ! Intercepted(origin, seqNr, event)
          akka.pattern.after(50.millis)(Future { Done })
        }
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), modifyBehavior = addInterceptor))
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "two", "three"))
      interceptProbe.receiveMessage() shouldEqual Intercepted(DCB, 2L, "two")
    }

    "fail entity if replicated event interceptor fails" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val actor = spawn(
        MyReplicatedBehavior(
          id,
          DCA,
          Set(DCA, DCB),
          modifyBehavior =
            _.withReplicatedEventInterceptor((_, _, _, _) => Future.failed(throw TestException("immediate fail")))))
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      probe.expectTerminated(actor)
    }

    "transform replicated events between two entities" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      case class Intercepted(origin: ReplicaId, seqNr: Long, event: String)
      val addTransformation
          : EventSourcedBehavior[MyReplicatedBehavior.Command, String, Set[String]] => EventSourcedBehavior[
            MyReplicatedBehavior.Command,
            String,
            Set[String]] =
        _.withReplicatedEventsTransformation { (_, eventWithMeta) =>
          EventWithMetadata(eventWithMeta.event.toUpperCase, Nil) :: Nil
        }
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), modifyBehavior = addTransformation))
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "TWO", "three"))
    }

    "transform replicated events and emit additional events" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      case class Intercepted(origin: ReplicaId, seqNr: Long, event: String)
      val addTransformation
          : EventSourcedBehavior[MyReplicatedBehavior.Command, String, Set[String]] => EventSourcedBehavior[
            MyReplicatedBehavior.Command,
            String,
            Set[String]] =
        _.withReplicatedEventsTransformation { (_, eventWithMeta) =>
          EventWithMetadata(eventWithMeta.event.toUpperCase + "-1", Nil) ::
          EventWithMetadata(eventWithMeta.event.toUpperCase + "-2", Nil) ::
          EventWithMetadata(eventWithMeta.event.toUpperCase + "-3", Nil) ::
          Nil
        }
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), modifyBehavior = addTransformation))
      actor ! MyReplicatedBehavior.Add("one", probe.ref)
      probe.expectMessage(Done)

      // simulate a published event from another replica
      actor.asInstanceOf[ActorRef[Any]] ! internal.PublishedEventImpl(
        ReplicationId(EntityType, id, DCB).persistenceId,
        1L,
        "two",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector.empty, None)),
        None)
      actor ! MyReplicatedBehavior.Add("three", probe.ref)
      probe.expectMessage(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("one", "TWO-1", "TWO-2", "TWO-3", "three"))
    }

    "handle stashed commands in order after a published event" in {
      val probe = createTestProbe[Any]()

      val id1 = nextEntityId()
      val actor1 = spawn(MyReplicatedBehavior(id1, DCA, Set(DCA, DCB)))
      actor1 ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set.empty[String])

      val when1 = Promise[Done]()
      actor1 ! MyReplicatedBehavior.AddWhen("first", when1.future, probe.ref)
      actor1.asInstanceOf[ActorRef[Any]] ! publishedEvent(id1, DCB, 1L, "b1")
      (1 to 4).foreach(n => actor1 ! MyReplicatedBehavior.Add(s"c$n", probe.ref))
      when1.success(Done)

      probe.receiveMessages(5).foreach(_ shouldBe Done)
      persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id1, DCA).persistenceId.id) shouldBe
      Seq("first", "b1", "c1", "c2", "c3", "c4")

      // two published events from different replicas
      val id2 = nextEntityId()
      val actor2 = spawn(MyReplicatedBehavior(id2, DCA, Set(DCA, DCB, DCC)))
      actor2 ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set.empty[String])

      val when2 = Promise[Done]()
      actor2 ! MyReplicatedBehavior.AddWhen("first", when2.future, probe.ref)
      actor2.asInstanceOf[ActorRef[Any]] ! publishedEvent(id2, DCB, 1L, "b1")
      actor2.asInstanceOf[ActorRef[Any]] ! publishedEvent(id2, DCC, 1L, "c1")
      actor2 ! MyReplicatedBehavior.Add("x1", probe.ref)
      actor2 ! MyReplicatedBehavior.Add("x2", probe.ref)
      when2.success(Done)

      probe.receiveMessages(3).foreach(_ shouldBe Done)
      persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id2, DCA).persistenceId.id) shouldBe
      Seq("first", "b1", "c1", "x1", "x2")
    }

    "not lose replicated events that were stashed behind a published event" in {
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB, DCC)))
      val probe = createTestProbe[Any]()
      val ackProbe = createTestProbe[ReplicatedEventAck.type]()
      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set.empty[String])

      // an event from the replication stream is ignored when a later event of the same replica has been handled
      def fromStream(seqNr: Long, event: String) =
        ReplicatedEventEnvelope(ReplicatedEvent(event, None, DCB, seqNr, VersionVector(DCB.id, seqNr)), ackProbe.ref)

      val when = Promise[Done]()
      actor ! MyReplicatedBehavior.AddWhen("first", when.future, probe.ref)
      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCC, 1L, "c1")
      actor.asInstanceOf[ActorRef[Any]] ! fromStream(1L, "b1")
      actor.asInstanceOf[ActorRef[Any]] ! fromStream(2L, "b2")
      actor ! MyReplicatedBehavior.Get(probe.ref)
      when.success(Done)

      probe.expectMessage(Done)
      probe.receiveMessage() // the state, when all stashed messages before the Get have been handled
      persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id, DCA).persistenceId.id) shouldBe
      Seq("first", "c1", "b1", "b2")
    }

    // each published event is ignored after the interceptor has completed
    Seq(
      "a duplicate" -> ((id: String) => publishedEvent(id, DCB, 1L, "b1-again")),
      "an event of the own replica" -> ((id: String) => publishedEvent(id, DCA, 1L, "a1")),
      "a gap" -> ((id: String) => publishedEvent(id, DCB, 3L, "b3")),
      "the wrong actor" -> ((id: String) => publishedEvent(id, DCB, 2L, "b2", entityType = "OtherType"))).foreach {
      case (reason, ignoredEvent) =>
        s"handle commands after an ignored published event with a delayed interceptor, for $reason" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val interceptProbe = createTestProbe[Promise[Done]]()
          val actor =
            spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), modifyBehavior = _.withReplicatedEventInterceptor {
              (_, _, _, _) =>
                val intercepted = Promise[Done]()
                interceptProbe.ref ! intercepted
                intercepted.future
            }))

          actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 1L, "b1")
          interceptProbe.receiveMessage().success(Done)
          actor ! MyReplicatedBehavior.Get(probe.ref)
          probe.expectMessage(Set("b1"))

          actor.asInstanceOf[ActorRef[Any]] ! ignoredEvent(id)
          val intercepted = interceptProbe.receiveMessage()
          actor ! MyReplicatedBehavior.Add("x1", probe.ref)
          actor ! MyReplicatedBehavior.Add("x2", probe.ref)
          intercepted.success(Done)

          probe.receiveMessages(2).foreach(_ shouldBe Done)
          persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id, DCA).persistenceId.id) shouldBe
          Seq("b1", "x1", "x2")
        }
    }

    "handle many ignored published events in the stash" in {
      val id = nextEntityId()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB)))
      val probe = createTestProbe[Any]()
      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set.empty[String])

      val when = Promise[Done]()
      actor ! MyReplicatedBehavior.AddWhen("first", when.future, probe.ref)
      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 1L, "b1")
      // enough duplicates to overflow the stack without the limit of recursive unstash, and fewer than stash-capacity
      (1 to 3000).foreach(_ => actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 1L, "b1"))
      actor ! MyReplicatedBehavior.Add("x1", probe.ref)
      actor ! MyReplicatedBehavior.Add("x2", probe.ref)
      when.success(Done)

      probe.receiveMessages(3).foreach(_ shouldBe Done)
      persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id, DCA).persistenceId.id) shouldBe
      Seq("first", "b1", "x1", "x2")
    }

    "handle stashed commands after a published event with a delayed interceptor that persists the event" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[Promise[Done]]()
      val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), modifyBehavior = _.withReplicatedEventInterceptor {
        (_, _, _, _) =>
          val intercepted = Promise[Done]()
          interceptProbe.ref ! intercepted
          intercepted.future
      }))

      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 1L, "b1")
      val intercepted = interceptProbe.receiveMessage()
      actor ! MyReplicatedBehavior.Add("x1", probe.ref)
      actor ! MyReplicatedBehavior.Add("x2", probe.ref)
      intercepted.success(Done)

      probe.receiveMessages(2).foreach(_ shouldBe Done)
      persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id, DCA).persistenceId.id) shouldBe
      Seq("b1", "x1", "x2")
    }

    "make event metadata available in the interceptor of published events" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[(String, Option[String])]()
      val actor = spawnWithMetadataInterceptor(id, { (event, meta) =>
        interceptProbe.ref ! (event -> meta)
        Future.successful(Done)
      })

      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 1L, "b1", metadata = originMetadata(DCB, 1L, "meta"))
      interceptProbe.expectMessage("b1" -> Some("meta"))
      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 2L, "b2", metadata = originMetadata(DCB, 2L))
      interceptProbe.expectMessage("b2" -> None)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("b1", "b2"))
    }

    "not leak metadata of an ignored event" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[(String, Option[String])]()
      val actor = spawnWithMetadataInterceptor(id, { (event, meta) =>
        interceptProbe.ref ! (event -> meta)
        Future.successful(Done)
      })

      val event = publishedEvent(id, DCB, 1L, "b1", metadata = originMetadata(DCB, 1L, "meta"))
      actor.asInstanceOf[ActorRef[Any]] ! event
      interceptProbe.expectMessage("b1" -> Some("meta"))
      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("b1"))

      // a duplicate is intercepted and then ignored
      actor.asInstanceOf[ActorRef[Any]] ! event
      interceptProbe.expectMessage("b1" -> Some("meta"))
      actor ! MyReplicatedBehavior.GetMetadata(probe.ref)
      probe.expectMessage(None)
      persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id, DCA).persistenceId.id) shouldBe Seq("b1")
    }

    "not leak metadata of an ignored event with a delayed interceptor" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[(String, Option[String], Promise[Done])]()
      val actor = spawnWithMetadataInterceptor(id, { (event, meta) =>
        val intercepted = Promise[Done]()
        interceptProbe.ref ! ((event, meta, intercepted))
        intercepted.future
      })

      val event = publishedEvent(id, DCB, 1L, "b1", metadata = originMetadata(DCB, 1L, "meta"))
      actor.asInstanceOf[ActorRef[Any]] ! event
      val (_, meta1, intercepted1) = interceptProbe.receiveMessage()
      meta1 shouldBe Some("meta")
      intercepted1.success(Done)
      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("b1"))

      // a duplicate is intercepted and then ignored, the command is stashed until then
      actor.asInstanceOf[ActorRef[Any]] ! event
      val (_, meta2, intercepted2) = interceptProbe.receiveMessage()
      meta2 shouldBe Some("meta")
      actor ! MyReplicatedBehavior.GetMetadata(probe.ref)
      intercepted2.success(Done)
      probe.expectMessage(None)
      persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id, DCA).persistenceId.id) shouldBe Seq("b1")
    }

    "not leak metadata to a signal handler while a delayed interceptor runs" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[(String, Option[String], Promise[Done])]()
      val signalProbe = createTestProbe[(Signal, Option[String])]()
      val watched = createTestProbe[Any]()
      val actor = spawnWithMetadataInterceptor(id, { (event, meta) =>
        val intercepted = Promise[Done]()
        interceptProbe.ref ! ((event, meta, intercepted))
        intercepted.future
      }, signalProbe = Some(signalProbe.ref), watch = Some(watched.ref))

      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 1L, "b1", metadata = originMetadata(DCB, 1L, "meta"))
      val (_, meta, intercepted) = interceptProbe.receiveMessage()
      meta shouldBe Some("meta")
      watched.stop()
      signalProbe.expectMessage(Terminated(watched.ref) -> None)
      intercepted.success(Done)

      actor ! MyReplicatedBehavior.Get(probe.ref)
      probe.expectMessage(Set("b1"))
    }

    "not leak metadata to PostStop when the interceptor throws" in {
      val id = nextEntityId()
      val interceptProbe = createTestProbe[(String, Option[String])]()
      val signalProbe = createTestProbe[(Signal, Option[String])]()
      val actor = spawnWithMetadataInterceptor(id, { (event, meta) =>
        interceptProbe.ref ! (event -> meta)
        throw TestException("interceptor failed")
      }, signalProbe = Some(signalProbe.ref))

      actor.asInstanceOf[ActorRef[Any]] ! publishedEvent(id, DCB, 1L, "b1", metadata = originMetadata(DCB, 1L, "meta"))
      interceptProbe.expectMessage("b1" -> Some("meta"))
      signalProbe.expectMessage(PostStop -> None)
      signalProbe.expectTerminated(actor)
    }

  }

}
