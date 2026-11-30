/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed

import scala.concurrent.Future
import scala.concurrent.Promise

import org.scalatest.wordspec.AnyWordSpecLike

import akka.Done
import akka.actor.testkit.typed.TestException
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.LoggingTestKit
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.TestProbe
import akka.actor.typed.ActorRef
import akka.actor.typed.SupervisorStrategy
import akka.actor.typed.internal.PoisonPill
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.testkit.PersistenceTestKitPlugin
import akka.persistence.testkit.scaladsl.PersistenceTestKit
import akka.persistence.typed.ReplicatedEventPublishingSpec.EntityType
import akka.persistence.typed.ReplicatedEventPublishingSpec.MyReplicatedBehavior
import akka.persistence.typed.ReplicatedEventPublishingSpec.MyReplicatedBehavior.Add
import akka.persistence.typed.ReplicatedEventPublishingSpec.MyReplicatedBehavior.AddWhen
import akka.persistence.typed.ReplicatedEventPublishingSpec.MyReplicatedBehavior.Get
import akka.persistence.typed.internal.EventSourcedBehaviorImpl
import akka.persistence.typed.internal.InternalProtocol.ReplicatedEventEnvelope
import akka.persistence.typed.internal.PublishedEventImpl
import akka.persistence.typed.internal.ReplicatedEvent
import akka.persistence.typed.internal.ReplicatedEventAck
import akka.persistence.typed.internal.ReplicatedPublishedEventMetaData
import akka.persistence.typed.internal.VersionVector
import akka.persistence.typed.scaladsl.EventSourcedBehavior

class ReplicatedEventStopSpec
    extends ScalaTestWithActorTestKit(PersistenceTestKitPlugin.config)
    with AnyWordSpecLike
    with LogCapturing {

  private val DCA = ReplicaId("DC-A")
  private val DCB = ReplicaId("DC-B")

  private var idCounter = 0
  private def nextEntityId(): String = {
    idCounter += 1
    s"stop-$idCounter"
  }

  private val persistenceTestKit = PersistenceTestKit(system)

  private def persisted(id: String): Seq[Any] =
    persistenceTestKit.persistedInStorage(ReplicationId(EntityType, id, DCA).persistenceId.id)

  private val ackProbe = createTestProbe[ReplicatedEventAck.type]()

  private def streamEvent(origin: ReplicaId, seqNr: Long, event: String): ReplicatedEventEnvelope[String] =
    ReplicatedEventEnvelope(ReplicatedEvent(event, None, origin, seqNr, VersionVector(origin.id, seqNr)), ackProbe.ref)

  // without reply address, as from a lossy transport
  private def publishedEvent(
      id: String,
      origin: ReplicaId,
      seqNr: Long,
      event: String,
      entityType: String = EntityType,
      withMetadata: Boolean = true): PublishedEventImpl =
    PublishedEventImpl(
      ReplicationId(entityType, id, origin).persistenceId,
      seqNr,
      event,
      System.currentTimeMillis(),
      if (withMetadata) Some(new ReplicatedPublishedEventMetaData(origin, VersionVector(origin.id, seqNr), None))
      else None,
      None)

  private def send(actor: ActorRef[MyReplicatedBehavior.Command], msg: Any): Unit =
    actor.asInstanceOf[ActorRef[Any]] ! msg

  private type ModifyBehavior =
    EventSourcedBehavior[MyReplicatedBehavior.Command, String, Set[String]] => EventSourcedBehavior[
      MyReplicatedBehavior.Command,
      String,
      Set[String]]

  // the interceptor sends the future that it returns to the probe, and the test completes it
  private def delayedInterceptor(interceptProbe: TestProbe[Promise[Done]]): ModifyBehavior =
    _.withReplicatedEventInterceptor { (_, _, _, _) =>
      val intercepted = Promise[Done]()
      interceptProbe.ref ! intercepted
      intercepted.future
    }

  // Receives the future of an interceptor call when the actor waits for it. The reply to GetVersion comes after the
  // actor has handled the event that called the interceptor. Without it, the test can complete the future before the
  // actor looks at it, and then the actor does not wait.
  private def receiveInterceptorCall(
      actor: ActorRef[MyReplicatedBehavior.Command],
      interceptProbe: TestProbe[Promise[Done]]): Promise[Done] = {
    val intercepted = interceptProbe.receiveMessage()
    val versionProbe = createTestProbe[VersionVector]()
    send(actor, EventSourcedBehaviorImpl.GetVersion(versionProbe.ref))
    versionProbe.receiveMessage()
    intercepted
  }

  // events that call the interceptor and are persisted
  private val interceptedEvents: Seq[(String, String => Any)] = Seq(
    "an event from the replication stream" -> (_ => streamEvent(DCB, 1L, "b1")),
    "a published event" -> (id => publishedEvent(id, DCB, 1L, "b1")))

  // published events that call the interceptor and are ignored when it has completed,
  // after b1 from DCB has been persisted
  private val interceptedIgnoredEvents: Seq[(String, String => Any)] = Seq(
    "a duplicate" -> (id => publishedEvent(id, DCB, 1L, "b1-again")),
    "an event of the own replica" -> (id => publishedEvent(id, DCA, 1L, "a1")),
    "a gap" -> (id => publishedEvent(id, DCB, 3L, "b3")),
    "the wrong actor" -> (id => publishedEvent(id, DCB, 2L, "b2", entityType = "OtherType")))

  // messages that are ignored without an interceptor, after b1 from DCB has been persisted
  private val ignoredMessages: Seq[(String, (String, ActorRef[Any]) => Any)] = Seq(
    "a duplicate from the replication stream" -> ((_, _) => streamEvent(DCB, 1L, "b1-again")),
    "an event of the own replica from the replication stream" -> ((_, _) => streamEvent(DCA, 1L, "a1")),
    "a published duplicate" -> ((id, _) => publishedEvent(id, DCB, 1L, "b1-again")),
    "a published event of the own replica" -> ((id, _) => publishedEvent(id, DCA, 1L, "a1")),
    "a published event with a gap" -> ((id, _) => publishedEvent(id, DCB, 3L, "b3")),
    "a published event for the wrong actor" -> ((id, _) => publishedEvent(id, DCB, 2L, "b2", entityType = "OtherType")),
    "a published event without metadata" -> ((id, _) => publishedEvent(id, DCB, 2L, "b2", withMetadata = false)),
    "GetState" -> ((_, replyTo) => EventSourcedBehaviorImpl.GetState[Set[String]](replyTo)))

  // spawns the entity and persists b1 from DCB
  private def spawnWithB1(id: String, modifyBehavior: ModifyBehavior)(
      completeInterceptor: () => Unit): ActorRef[MyReplicatedBehavior.Command] = {
    val probe = createTestProbe[Set[String]]()
    val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), modifyBehavior))
    send(actor, publishedEvent(id, DCB, 1L, "b1"))
    completeInterceptor()
    actor ! Get(probe.ref)
    probe.expectMessage(Set("b1"))
    actor
  }

  "A Replicated Event Sourced actor" must {

    interceptedEvents.foreach {
      case (kind, event) =>
        s"stop on PoisonPill that is received while an interceptor runs, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val interceptProbe = createTestProbe[Promise[Done]]()
          val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), delayedInterceptor(interceptProbe)))

          send(actor, event(id))
          val intercepted = receiveInterceptorCall(actor, interceptProbe)
          actor.toClassic ! PoisonPill
          intercepted.success(Done)

          probe.expectTerminated(actor)
          persisted(id) shouldBe Seq("b1")
        }

        s"stop on PoisonPill that is received while an interceptor runs, with commands around it, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val interceptProbe = createTestProbe[Promise[Done]]()
          val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), delayedInterceptor(interceptProbe)))

          send(actor, event(id))
          val intercepted = receiveInterceptorCall(actor, interceptProbe)
          actor ! Add("x1", probe.ref)
          actor.toClassic ! PoisonPill
          // dropped, because it is received after the PoisonPill
          actor ! Add("x2", probe.ref)
          intercepted.success(Done)

          probe.expectMessage(Done)
          probe.expectTerminated(actor)
          persisted(id) shouldBe Seq("b1", "x1")
        }
    }

    // an event from the replication stream that is ignored does not call the interceptor
    interceptedIgnoredEvents.foreach {
      case (reason, ignoredEvent) =>
        s"stop on PoisonPill that is received while an interceptor runs, when the event is ignored, for $reason" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val interceptProbe = createTestProbe[Promise[Done]]()
          val actor = spawnWithB1(id, delayedInterceptor(interceptProbe)) { () =>
            interceptProbe.receiveMessage().success(Done)
          }

          send(actor, ignoredEvent(id))
          val intercepted = receiveInterceptorCall(actor, interceptProbe)
          actor.toClassic ! PoisonPill
          intercepted.success(Done)

          probe.expectTerminated(actor)
          persisted(id) shouldBe Seq("b1")
        }
    }

    ignoredMessages.foreach {
      case (reason, ignoredMessage) =>
        s"stop on PoisonPill when the last stashed message is ignored, for $reason" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val replyProbe = createTestProbe[Any]()
          val actor = spawnWithB1(id, identity)(() => ())

          val when = Promise[Done]()
          actor ! AddWhen("first", when.future, probe.ref)
          actor ! Add("x1", probe.ref)
          send(actor, ignoredMessage(id, replyProbe.ref))
          actor.toClassic ! PoisonPill
          when.success(Done)

          probe.receiveMessages(2).foreach(_ shouldBe Done)
          probe.expectTerminated(actor)
          persisted(id) shouldBe Seq("b1", "first", "x1")
        }
    }

    "stop on PoisonPill when a command is stashed after an ignored message" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val actor = spawnWithB1(id, identity)(() => ())

      val when = Promise[Done]()
      actor ! AddWhen("first", when.future, probe.ref)
      actor ! Add("x1", probe.ref)
      send(actor, publishedEvent(id, DCB, 1L, "b1-again"))
      actor ! Add("x2", probe.ref)
      actor.toClassic ! PoisonPill
      when.success(Done)

      probe.receiveMessages(3).foreach(_ shouldBe Done)
      probe.expectTerminated(actor)
      persisted(id) shouldBe Seq("b1", "first", "x1", "x2")
    }

    "stop on PoisonPill after many ignored events" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val actor = spawnWithB1(id, identity)(() => ())

      val when = Promise[Done]()
      actor ! AddWhen("first", when.future, probe.ref)
      actor ! Add("x1", probe.ref)
      // more than the limit of recursive unstash
      (1 to 200).foreach(_ => send(actor, publishedEvent(id, DCB, 1L, "b1-again")))
      actor.toClassic ! PoisonPill
      when.success(Done)

      probe.receiveMessages(2).foreach(_ shouldBe Done)
      probe.expectTerminated(actor)
      persisted(id) shouldBe Seq("b1", "first", "x1")
    }

    interceptedEvents.foreach {
      case (kind, event) =>
        s"fail the entity when the interceptor returns a failed future, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val actor = spawn(
            MyReplicatedBehavior(
              id,
              DCA,
              Set(DCA, DCB),
              _.withReplicatedEventInterceptor((_, _, _, _) => Future.failed(TestException("failed future")))))

          LoggingTestKit.error[TestException].withMessageContains("failed future").expect {
            send(actor, event(id))
          }
          probe.expectTerminated(actor)
          persisted(id) shouldBe empty
        }

        s"fail the entity when the future of the interceptor fails later, for $kind" in {
          val id = nextEntityId()
          val probe = createTestProbe[Any]()
          val interceptProbe = createTestProbe[Promise[Done]]()
          val actor = spawn(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), delayedInterceptor(interceptProbe)))

          send(actor, event(id))
          val intercepted = receiveInterceptorCall(actor, interceptProbe)
          LoggingTestKit.error[TestException].withMessageContains("failed later").expect {
            intercepted.failure(TestException("failed later"))
          }
          probe.expectTerminated(actor)
          persisted(id) shouldBe empty
        }
    }

    "handle the event again after a restart" in {
      val id = nextEntityId()
      val probe = createTestProbe[Any]()
      val interceptProbe = createTestProbe[Promise[Done]]()
      val actor = spawn(
        Behaviors
          .supervise(MyReplicatedBehavior(id, DCA, Set(DCA, DCB), delayedInterceptor(interceptProbe)))
          .onFailure[TestException](SupervisorStrategy.restart))

      send(actor, publishedEvent(id, DCB, 1L, "b1"))
      val intercepted1 = receiveInterceptorCall(actor, interceptProbe)
      LoggingTestKit.error[TestException].withMessageContains("failed future").expect {
        intercepted1.failure(TestException("failed future"))
      }

      send(actor, publishedEvent(id, DCB, 1L, "b1"))
      interceptProbe.receiveMessage().success(Done)
      actor ! Add("x1", probe.ref)

      probe.expectMessage(Done)
      persisted(id) shouldBe Seq("b1", "x1")
    }
  }

}
