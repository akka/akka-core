/*
 * Copyright (C) 2017-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence

import scala.concurrent.duration._
import scala.util.control.NoStackTrace

import com.typesafe.config.ConfigFactory

import akka.actor._
import akka.persistence.telemetry.EmptyRecoveryPermitterInstrumentation
import akka.testkit.{ EventFilter, ImplicitSender, TestEvent }
import akka.testkit.TestActors
import akka.testkit.TestProbe

object RecoveryPermitterSpec {

  class TestExc extends RuntimeException("simulated exc") with NoStackTrace

  def testProps(name: String, probe: ActorRef, throwFromRecoveryCompleted: Boolean = false): Props =
    Props(new TestPersistentActor(name, probe, throwFromRecoveryCompleted))

  class TestPersistentActor(name: String, probe: ActorRef, throwFromRecoveryCompleted: Boolean)
      extends PersistentActor {

    override def persistenceId = name

    override def postStop(): Unit = {
      probe ! "postStop"
    }

    override def receiveRecover: Receive = {
      case RecoveryCompleted =>
        probe ! RecoveryCompleted
        if (throwFromRecoveryCompleted)
          throw new TestExc
    }
    override def receiveCommand: Receive = {
      case "stop" =>
        context.stop(self)
    }
  }

  final case class PermitterStatus(permitter: ActorRef, maxPermits: Int, usedPermits: Int, pendingActors: Int)

  class TestInstrumentation(system: ActorSystem) extends EmptyRecoveryPermitterInstrumentation(system) {
    override def recoveryPermitterStatus(
        recoveryPermitter: ActorRef,
        maxPermits: Int,
        usedPermits: Int,
        pendingActors: Int): Unit =
      system.eventStream.publish(PermitterStatus(recoveryPermitter, maxPermits, usedPermits, pendingActors))
  }

}

class RecoveryPermitterSpec
    extends PersistenceSpec(ConfigFactory.parseString("""
    akka.persistence.max-concurrent-recoveries = 3
    akka.persistence.telemetry.recovery-permitter.instrumentations = [
      "akka.persistence.RecoveryPermitterSpec$TestInstrumentation"
    ]
    akka.persistence.journal.plugin = "akka.persistence.journal.inmem"
    akka.actor.warn-about-java-serializer-usage = off
    small-stash-mailbox {
      mailbox-type = "akka.dispatch.UnboundedDequeBasedMailbox"
      stash-capacity = 2
    }
  """))
    with ImplicitSender {
  import RecoveryPermitter._
  import RecoveryPermitterSpec._

  system.eventStream.publish(TestEvent.Mute(EventFilter[TestExc]()))

  val permitter = Persistence(system).recoveryPermitter
  val p1 = TestProbe()
  val p2 = TestProbe()
  val p3 = TestProbe()
  val p4 = TestProbe()
  val p5 = TestProbe()

  def requestPermit(p: TestProbe): Unit = {
    permitter.tell(RequestRecoveryPermit, p.ref)
    p.expectMsg(RecoveryPermitGranted)
  }

  // a permitter with 3 permits that no other test uses
  def newPermitter(): ActorRef = system.actorOf(RecoveryPermitter.props(3))

  def requestPermit(permitter: ActorRef, p: TestProbe): Unit = {
    permitter.tell(RequestRecoveryPermit, p.ref)
    p.expectMsg(RecoveryPermitGranted)
  }

  def returnPermit(permitter: ActorRef, p: TestProbe): Unit =
    permitter.tell(ReturnRecoveryPermit, p.ref)

  // Takes the free permits, checks that one more request waits, and returns them all.
  def expectFreePermits(permitter: ActorRef, n: Int): Unit = {
    val holders = (1 to n).map(_ => TestProbe())
    holders.foreach(requestPermit(permitter, _))
    val waiting = TestProbe()
    permitter.tell(RequestRecoveryPermit, waiting.ref)
    waiting.expectNoMessage(100.millis)
    returnPermit(permitter, holders.head)
    waiting.expectMsg(RecoveryPermitGranted)
    (holders.tail :+ waiting).foreach(returnPermit(permitter, _))
  }

  "RecoveryPermitter" must {
    "grant permits up to the limit" in {
      requestPermit(p1)
      requestPermit(p2)
      requestPermit(p3)

      permitter.tell(RequestRecoveryPermit, p4.ref)
      permitter.tell(RequestRecoveryPermit, p5.ref)
      p4.expectNoMessage(100.millis)
      p5.expectNoMessage(10.millis)

      permitter.tell(ReturnRecoveryPermit, p2.ref)
      p4.expectMsg(RecoveryPermitGranted)
      p5.expectNoMessage(100.millis)

      permitter.tell(ReturnRecoveryPermit, p1.ref)
      p5.expectMsg(RecoveryPermitGranted)

      permitter.tell(ReturnRecoveryPermit, p3.ref)
      permitter.tell(ReturnRecoveryPermit, p4.ref)
      permitter.tell(ReturnRecoveryPermit, p5.ref)
    }

    "grant recovery when all permits not used" in {
      requestPermit(p1)

      system.actorOf(testProps("p2", p2.ref))
      p2.expectMsg(RecoveryCompleted)
      permitter.tell(ReturnRecoveryPermit, p1.ref)
    }

    "delay recovery when all permits used" in {
      requestPermit(p1)
      requestPermit(p2)
      requestPermit(p3)

      val persistentActor = system.actorOf(testProps("p4", p4.ref))
      p4.watch(persistentActor)
      persistentActor ! "stop"
      p4.expectNoMessage(200.millis)

      permitter.tell(ReturnRecoveryPermit, p3.ref)
      p4.expectMsg(RecoveryCompleted)
      p4.expectMsg("postStop")
      p4.expectTerminated(persistentActor)

      permitter.tell(ReturnRecoveryPermit, p1.ref)
      permitter.tell(ReturnRecoveryPermit, p2.ref)
    }

    "return permit when actor is pre-maturely terminated before holding permit" in {
      requestPermit(p1)
      requestPermit(p2)
      requestPermit(p3)

      val persistentActor = system.actorOf(testProps("p4", p4.ref))
      p4.expectNoMessage(100.millis)

      permitter.tell(RequestRecoveryPermit, p5.ref)
      p5.expectNoMessage(100.millis)

      // PoisonPill is not stashed
      persistentActor ! PoisonPill
      p4.expectMsg("postStop")

      // persistentActor didn't hold a permit so still
      p5.expectNoMessage(100.millis)

      permitter.tell(ReturnRecoveryPermit, p1.ref)
      p5.expectMsg(RecoveryPermitGranted)

      permitter.tell(ReturnRecoveryPermit, p2.ref)
      permitter.tell(ReturnRecoveryPermit, p3.ref)
      permitter.tell(ReturnRecoveryPermit, p5.ref)
    }

    "return permit when actor is pre-maturely terminated when holding permit" in {
      val actor = system.actorOf(TestActors.forwardActorProps(p1.ref))
      permitter.tell(RequestRecoveryPermit, actor)
      p1.expectMsg(RecoveryPermitGranted)

      requestPermit(p2)
      requestPermit(p3)

      permitter.tell(RequestRecoveryPermit, p4.ref)
      p4.expectNoMessage(100.millis)

      actor ! PoisonPill
      p4.expectMsg(RecoveryPermitGranted)

      permitter.tell(ReturnRecoveryPermit, p2.ref)
      permitter.tell(ReturnRecoveryPermit, p3.ref)
      permitter.tell(ReturnRecoveryPermit, p4.ref)
    }

    "return permit when actor throws from RecoveryCompleted" in {
      requestPermit(p1)
      requestPermit(p2)

      val persistentActor = system.actorOf(testProps("p3", p3.ref, throwFromRecoveryCompleted = true))
      p3.expectMsg(RecoveryCompleted)
      p3.expectMsg("postStop")
      // it's restarting
      (1 to 5).foreach { _ =>
        p3.expectMsg(RecoveryCompleted)
        p3.expectMsg("postStop")
      }
      // stop it
      val stopProbe = TestProbe()
      stopProbe.watch(persistentActor)
      system.stop(persistentActor)
      stopProbe.expectTerminated(persistentActor)

      requestPermit(p4)

      permitter.tell(ReturnRecoveryPermit, p1.ref)
      permitter.tell(ReturnRecoveryPermit, p2.ref)
      permitter.tell(ReturnRecoveryPermit, p4.ref)
    }

    "not take a second permit for a persistent actor that is restarted while it waits" in {
      val holders = (1 to 3).map(_ => TestProbe())
      holders.foreach(h => requestPermit(h))
      val probe = TestProbe()

      val persistentActor =
        system.actorOf(testProps("restarted-while-waiting", probe.ref).withMailbox("small-stash-mailbox"))
      // the third command overflows the stash, and the restarted actor requests a permit again
      EventFilter[StashOverflowException](occurrences = 1).intercept {
        (1 to 3).foreach(n => persistentActor ! s"cmd-$n")
      }
      probe.expectMsg("postStop")

      holders.foreach(h => permitter.tell(ReturnRecoveryPermit, h.ref))
      probe.expectMsg(RecoveryCompleted)
      // while the persistent actor is running
      expectFreePermits(permitter, 3)

      persistentActor ! "stop"
      probe.expectMsg("postStop")
    }

    "not take a second permit for an actor that requests again, while permits are free" in {
      val permitter = newPermitter()
      val p1 = TestProbe()
      requestPermit(permitter, p1)
      requestPermit(permitter, p1)
      returnPermit(permitter, p1)

      expectFreePermits(permitter, 3)
    }

    "not take a second permit for an actor that requests again, when all permits are used" in {
      val permitter = newPermitter()
      val p1, p2, p3, p4 = TestProbe()
      requestPermit(permitter, p1)
      requestPermit(permitter, p2)
      requestPermit(permitter, p3)
      permitter.tell(RequestRecoveryPermit, p4.ref)
      p4.expectNoMessage(100.millis)

      // granted at once, because it already holds a permit
      requestPermit(permitter, p1)
      p4.expectNoMessage(100.millis)

      returnPermit(permitter, p1)
      p4.expectMsg(RecoveryPermitGranted)

      returnPermit(permitter, p2)
      returnPermit(permitter, p3)
      returnPermit(permitter, p4)
      expectFreePermits(permitter, 3)
    }

    "keep the place of an actor that requests again while it waits" in {
      val permitter = newPermitter()
      val p1, p2, p3, p4, p5 = TestProbe()
      requestPermit(permitter, p1)
      requestPermit(permitter, p2)
      requestPermit(permitter, p3)
      permitter.tell(RequestRecoveryPermit, p4.ref)
      permitter.tell(RequestRecoveryPermit, p5.ref)
      permitter.tell(RequestRecoveryPermit, p4.ref)
      p4.expectNoMessage(100.millis)
      p5.expectNoMessage(10.millis)

      returnPermit(permitter, p1)
      p4.expectMsg(RecoveryPermitGranted)
      p5.expectNoMessage(100.millis)

      returnPermit(permitter, p2)
      p5.expectMsg(RecoveryPermitGranted)

      returnPermit(permitter, p3)
      returnPermit(permitter, p4)
      returnPermit(permitter, p5)
      expectFreePermits(permitter, 3)
      p4.expectNoMessage(100.millis)
    }

    "return the permit of an actor that requested again and then terminated, while it holds one" in {
      val permitter = newPermitter()
      val p1, p2, p3, p4 = TestProbe()
      val actor = system.actorOf(TestActors.forwardActorProps(p1.ref))
      permitter.tell(RequestRecoveryPermit, actor)
      p1.expectMsg(RecoveryPermitGranted)
      requestPermit(permitter, p2)
      requestPermit(permitter, p3)
      permitter.tell(RequestRecoveryPermit, p4.ref)
      p4.expectNoMessage(100.millis)

      permitter.tell(RequestRecoveryPermit, actor)
      actor ! PoisonPill
      p4.expectMsg(RecoveryPermitGranted)

      returnPermit(permitter, p2)
      returnPermit(permitter, p3)
      returnPermit(permitter, p4)
      expectFreePermits(permitter, 3)
    }

    "return the permit of an actor that requested again and then terminated, while it waits" in {
      val permitter = newPermitter()
      val p1, p2, p3, p4 = TestProbe()
      requestPermit(permitter, p1)
      requestPermit(permitter, p2)
      requestPermit(permitter, p3)
      val actor = system.actorOf(TestActors.forwardActorProps(p4.ref))
      permitter.tell(RequestRecoveryPermit, actor)
      permitter.tell(RequestRecoveryPermit, actor)
      p4.expectNoMessage(100.millis)

      val probe = TestProbe()
      probe.watch(actor)
      actor ! PoisonPill
      probe.expectTerminated(actor)

      returnPermit(permitter, p1)
      returnPermit(permitter, p2)
      returnPermit(permitter, p3)
      expectFreePermits(permitter, 3)
    }

    "remove an actor that returns while it waits" in {
      val permitter = newPermitter()
      val p1, p2, p3, p4 = TestProbe()
      requestPermit(permitter, p1)
      requestPermit(permitter, p2)
      requestPermit(permitter, p3)
      permitter.tell(RequestRecoveryPermit, p4.ref)
      p4.expectNoMessage(100.millis)

      returnPermit(permitter, p4)
      returnPermit(permitter, p1)
      p4.expectNoMessage(100.millis)

      returnPermit(permitter, p2)
      returnPermit(permitter, p3)
      expectFreePermits(permitter, 3)
    }

    "ignore a return from an actor without a permit" in {
      val permitter = newPermitter()
      val p1, p2, p3, p4, p5 = TestProbe()
      requestPermit(permitter, p1)
      requestPermit(permitter, p2)
      requestPermit(permitter, p3)

      returnPermit(permitter, p4)
      permitter.tell(RequestRecoveryPermit, p5.ref)
      p5.expectNoMessage(100.millis)

      returnPermit(permitter, p1)
      p5.expectMsg(RecoveryPermitGranted)

      returnPermit(permitter, p2)
      returnPermit(permitter, p3)
      returnPermit(permitter, p5)
      expectFreePermits(permitter, 3)
    }

    "report status when actors start and stop waiting" in {
      val permitter = newPermitter()
      val statusProbe = TestProbe()
      statusProbe.ignoreMsg { case status: PermitterStatus => status.permitter != permitter }
      system.eventStream.subscribe(statusProbe.ref, classOf[PermitterStatus])
      def expectStatus(usedPermits: Int, pendingActors: Int): Unit =
        statusProbe.expectMsg(PermitterStatus(permitter, 3, usedPermits, pendingActors))

      val p1, p2, p3, p4, p5 = TestProbe()
      requestPermit(permitter, p1)
      expectStatus(usedPermits = 1, pendingActors = 0)
      requestPermit(permitter, p2)
      expectStatus(usedPermits = 2, pendingActors = 0)
      requestPermit(permitter, p3)
      expectStatus(usedPermits = 3, pendingActors = 0)

      permitter.tell(RequestRecoveryPermit, p4.ref)
      expectStatus(usedPermits = 3, pendingActors = 1)
      val actor = system.actorOf(TestActors.forwardActorProps(p5.ref))
      permitter.tell(RequestRecoveryPermit, actor)
      expectStatus(usedPermits = 3, pendingActors = 2)

      actor ! PoisonPill
      expectStatus(usedPermits = 3, pendingActors = 1)

      returnPermit(permitter, p1)
      p4.expectMsg(RecoveryPermitGranted)
      expectStatus(usedPermits = 3, pendingActors = 0)
    }
  }

}
