/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed.state.scaladsl

import java.util.concurrent.ConcurrentHashMap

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
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.Persistence
import akka.persistence.RecoveryPermitter
import akka.persistence.state.DurableStateStoreProvider
import akka.persistence.state.javadsl.{ DurableStateStore => JDurableStateStore }
import akka.persistence.state.scaladsl.DurableStateStore
import akka.persistence.state.scaladsl.DurableStateUpdateStore
import akka.persistence.state.scaladsl.GetObjectResult
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.state.RecoveryCompleted
import akka.persistence.typed.state.RecoveryFailed
import akka.persistence.typed.state.internal.DurableStateBehaviorImpl
import akka.persistence.typed.state.internal.InternalProtocol
import akka.testkit.{ TestProbe => ClassicTestProbe }

object DurableStateLateResultSpec {

  // the signal handler throws for it, which restarts the entity
  case object Fail extends Signal

  // The signal handler sends these to the probe for RecoveryCompleted, RecoveryFailed and PreRestart. A probe cannot
  // receive a signal.
  case object Recovered
  final case class RecoveryFailedWith(message: String)
  case object Restarting

  sealed trait StoreCall
  final case class GetCall(result: Promise[GetObjectResult[Any]]) extends StoreCall
  final case class UpsertCall(revision: Long, value: Any, result: Promise[Done]) extends StoreCall
  final case class DeleteCall(revision: Long, result: Promise[Done]) extends StoreCall

  object ProbeStore {
    private val probes = new ConcurrentHashMap[String, ActorRef[StoreCall]]()

    def register(persistenceId: PersistenceId, probe: ActorRef[StoreCall]): Unit =
      probes.put(persistenceId.id, probe)
  }

  // Sends each call to the probe that is registered for the persistence id. The test completes the promise of the call.
  final class ProbeStore extends DurableStateUpdateStore[Any] {
    private def call[T](persistenceId: String)(create: Promise[T] => StoreCall): Future[T] = {
      val result = Promise[T]()
      ProbeStore.probes.get(persistenceId) ! create(result)
      result.future
    }

    override def getObject(persistenceId: String): Future[GetObjectResult[Any]] =
      call(persistenceId)(GetCall(_))

    override def upsertObject(persistenceId: String, revision: Long, value: Any, tag: String): Future[Done] =
      call(persistenceId)(UpsertCall(revision, value, _))

    override def deleteObject(persistenceId: String, revision: Long): Future[Done] =
      call(persistenceId)(DeleteCall(revision, _))
  }

  final class ProbeStoreProvider extends DurableStateStoreProvider {
    override def scaladslDurableStateStore(): DurableStateStore[Any] = new ProbeStore

    // not used by the tests
    override def javadslDurableStateStore(): JDurableStateStore[AnyRef] = null
  }

  object Entity {
    sealed trait Command
    final case class Upsert(value: String, replyTo: ActorRef[String]) extends Command
    final case class Delete(replyTo: ActorRef[String]) extends Command
    final case class Get(replyTo: ActorRef[String]) extends Command

    def apply(persistenceId: PersistenceId, probe: ActorRef[Any]): Behavior[Command] =
      Behaviors
        .supervise(
          DurableStateBehavior[Command, String](
            persistenceId,
            "",
            (state, command) =>
              command match {
                case Upsert(value, replyTo) => Effect.persist(value).thenRun(_ => replyTo ! value)
                case Delete(replyTo)        => Effect.delete[String]().thenRun(_ => replyTo ! "deleted")
                case Get(replyTo) =>
                  replyTo ! state
                  Effect.none
              })
            .receiveSignal {
              case (_, Fail)                    => throw TestException("fail")
              case (_, RecoveryCompleted)       => probe ! Recovered
              case (_, RecoveryFailed(failure)) => probe ! RecoveryFailedWith(failure.getMessage)
              case (_, PreRestart)              => probe ! Restarting
            }
            // a failed write or read restarts the entity
            .onPersistFailure(SupervisorStrategy
              .restartWithBackoff(minBackoff = 10.millis, maxBackoff = 10.millis, randomFactor = 0.0)))
        .onFailure[TestException](SupervisorStrategy.restart)
  }

  def config: Config =
    ConfigFactory.parseString(s"""
      akka.persistence.state.plugin = "probe-store"
      probe-store.class = "${classOf[ProbeStoreProvider].getName}"
      """)
}

abstract class AbstractDurableStateLateResultSpec(config: Config)
    extends ScalaTestWithActorTestKit(config.withFallback(DurableStateLateResultSpec.config))
    with AnyWordSpecLike
    with LogCapturing {

  import DurableStateLateResultSpec._

  private var idCounter = 0

  protected def send(actor: ActorRef[_], msg: Any): Unit =
    actor.asInstanceOf[ActorRef[Any]] ! msg

  // Spawns the entity. The store sends the calls of the entity to the storeProbe.
  protected def spawnEntity(
      probe: TestProbe[Any],
      storeProbe: TestProbe[StoreCall]): (ActorRef[Entity.Command], PersistenceId) = {
    idCounter += 1
    val pid = PersistenceId.ofUniqueId(s"${getClass.getSimpleName}-$idCounter")
    ProbeStore.register(pid, storeProbe.ref)
    (spawn(Entity(pid, probe.ref)), pid)
  }

  protected def recover(
      storeProbe: TestProbe[StoreCall],
      probe: TestProbe[Any],
      result: GetObjectResult[Any] = GetObjectResult(None, 0L)): Unit = {
    storeProbe.expectMessageType[GetCall].result.success(result)
    probe.expectMessage(Recovered)
  }

  // The entity replies to GetPersistenceId in every state. The reply comes after the messages that the entity has
  // sent to the probe before.
  protected def barrier(actor: ActorRef[_], persistenceId: PersistenceId, probe: TestProbe[Any]): Unit = {
    send(actor, DurableStateBehaviorImpl.GetPersistenceId(probe.ref))
    probe.expectMessage(persistenceId)
  }
}

class DurableStateLateResultSpec extends AbstractDurableStateLateResultSpec(ConfigFactory.empty) {

  import DurableStateLateResultSpec._
  import Entity._

  // the command, its call of the store, and its reply
  private val writes: Seq[(String, ActorRef[String] => Command, PartialFunction[StoreCall, Promise[Done]], String)] =
    Seq(("upsert", Upsert("value", _), { case UpsertCall(_, _, result) => result }, "value"), ("delete", Delete(_), {
      case DeleteCall(_, result)                                       => result
    }, "deleted"))

  private def expectWrite(
      storeProbe: TestProbe[StoreCall],
      call: PartialFunction[StoreCall, Promise[Done]]): Promise[Done] = {
    val received = storeProbe.receiveMessage()
    call.applyOrElse(received, (other: StoreCall) => fail(s"Unexpected store call $other"))
  }

  // A read that has not completed fails the recovery. The test sends the message of the recovery timer, so that the
  // recovery timer of the next incarnation does not run out while the test runs.
  private def recoveryTimeout(actor: ActorRef[_], probe: TestProbe[Any]): Unit = {
    send(actor, InternalProtocol.RecoveryTimeout)
    probe.expectMessageType[RecoveryFailedWith]
    probe.expectMessage(Restarting)
  }

  "A durable state entity" must {

    for {
      (oldKind, oldCommand, oldCall, _) <- writes
      (newKind, newCommand, newCall, newReply) <- writes
    } {
      s"ignore the result of a write from before a restart, $oldKind then $newKind, with success" in {
        val probe = createTestProbe[Any]()
        val storeProbe = createTestProbe[StoreCall]()
        val (actor, pid) = spawnEntity(probe, storeProbe)
        recover(storeProbe, probe)

        actor ! oldCommand(probe.ref)
        val oldWrite = expectWrite(storeProbe, oldCall)
        send(actor, Fail)
        probe.expectMessage(Restarting)
        recover(storeProbe, probe)

        actor ! newCommand(probe.ref)
        val newWrite = expectWrite(storeProbe, newCall)
        oldWrite.success(Done)
        // no reply
        barrier(actor, pid, probe)

        // the failure of the own write restarts the entity
        newWrite.failure(TestException("own write failed"))
        probe.expectMessage(Restarting)
        recover(storeProbe, probe)
      }

      s"ignore the result of a write from before a restart, $oldKind then $newKind, with failure" in {
        val probe = createTestProbe[Any]()
        val storeProbe = createTestProbe[StoreCall]()
        val (actor, pid) = spawnEntity(probe, storeProbe)
        recover(storeProbe, probe)

        actor ! oldCommand(probe.ref)
        val oldWrite = expectWrite(storeProbe, oldCall)
        send(actor, Fail)
        probe.expectMessage(Restarting)
        recover(storeProbe, probe)

        actor ! newCommand(probe.ref)
        val newWrite = expectWrite(storeProbe, newCall)
        oldWrite.failure(TestException("old write failed"))
        // no restart
        barrier(actor, pid, probe)

        newWrite.success(Done)
        probe.expectMessage(newReply)
      }
    }

    "ignore the failure of a read from before a restart" in {
      val probe = createTestProbe[Any]()
      val storeProbe = createTestProbe[StoreCall]()
      val (actor, pid) = spawnEntity(probe, storeProbe)

      val oldRead = storeProbe.expectMessageType[GetCall].result
      recoveryTimeout(actor, probe)
      val newRead = storeProbe.expectMessageType[GetCall].result

      oldRead.failure(TestException("old read failed"))
      // no recovery failure
      barrier(actor, pid, probe)

      newRead.success(GetObjectResult(None, 0L))
      probe.expectMessage(Recovered)
    }

    "ignore the result of a read from before a restart" in {
      val probe = createTestProbe[Any]()
      val storeProbe = createTestProbe[StoreCall]()
      val (actor, pid) = spawnEntity(probe, storeProbe)

      val oldRead = storeProbe.expectMessageType[GetCall].result
      recoveryTimeout(actor, probe)
      recover(storeProbe, probe)

      actor ! Upsert("stored", probe.ref)
      storeProbe.expectMessageType[UpsertCall].result.success(Done)
      probe.expectMessage("stored")
      send(actor, Fail)
      probe.expectMessage(Restarting)
      val newRead = storeProbe.expectMessageType[GetCall].result

      // the state from before the write
      oldRead.success(GetObjectResult(None, 0L))
      // not recovered
      barrier(actor, pid, probe)

      newRead.success(GetObjectResult(Some("stored"), 1L))
      probe.expectMessage(Recovered)
      actor ! Get(probe.ref)
      probe.expectMessage("stored")
    }
  }
}

class DurableStateLateResultPermitSpec
    extends AbstractDurableStateLateResultSpec(ConfigFactory.parseString("""
      akka.persistence.max-concurrent-recoveries = 1
      """)) {

  import DurableStateLateResultSpec._
  import Entity._

  private val recoveryPermitter = Persistence(system).recoveryPermitter

  "A durable state entity" must {

    "ignore a result while waiting for the recovery permit" in {
      val probe = createTestProbe[Any]()
      val storeProbe = createTestProbe[StoreCall]()
      val (actor, pid) = spawnEntity(probe, storeProbe)
      recover(storeProbe, probe)

      actor ! Upsert("old", probe.ref)
      val oldWrite = storeProbe.expectMessageType[UpsertCall].result

      // hold the only permit, so that the restarted entity waits for it
      val permitHolder = ClassicTestProbe()(system.toClassic)
      recoveryPermitter.tell(RecoveryPermitter.RequestRecoveryPermit, permitHolder.ref)
      permitHolder.expectMsg(RecoveryPermitter.RecoveryPermitGranted)

      send(actor, Fail)
      probe.expectMessage(Restarting)
      barrier(actor, pid, probe)

      oldWrite.success(Done)
      actor ! Get(probe.ref)
      recoveryPermitter.tell(RecoveryPermitter.ReturnRecoveryPermit, permitHolder.ref)

      recover(storeProbe, probe, GetObjectResult(Some("old"), 1L))
      probe.expectMessage("old")
    }
  }
}
