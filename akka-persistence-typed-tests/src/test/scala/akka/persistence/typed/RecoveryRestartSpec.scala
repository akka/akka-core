/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration._

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.BeforeAndAfterEach
import org.scalatest.wordspec.AnyWordSpecLike

import akka.Done
import akka.actor.DeadLetter
import akka.actor.ExtendedActorSystem
import akka.actor.UnhandledMessage
import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.testkit.typed.scaladsl.FishingOutcomes
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ManualTime
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.TestProbe
import akka.actor.typed.ActorRef
import akka.actor.typed.Behavior
import akka.actor.typed.DeathPactException
import akka.actor.typed.SupervisorStrategy
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.Persistence
import akka.persistence.RecoveryPermitter.RecoveryPermitGranted
import akka.persistence.RecoveryPermitter.RequestRecoveryPermit
import akka.persistence.RecoveryPermitter.ReturnRecoveryPermit
import akka.persistence.SelectedSnapshot
import akka.persistence.SnapshotMetadata
import akka.persistence.SnapshotSelectionCriteria
import akka.persistence.journal.inmem.InmemJournal
import akka.persistence.snapshot.SnapshotStore
import akka.persistence.state.DurableStateStoreProvider
import akka.persistence.state.javadsl.{ DurableStateStore => JDurableStateStore }
import akka.persistence.state.scaladsl.DurableStateStore
import akka.persistence.state.scaladsl.GetObjectResult
import akka.persistence.testkit.state.javadsl.{
  PersistenceTestKitDurableStateStore => JPersistenceTestKitDurableStateStore
}
import akka.persistence.testkit.state.scaladsl.PersistenceTestKitDurableStateStore
import akka.persistence.typed.internal.InternalProtocol.RecoveryTickEvent
import akka.persistence.typed.scaladsl.Effect
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.persistence.typed.state.scaladsl.{ Effect => DurableStateEffect }
import akka.persistence.typed.state.scaladsl.DurableStateBehavior

object RecoveryRestartSpec {

  // The test blocks the calls of a plugin for a persistence id, and completes the promise to let them continue.
  object PluginCalls {
    val LoadSnapshot = "loadSnapshot"
    val SaveSnapshot = "saveSnapshot"
    val ReadHighestSequenceNr = "readHighestSequenceNr"
    val GetObject = "getObject"
    val UpsertObject = "upsertObject"

    private val blocked = new ConcurrentHashMap[(String, String), Promise[Done]]()
    private val counts = new ConcurrentHashMap[(String, String), AtomicInteger]()

    def block(call: String, persistenceId: PersistenceId): Promise[Done] = {
      val promise = Promise[Done]()
      blocked.put(call -> persistenceId.id, promise)
      promise
    }

    def count(call: String, persistenceId: PersistenceId): Int =
      Option(counts.get(call -> persistenceId.id)).fold(0)(_.get)

    // Counts the call, and delays the result while the call is blocked.
    def delayed[T](call: String, persistenceId: String)(result: Future[T]): Future[T] = {
      counts.computeIfAbsent(call -> persistenceId, _ => new AtomicInteger).incrementAndGet()
      blocked.get(call -> persistenceId) match {
        case null    => result
        case promise => promise.future.flatMap(_ => result)(ExecutionContext.parasitic)
      }
    }
  }

  class BlockingJournal extends InmemJournal {
    override def asyncReadHighestSequenceNr(persistenceId: String, fromSequenceNr: Long): Future[Long] =
      PluginCalls.delayed(PluginCalls.ReadHighestSequenceNr, persistenceId)(
        super.asyncReadHighestSequenceNr(persistenceId, fromSequenceNr))
  }

  class BlockingSnapshotStore extends SnapshotStore {
    // the latest snapshot of each persistence id
    private val snapshots = new ConcurrentHashMap[String, SelectedSnapshot]()

    override def loadAsync(
        persistenceId: String,
        criteria: SnapshotSelectionCriteria): Future[Option[SelectedSnapshot]] =
      PluginCalls.delayed(PluginCalls.LoadSnapshot, persistenceId)(
        Future.successful(Option(snapshots.get(persistenceId)).filter(s => criteria.matches(s.metadata))))

    // stores the snapshot at once, and delays the reply while the call is blocked
    override def saveAsync(metadata: SnapshotMetadata, snapshot: Any): Future[Unit] = {
      snapshots.put(metadata.persistenceId, SelectedSnapshot(metadata, snapshot))
      PluginCalls.delayed(PluginCalls.SaveSnapshot, metadata.persistenceId)(Future.successful(()))
    }

    override def deleteAsync(metadata: SnapshotMetadata): Future[Unit] = {
      snapshots.computeIfPresent(
        metadata.persistenceId,
        (_, s) => if (s.metadata.sequenceNr == metadata.sequenceNr) null else s)
      Future.successful(())
    }

    override def deleteAsync(persistenceId: String, criteria: SnapshotSelectionCriteria): Future[Unit] = {
      snapshots.computeIfPresent(persistenceId, (_, s) => if (criteria.matches(s.metadata)) null else s)
      Future.successful(())
    }
  }

  class BlockingDurableStateStore(system: ExtendedActorSystem)
      extends PersistenceTestKitDurableStateStore[Any](system) {
    override def getObject(persistenceId: String): Future[GetObjectResult[Any]] =
      PluginCalls.delayed(PluginCalls.GetObject, persistenceId)(super.getObject(persistenceId))

    // stores the object at once, and delays the reply while the call is blocked
    override def upsertObject(persistenceId: String, revision: Long, value: Any, tag: String): Future[Done] =
      PluginCalls.delayed(PluginCalls.UpsertObject, persistenceId)(
        super.upsertObject(persistenceId, revision, value, tag))

    override def upsertObject(
        persistenceId: String,
        revision: Long,
        value: Any,
        tag: String,
        changeEvent: Any): Future[Done] =
      PluginCalls.delayed(PluginCalls.UpsertObject, persistenceId)(
        super.upsertObject(persistenceId, revision, value, tag, changeEvent))
  }

  class BlockingDurableStateStoreProvider(system: ExtendedActorSystem) extends DurableStateStoreProvider {
    private val store = new BlockingDurableStateStore(system)

    override def scaladslDurableStateStore(): DurableStateStore[Any] = store

    override def javadslDurableStateStore(): JDurableStateStore[AnyRef] =
      new JPersistenceTestKitDurableStateStore[AnyRef](store.asInstanceOf[PersistenceTestKitDurableStateStore[AnyRef]])
  }

  // Config of the blocking plugins, with recovery timeouts of 3 seconds.
  val pluginConfig: Config = ConfigFactory.parseString(s"""
    akka.persistence.journal.plugin = "blocking-journal"
    akka.persistence.snapshot-store.plugin = "blocking-snapshot-store"
    akka.persistence.state.plugin = "blocking-state-store"
    blocking-journal {
      class = "${classOf[BlockingJournal].getName}"
      recovery-event-timeout = 3s
    }
    blocking-snapshot-store.class = "${classOf[BlockingSnapshotStore].getName}"
    blocking-state-store {
      class = "${classOf[BlockingDurableStateStoreProvider].getName}"
      recovery-timeout = 3s
    }
    """)

  val config: Config =
    ManualTime.config.withFallback(ConfigFactory.parseString("""
      akka.persistence.max-concurrent-recoveries = 2
      """)).withFallback(pluginConfig)

  def takePermit(testKit: ActorTestKit, probe: TestProbe[Any]): Unit = {
    Persistence(testKit.system.toClassic).recoveryPermitter.tell(RequestRecoveryPermit, probe.ref.toClassic)
    probe.expectMessage(RecoveryPermitGranted)
  }

  def returnPermit(testKit: ActorTestKit, probe: TestProbe[Any]): Unit =
    Persistence(testKit.system.toClassic).recoveryPermitter.tell(ReturnRecoveryPermit, probe.ref.toClassic)

  // Takes the free recovery permits, checks that one more request waits, and returns them all.
  def expectFreePermits(testKit: ActorTestKit, n: Int): Unit = {
    val holders = (1 to n).map(_ => testKit.createTestProbe[Any]())
    val waiting = testKit.createTestProbe[Any]()
    try {
      holders.foreach(takePermit(testKit, _))
      Persistence(testKit.system.toClassic).recoveryPermitter.tell(RequestRecoveryPermit, waiting.ref.toClassic)
      waiting.expectNoMessage(200.millis)
      returnPermit(testKit, holders.head)
      waiting.expectMessage(RecoveryPermitGranted)
    } finally {
      // also after a failure, so that the next test has the permits
      (holders :+ waiting).foreach(returnPermit(testKit, _))
    }
  }

  def awaitCalls(testKit: ActorTestKit, call: String, persistenceId: PersistenceId, n: Int): Unit =
    testKit.createTestProbe[Any]().awaitAssert {
      val count = PluginCalls.count(call, persistenceId)
      assert(count == n, s"[$count] calls of [$call] for [$persistenceId], expected [$n]")
    }

  final case class Ping(replyTo: ActorRef[Done])

  // The entity fails with a DeathPactException when the test stops the child.
  def withChild(childProbe: ActorRef[ActorRef[Done]])(entity: => Behavior[Ping]): Behavior[Ping] =
    Behaviors.setup { ctx =>
      val child = ctx.spawnAnonymous(Behaviors.receiveMessage[Done](_ => Behaviors.stopped))
      ctx.watch(child)
      childProbe ! child
      entity
    }

  def eventSourced(persistenceId: PersistenceId, childProbe: ActorRef[ActorRef[Done]]): Behavior[Ping] =
    withChild(childProbe) {
      EventSourcedBehavior[Ping, String, String](
        persistenceId,
        "",
        (_, ping) => Effect.none[String, String].thenRun(_ => ping.replyTo ! Done),
        (state, _) => state)
    }

  def durableState(persistenceId: PersistenceId, childProbe: ActorRef[ActorRef[Done]]): Behavior[Ping] =
    withChild(childProbe) {
      DurableStateBehavior[Ping, String](
        persistenceId,
        "",
        (_, ping) => DurableStateEffect.none[String].thenRun(_ => ping.replyTo ! Done))
    }

  final case class Kind(name: String, behavior: (PersistenceId, ActorRef[ActorRef[Done]]) => Behavior[Ping])
  val EventSourced = Kind("event sourced", eventSourced)
  val DurableState = Kind("durable state", durableState)

  // a recovery phase, and the plugin call that keeps the entity in it
  final case class Phase(name: String, kind: Kind, call: String)
  val RecoveryPhases: Seq[Phase] = Seq(
    Phase("loading the snapshot", EventSourced, PluginCalls.LoadSnapshot),
    Phase("replaying events", EventSourced, PluginCalls.ReadHighestSequenceNr),
    Phase("recovering durable state", DurableState, PluginCalls.GetObject))
}

class RecoveryRestartSpec
    extends ScalaTestWithActorTestKit(RecoveryRestartSpec.config)
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with LogCapturing {

  import RecoveryRestartSpec._

  // Stopped and returned after each test, also after a failure, so that the next test has the permits.
  private var entities = List.empty[ActorRef[Ping]]
  private var permitHolders = List.empty[TestProbe[Any]]

  override protected def afterEach(): Unit = {
    entities.foreach(testKit.stop(_))
    permitHolders.foreach(returnPermit)
    entities = Nil
    permitHolders = Nil
    super.afterEach()
  }

  private def spawnEntity(behavior: Behavior[Ping]): ActorRef[Ping] = {
    val entity = spawn(behavior)
    entities = entity :: entities
    entity
  }

  private val manualTime = ManualTime()

  private var pidCounter = 0
  private def nextPid(): PersistenceId = {
    pidCounter += 1
    PersistenceId.ofUniqueId(s"recovery-restart-$pidCounter")
  }

  private def restartOnDeathPact(behavior: Behavior[Ping]): Behavior[Ping] =
    Behaviors.supervise(behavior).onFailure[DeathPactException](SupervisorStrategy.restart)

  private def restartWithBackoffOnDeathPact(behavior: Behavior[Ping]): Behavior[Ping] =
    Behaviors
      .supervise(behavior)
      .onFailure[DeathPactException](SupervisorStrategy.restartWithBackoff(1.second, 1.second, 0.0))

  private def takePermit(probe: TestProbe[Any]): Unit = {
    permitHolders = probe :: permitHolders
    RecoveryRestartSpec.takePermit(testKit, probe)
  }

  private def returnPermit(probe: TestProbe[Any]): Unit =
    RecoveryRestartSpec.returnPermit(testKit, probe)

  private def expectFreePermits(n: Int): Unit =
    RecoveryRestartSpec.expectFreePermits(testKit, n)

  private def awaitCalls(call: String, persistenceId: PersistenceId, n: Int): Unit =
    RecoveryRestartSpec.awaitCalls(testKit, call, persistenceId, n)

  private case object Marker

  // The marker is published after the unhandled messages and dead letters that have been published before.
  private def expectNoRecoveryTick(probe: TestProbe[Any], entity: ActorRef[_]): Unit = {
    val recipient = entity.toClassic
    system.toClassic.eventStream.publish(UnhandledMessage(Marker, probe.ref.toClassic, probe.ref.toClassic))
    probe.fishForMessage(3.seconds) {
      case UnhandledMessage(Marker, _, _) =>
        FishingOutcomes.complete
      case UnhandledMessage(tick: RecoveryTickEvent, _, `recipient`) =>
        FishingOutcomes.fail(s"Unexpected unhandled $tick")
      case DeadLetter(tick: RecoveryTickEvent, _, `recipient`) =>
        FishingOutcomes.fail(s"Unexpected dead letter $tick")
      case _ =>
        FishingOutcomes.continueAndIgnore
    }
  }

  private def ping(entity: ActorRef[Ping]): Unit = {
    val probe = createTestProbe[Done]()
    entity ! Ping(probe.ref)
    probe.expectMessage(Done)
  }

  "A persistent entity that is restarted" must {

    Seq(EventSourced, DurableState).foreach { kind =>
      s"not lose a permit when restarted while waiting for it, ${kind.name}" in {
        val holders = (1 to 2).map(_ => createTestProbe[Any]())
        holders.foreach(takePermit)

        val childProbe = createTestProbe[ActorRef[Done]]()
        val entity = spawnEntity(restartOnDeathPact(kind.behavior(nextPid(), childProbe.ref)))
        childProbe.receiveMessage() ! Done
        // restarted
        childProbe.receiveMessage()

        holders.foreach(returnPermit)
        ping(entity)
        testKit.stop(entity)
        expectFreePermits(2)
      }
    }

    RecoveryPhases.foreach { phase =>
      s"not lose a permit when restarted while ${phase.name}" in {
        val pid = nextPid()
        val blocked = PluginCalls.block(phase.call, pid)
        val childProbe = createTestProbe[ActorRef[Done]]()
        val entity = spawnEntity(restartOnDeathPact(phase.kind.behavior(pid, childProbe.ref)))
        val child = childProbe.receiveMessage()
        awaitCalls(phase.call, pid, 1)

        child ! Done
        childProbe.receiveMessage()
        awaitCalls(phase.call, pid, 2)

        blocked.success(Done)
        ping(entity)
        expectFreePermits(2)
        testKit.stop(entity)
        expectFreePermits(2)
      }

      s"not hold a permit during a restart with backoff, while ${phase.name}" in {
        val pid = nextPid()
        val blocked = PluginCalls.block(phase.call, pid)
        val childProbe = createTestProbe[ActorRef[Done]]()
        val entity = spawnEntity(restartWithBackoffOnDeathPact(phase.kind.behavior(pid, childProbe.ref)))
        val child = childProbe.receiveMessage()
        awaitCalls(phase.call, pid, 1)

        child ! Done
        // the entity waits for the backoff
        expectFreePermits(2)

        manualTime.timePasses(1.second)
        childProbe.receiveMessage()
        awaitCalls(phase.call, pid, 2)
        blocked.success(Done)
        ping(entity)
        testKit.stop(entity)
        expectFreePermits(2)
      }

      s"not be failed by the recovery timer of an earlier incarnation, while ${phase.name}" in {
        val pid = nextPid()
        val blocked = PluginCalls.block(phase.call, pid)
        val childProbe = createTestProbe[ActorRef[Done]]()
        val entity = spawnEntity(restartOnDeathPact(phase.kind.behavior(pid, childProbe.ref)))
        val child = childProbe.receiveMessage()
        awaitCalls(phase.call, pid, 1)
        manualTime.timePasses(2500.millis)

        child ! Done
        childProbe.receiveMessage()
        awaitCalls(phase.call, pid, 2)
        // the recovery timeout of the first incarnation has passed, but not the one of the second
        manualTime.timePasses(1.second)

        blocked.success(Done)
        ping(entity)
        testKit.stop(entity)
      }
    }

    "not receive recovery ticks after a restart" in {
      val ticksProbe = createTestProbe[Any]()
      system.toClassic.eventStream.subscribe(ticksProbe.ref.toClassic, classOf[UnhandledMessage])
      system.toClassic.eventStream.subscribe(ticksProbe.ref.toClassic, classOf[DeadLetter])

      val pid = nextPid()
      val blocked = PluginCalls.block(PluginCalls.ReadHighestSequenceNr, pid)
      val childProbe = createTestProbe[ActorRef[Done]]()
      val entity = spawnEntity(restartOnDeathPact(eventSourced(pid, childProbe.ref)))
      val child = childProbe.receiveMessage()
      awaitCalls(PluginCalls.ReadHighestSequenceNr, pid, 1)

      child ! Done
      childProbe.receiveMessage()
      awaitCalls(PluginCalls.ReadHighestSequenceNr, pid, 2)
      blocked.success(Done)
      ping(entity)

      manualTime.timePasses(10.seconds)
      // the entity has handled the messages that the timers sent
      ping(entity)
      expectNoRecoveryTick(ticksProbe, entity)

      testKit.stop(entity)
      manualTime.timePasses(10.seconds)
      expectNoRecoveryTick(ticksProbe, entity)

      system.toClassic.eventStream.unsubscribe(ticksProbe.ref.toClassic)
    }
  }
}
