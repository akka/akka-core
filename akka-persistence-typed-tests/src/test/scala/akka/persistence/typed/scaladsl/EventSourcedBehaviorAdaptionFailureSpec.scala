/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed.scaladsl

import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration._
import scala.util.Failure
import scala.util.Success

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.BeforeAndAfterEach
import org.scalatest.wordspec.AnyWordSpecLike

import akka.Done
import akka.actor.testkit.typed.TestException
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.LoggingTestKit
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import akka.actor.typed.Behavior
import akka.actor.typed.MessageAdaptionFailure
import akka.actor.typed.Signal
import akka.actor.typed.SupervisorStrategy
import akka.actor.typed.scaladsl.ActorContext
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.testkit.PersistenceTestKitPlugin
import akka.persistence.testkit.query.scaladsl.PersistenceTestKitReadJournal
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.RecoveryCompleted
import akka.persistence.typed.RecoveryRestartSpec
import akka.persistence.typed.RecoveryRestartSpec.PluginCalls
import akka.persistence.typed.ReplicaId
import akka.persistence.typed.ReplicationId
import akka.persistence.typed.internal.PublishedEventImpl
import akka.persistence.typed.internal.ReplicatedPublishedEventMetaData
import akka.persistence.typed.internal.VersionVector
import akka.util.Timeout

object EventSourcedBehaviorAdaptionFailureSpec {

  val config: Config = ConfigFactory
    .parseString("""
      akka.persistence.max-concurrent-recoveries = 3
      blocking-journal.recovery-event-timeout = 30s
      """)
    .withFallback(RecoveryRestartSpec.pluginConfig)
    // the journal of the replicated entity
    .withFallback(PersistenceTestKitPlugin.config)

  sealed trait Command
  // The commands that start with Adapt send a message to the adapter, which throws.
  case object Adapt extends Command
  final case class AdaptAndPersist(event: String, replyTo: ActorRef[String]) extends Command
  final case class AdaptAndWait(future: Future[Done]) extends Command
  final case class Wait(future: Future[Done]) extends Command
  final case class Persist(event: String) extends Command
  case object Noop extends Command
  final case class GetState(replyTo: ActorRef[String]) extends Command
  case object PipeFailedFuture extends Command
  final case class AskWithoutReply(target: ActorRef[String]) extends Command

  val EntityType = "AdaptionFailure"
  val DCA = ReplicaId("DC-A")
  val DCB = ReplicaId("DC-B")

  type ModifyBehavior = EventSourcedBehavior[Command, String, String] => EventSourcedBehavior[Command, String, String]
}

class EventSourcedBehaviorAdaptionFailureSpec
    extends ScalaTestWithActorTestKit(EventSourcedBehaviorAdaptionFailureSpec.config)
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with LogCapturing {

  import EventSourcedBehaviorAdaptionFailureSpec._

  private val idCounter = new AtomicInteger(0)

  private var runs = List.empty[Run]

  // also after a failed test, so that its entity does not keep a recovery permit
  override protected def afterEach(): Unit = {
    runs.foreach(_.stop())
    runs = Nil
    super.afterEach()
  }

  private sealed abstract class Phase(val name: String) {
    // the plugin call that is blocked to keep the entity in the phase
    def blockedCall: Option[String] = None
    def isRecovery: Boolean = false
    // sends the message to the adapter while the entity is in the phase
    def enter(run: Run): Unit
    // ends the phase, so that the entity handles the next command
    def end(run: Run): Unit = ()
  }

  private case object WaitingForPermit extends Phase("waiting for the permit") {
    override def isRecovery: Boolean = true
    // the setup of the first incarnation sends the message
    override def enter(run: Run): Unit = ()
  }

  private sealed abstract class BlockedRecovery(name: String, call: String) extends Phase(name) {
    override def blockedCall: Option[String] = Some(call)
    override def isRecovery: Boolean = true
    override def enter(run: Run): Unit = {
      run.awaitCalls(call, 1)
      run.adapter ! 1
    }
    override def end(run: Run): Unit = run.unblock()
  }

  private case object LoadingSnapshot extends BlockedRecovery("loading the snapshot", PluginCalls.LoadSnapshot)

  private case object Replaying extends BlockedRecovery("replaying events", PluginCalls.ReadHighestSequenceNr)

  private case object Idle extends Phase("idle") {
    override def enter(run: Run): Unit = run.entity ! Adapt
  }

  private case object Persisting extends Phase("persisting") {
    override def enter(run: Run): Unit = run.entity ! AdaptAndPersist("e1", run.replyProbe.ref)
  }

  private case object Async extends Phase("Effect.async") {
    override def enter(run: Run): Unit = run.entity ! AdaptAndWait(run.future.future)
    override def end(run: Run): Unit = run.future.trySuccess(Done)
  }

  // the interceptor sends the message to the adapter
  private case object Intercepting extends Phase("replication interceptor") {
    override def enter(run: Run): Unit =
      run.entity.unsafeUpcast[Any] ! PublishedEventImpl(
        ReplicationId(EntityType, run.entityId, DCB).persistenceId,
        1L,
        "b1",
        System.currentTimeMillis(),
        Some(new ReplicatedPublishedEventMetaData(DCB, VersionVector(DCB.id, 1L), None)),
        None)
    override def end(run: Run): Unit = run.future.trySuccess(Done)
  }

  private case object StoringSnapshot extends Phase("storing a snapshot") {
    override def blockedCall: Option[String] = Some(PluginCalls.SaveSnapshot)
    override def enter(run: Run): Unit = {
      run.entity ! Persist("e1")
      run.awaitCalls(PluginCalls.SaveSnapshot, 1)
      run.adapter ! 1
    }
    override def end(run: Run): Unit = run.unblock()
  }

  // more stashed commands than are unstashed in one go
  private case object LongUnstash extends Phase("long unstash") {
    override def enter(run: Run): Unit = {
      val waiting = Promise[Done]()
      run.entity ! Wait(waiting.future)
      run.entity ! Adapt
      (1 to 299).foreach(_ => run.entity ! Noop)
      waiting.success(Done)
    }
  }

  private val phases: Seq[Phase] =
    Seq(
      WaitingForPermit,
      LoadingSnapshot,
      Replaying,
      Idle,
      Persisting,
      Async,
      Intercepting,
      StoringSnapshot,
      LongUnstash)

  private class Run(
      phase: Phase,
      signalHandler: PartialFunction[(String, Signal), Unit] = PartialFunction.empty,
      supervise: Behavior[Command] => Behavior[Command] = identity,
      modify: ModifyBehavior = identity) {
    val entityId = s"adaption-failure-${idCounter.incrementAndGet()}"
    val persistenceId: PersistenceId =
      if (phase == Intercepting) ReplicationId(EntityType, entityId, DCA).persistenceId
      else PersistenceId.ofUniqueId(entityId)
    // receives the adapter each time the entity is set up
    val setupProbe = createTestProbe[ActorRef[Int]]()
    val replyProbe = createTestProbe[String]()
    // the future of Effect.async and of the interceptor
    val future = Promise[Done]()
    private val blocked = phase.blockedCall.map(PluginCalls.block(_, persistenceId))
    private val adaptInSetup = new AtomicBoolean(phase == WaitingForPermit)
    private var _entity: ActorRef[Command] = _
    runs = this :: runs
    private var _adapter: ActorRef[Int] = _

    def entity: ActorRef[Command] = _entity
    def adapter: ActorRef[Int] = _adapter

    def spawn(): Unit = {
      _entity = testKit.spawn(supervise(behavior))
      _adapter = setupProbe.receiveMessage()
    }

    def start(): Unit = {
      spawn()
      phase.enter(this)
    }

    def end(): Unit = phase.end(this)

    def unblock(): Unit = blocked.foreach(_.trySuccess(Done))

    def awaitCalls(call: String, n: Int): Unit =
      RecoveryRestartSpec.awaitCalls(testKit, call, persistenceId, n)

    // the entity handles a command
    def getState(): String = {
      val probe = createTestProbe[String]()
      entity ! GetState(probe.ref)
      probe.receiveMessage()
    }

    def expectTerminated(): Unit =
      createTestProbe[Any]().expectTerminated(entity)

    def stop(): Unit = {
      unblock()
      future.trySuccess(Done)
      if (entity ne null) testKit.stop(entity)
    }

    private def behavior: Behavior[Command] =
      Behaviors.setup { ctx =>
        val adapter = ctx.messageAdapter[Int](_ => throw TestException("boom"))
        setupProbe.ref ! adapter
        if (adaptInSetup.getAndSet(false))
          adapter ! 1

        if (phase == Intercepting)
          ReplicatedEventSourcing.commonJournalConfig(
            ReplicationId(EntityType, entityId, DCA),
            Set(DCA, DCB),
            PersistenceTestKitReadJournal.Identifier) { replicationContext =>
            modify(
              eventSourced(replicationContext.persistenceId, ctx, adapter)
                .withJournalPluginId(PersistenceTestKitPlugin.PluginId)
                .withReplicatedEventInterceptor { (_, _, _, _) =>
                  adapter ! 1
                  future.future
                })
          } else if (phase == StoringSnapshot)
          modify(eventSourced(persistenceId, ctx, adapter).snapshotWhen((_, _, _) => true))
        else
          modify(eventSourced(persistenceId, ctx, adapter))
      }

    private def eventSourced(
        persistenceId: PersistenceId,
        ctx: ActorContext[Command],
        adapter: ActorRef[Int]): EventSourcedBehavior[Command, String, String] =
      EventSourcedBehavior[Command, String, String](
        persistenceId,
        "",
        (state, command) =>
          command match {
            case Adapt =>
              adapter ! 1
              Effect.none
            case AdaptAndPersist(event, replyTo) =>
              adapter ! 1
              Effect.persist[String, String](event).thenRun(_ => replyTo ! event)
            case AdaptAndWait(f) =>
              adapter ! 1
              Effect.async(f.map(_ => Effect.none[String, String])(ExecutionContext.parasitic))
            case Wait(f) =>
              Effect.async(f.map(_ => Effect.none[String, String])(ExecutionContext.parasitic))
            case Persist(event) =>
              Effect.persist(event)
            case Noop =>
              Effect.none
            case GetState(replyTo) =>
              replyTo ! state
              Effect.none
            case PipeFailedFuture =>
              ctx.pipeToSelf(Future.failed[Done](TestException("boom"))) {
                case Success(_)  => Noop
                case Failure(ex) => throw ex
              }
              Effect.none
            case AskWithoutReply(target) =>
              implicit val timeout: Timeout = 100.millis
              ctx.ask[String, String](target, _ => "ask") {
                case Success(_)  => Noop
                case Failure(ex) => throw ex
              }
              Effect.none
          },
        (state, event) => state + event).receiveSignal(signalHandler)
  }

  private def restartOnTestException(behavior: Behavior[Command]): Behavior[Command] =
    Behaviors.supervise(behavior).onFailure[TestException](SupervisorStrategy.restart)

  private def resumeOnTestException(behavior: Behavior[Command]): Behavior[Command] =
    Behaviors.supervise(behavior).onFailure[TestException](SupervisorStrategy.resume)

  "An EventSourcedBehavior" must {

    phases.foreach { phase =>
      s"fail when an adapter throws and the signal is not handled, ${phase.name}" in {
        val run = new Run(phase)
        LoggingTestKit.error[TestException].expect {
          run.start()
        }
        run.expectTerminated()
      }
    }

    "fail when an adapter throws and the signal handler handles RecoveryCompleted only, idle" in {
      val recoveredProbe = createTestProbe[Done]()
      val run = new Run(Idle, signalHandler = {
        case (_, RecoveryCompleted) => recoveredProbe.ref ! Done
      })
      LoggingTestKit.error[TestException].expect {
        run.start()
      }
      recoveredProbe.expectMessage(Done)
      run.expectTerminated()
    }

    phases.foreach { phase =>
      s"keep running when the signal is handled, ${phase.name}" in {
        val failureProbe = createTestProbe[Throwable]()
        val run = new Run(phase, signalHandler = {
          case (_, MessageAdaptionFailure(ex)) => failureProbe.ref ! ex
        })
        run.start()
        failureProbe.expectMessage(TestException("boom"))
        run.end()
        run.getState()
      }
    }

    "keep running when every signal is handled, idle" in {
      // a probe does not accept a signal as message
      val signalProbe = createTestProbe[(String, Signal)]()
      val run = new Run(Idle, signalHandler = {
        case (state, signal) => signalProbe.ref ! (state -> signal)
      })
      run.start()
      signalProbe.expectMessage("" -> RecoveryCompleted)
      signalProbe.expectMessage("" -> MessageAdaptionFailure(TestException("boom")))
      run.getState()
    }

    phases.foreach { phase =>
      s"restart when supervised, ${phase.name}" in {
        val run = new Run(phase, supervise = restartOnTestException)
        LoggingTestKit.error[TestException].expect {
          run.start()
        }
        // set up once more
        run.setupProbe.receiveMessage()
        run.end()
        val state = run.getState()
        if (phase == Persisting)
          state shouldBe "e1"
        if (phase.isRecovery)
          RecoveryRestartSpec.expectFreePermits(testKit, 3)
      }
    }

    Seq(Idle, Persisting).foreach { phase =>
      s"resume when supervised, ${phase.name}" in {
        val run = new Run(phase, supervise = resumeOnTestException)
        LoggingTestKit.error[TestException].expect {
          run.start()
        }
        if (phase == Persisting)
          run.replyProbe.expectMessage("e1")
        run.getState()
        run.setupProbe.expectNoMessage(100.millis)
      }
    }

    "fail when the mapping function of pipeToSelf throws" in {
      val run = new Run(Idle)
      run.spawn()
      LoggingTestKit.error[TestException].expect {
        run.entity ! PipeFailedFuture
      }
      run.expectTerminated()
    }

    "fail when the mapping function of ask throws" in {
      val run = new Run(Idle)
      run.spawn()
      val target = createTestProbe[String]()
      LoggingTestKit.error[TimeoutException].expect {
        run.entity ! AskWithoutReply(target.ref)
        target.expectMessage("ask")
      }
      run.expectTerminated()
    }

    "not apply the strategy of onPersistFailure" in {
      val run =
        new Run(
          Persisting,
          modify = _.onPersistFailure(SupervisorStrategy.restartWithBackoff(10.millis, 10.millis, 0.0)))
      LoggingTestKit.error[TestException].expect {
        run.start()
      }
      run.expectTerminated()
    }

    "log and keep running when a handler throws during recovery" in {
      val run = new Run(Replaying, signalHandler = {
        case (_, MessageAdaptionFailure(ex)) => throw ex
      })
      LoggingTestKit.error[TestException].withMessageContains("Error while processing signal").expect {
        run.start()
      }
      run.end()
      run.getState()
    }
  }
}
