/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.persistence.typed.state.scaladsl

import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Future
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
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.RecoveryRestartSpec
import akka.persistence.typed.RecoveryRestartSpec.PluginCalls
import akka.persistence.typed.state.RecoveryCompleted
import akka.util.Timeout

object DurableStateBehaviorAdaptionFailureSpec {

  val config: Config = ConfigFactory.parseString("""
      akka.persistence.max-concurrent-recoveries = 3
      blocking-state-store.recovery-timeout = 30s
      """).withFallback(RecoveryRestartSpec.pluginConfig)

  sealed trait Command
  // The commands that start with Adapt send a message to the adapter, which throws.
  case object Adapt extends Command
  final case class AdaptAndPersist(value: String, replyTo: ActorRef[String]) extends Command
  final case class Persist(value: String) extends Command
  case object Noop extends Command
  final case class GetState(replyTo: ActorRef[String]) extends Command
  case object PipeFailedFuture extends Command
  final case class AskWithoutReply(target: ActorRef[String]) extends Command

  type ModifyBehavior = DurableStateBehavior[Command, String] => DurableStateBehavior[Command, String]
}

class DurableStateBehaviorAdaptionFailureSpec
    extends ScalaTestWithActorTestKit(DurableStateBehaviorAdaptionFailureSpec.config)
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with LogCapturing {

  import DurableStateBehaviorAdaptionFailureSpec._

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

  private case object Recovering extends Phase("recovering") {
    override def blockedCall: Option[String] = Some(PluginCalls.GetObject)
    override def isRecovery: Boolean = true
    override def enter(run: Run): Unit = {
      run.awaitCalls(PluginCalls.GetObject, 1)
      run.adapter ! 1
    }
    override def end(run: Run): Unit = run.unblock()
  }

  private case object Idle extends Phase("idle") {
    override def enter(run: Run): Unit = run.entity ! Adapt
  }

  private case object Persisting extends Phase("persisting") {
    override def enter(run: Run): Unit = run.entity ! AdaptAndPersist("s1", run.replyProbe.ref)
  }

  // more stashed commands than are unstashed in one go
  private case object LongUnstash extends Phase("long unstash") {
    override def blockedCall: Option[String] = Some(PluginCalls.UpsertObject)
    override def enter(run: Run): Unit = {
      run.entity ! Persist("s1")
      run.entity ! Adapt
      (1 to 299).foreach(_ => run.entity ! Noop)
      run.unblock()
    }
  }

  private val phases: Seq[Phase] = Seq(WaitingForPermit, Recovering, Idle, Persisting, LongUnstash)

  private class Run(
      phase: Phase,
      signalHandler: PartialFunction[(String, Signal), Unit] = PartialFunction.empty,
      supervise: Behavior[Command] => Behavior[Command] = identity,
      modify: ModifyBehavior = identity) {
    val persistenceId: PersistenceId = PersistenceId.ofUniqueId(s"adaption-failure-${idCounter.incrementAndGet()}")
    // receives the adapter each time the entity is set up
    val setupProbe = createTestProbe[ActorRef[Int]]()
    val replyProbe = createTestProbe[String]()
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
      if (entity ne null) testKit.stop(entity)
    }

    private def behavior: Behavior[Command] =
      Behaviors.setup { ctx =>
        val adapter = ctx.messageAdapter[Int](_ => throw TestException("boom"))
        setupProbe.ref ! adapter
        if (adaptInSetup.getAndSet(false))
          adapter ! 1
        modify(durableState(ctx, adapter))
      }

    private def durableState(
        ctx: ActorContext[Command],
        adapter: ActorRef[Int]): DurableStateBehavior[Command, String] =
      DurableStateBehavior[Command, String](
        persistenceId,
        "",
        (state, command) =>
          command match {
            case Adapt =>
              adapter ! 1
              Effect.none
            case AdaptAndPersist(value, replyTo) =>
              adapter ! 1
              Effect.persist(value).thenRun(_ => replyTo ! value)
            case Persist(value) =>
              Effect.persist(value)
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
          }).receiveSignal(signalHandler)
  }

  private def restartOnTestException(behavior: Behavior[Command]): Behavior[Command] =
    Behaviors.supervise(behavior).onFailure[TestException](SupervisorStrategy.restart)

  private def resumeOnTestException(behavior: Behavior[Command]): Behavior[Command] =
    Behaviors.supervise(behavior).onFailure[TestException](SupervisorStrategy.resume)

  "A DurableStateBehavior" must {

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
        run.getState()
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
          run.replyProbe.expectMessage("s1")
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
  }
}
