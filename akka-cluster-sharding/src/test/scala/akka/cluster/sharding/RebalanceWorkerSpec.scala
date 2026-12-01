/*
 * Copyright (C) 2009-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.cluster.sharding

import scala.concurrent.duration._

import akka.actor.ActorRef
import akka.cluster.sharding.ShardCoordinator.Internal._
import akka.cluster.sharding.ShardCoordinator.RebalanceWorker.ShardRegionTerminated
import akka.testkit._

class RebalanceWorkerSpec extends AkkaSpec("""
    akka.loglevel = DEBUG
    akka.loggers = ["akka.testkit.SilenceAllTestEventListener"]
  """) with WithLogCapturing {

  private val handOffTimeout = 10.seconds
  private val shard = "s1"

  private class Setup {
    val parent = TestProbe()
    val regionFrom = TestProbe()
    val regionOther = TestProbe()

    val worker: ActorRef = parent.childActorOf(
      ShardCoordinator.rebalanceWorkerProps(
        "TestType",
        shard,
        regionFrom.ref,
        handOffTimeout,
        Set(regionFrom.ref, regionOther.ref),
        isRebalance = true))
    parent.watch(worker)

    regionFrom.expectMsg(BeginHandOff(shard))
    regionOther.expectMsg(BeginHandOff(shard))

    def ack(region: TestProbe): Unit = worker.tell(BeginHandOffAck(shard), region.ref)

    // RebalanceDone is private to ShardCoordinator, so match it structurally
    def expectRebalanceDone(): Boolean = {
      // well within the hand-off timeout, so a completion here is not the timeout firing
      val ok = parent.expectMsgPF(3.seconds) {
        case p: Product if p.productPrefix == "RebalanceDone" =>
          p.productElement(0) should ===(shard)
          p.productElement(1).asInstanceOf[Boolean]
      }
      parent.expectTerminated(worker)
      ok
    }
  }

  "RebalanceWorker" must {

    "complete without HandOff when the hosting region terminates after acking BeginHandOff" in new Setup {
      ack(regionFrom)
      worker ! ShardRegionTerminated(regionFrom.ref)
      ack(regionOther)

      expectRebalanceDone() should ===(true)
      regionFrom.expectNoMessage(100.millis)
    }

    "complete without HandOff when the hosting region terminates before acking BeginHandOff" in new Setup {
      worker ! ShardRegionTerminated(regionFrom.ref)
      ack(regionOther)

      expectRebalanceDone() should ===(true)
      regionFrom.expectNoMessage(100.millis)
    }

    "end the same way when told about the hosting region's termination more than once" in new Setup {
      ack(regionFrom)
      worker ! ShardRegionTerminated(regionFrom.ref)
      worker ! ShardRegionTerminated(regionFrom.ref)
      ack(regionOther)

      expectRebalanceDone() should ===(true)
      regionFrom.expectNoMessage(100.millis)
    }

    "hand off to the hosting region when it is alive once all regions have acked" in new Setup {
      ack(regionFrom)
      ack(regionOther)

      regionFrom.expectMsg(HandOff(shard))
      worker.tell(ShardStopped(shard), regionFrom.ref)
      expectRebalanceDone() should ===(true)
    }
  }
}
