/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.cluster.ddata

import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory

import akka.actor.Dropped
import akka.cluster.Cluster
import akka.remote.testconductor.RoleName
import akka.remote.testkit.MultiNodeConfig
import akka.remote.testkit.MultiNodeSpec
import akka.testkit._

object ReplicatorDeltaFrameSizeSpec extends MultiNodeConfig {
  val first = role("first")
  val second = role("second")

  commonConfig(
    ConfigFactory.parseString("""
    akka.loglevel = INFO
    akka.actor.provider = "cluster"
    akka.log-dead-letters-during-shutdown = off
    akka.cluster.distributed-data {
      # delta propagation interval is derived from this, 2 s
      gossip-interval = 10 s
      # large enough to not discard the deltas in this test, size in bytes is what matters here
      delta-crdt.max-delta-size = 1000
    }
    akka.remote.artery {
      log-frame-size-exceeding = 10000
      advanced.maximum-frame-size = 50000
    }
    """))

}

class ReplicatorDeltaFrameSizeSpecMultiJvmNode1 extends ReplicatorDeltaFrameSizeSpec
class ReplicatorDeltaFrameSizeSpecMultiJvmNode2 extends ReplicatorDeltaFrameSizeSpec

class ReplicatorDeltaFrameSizeSpec
    extends MultiNodeSpec(ReplicatorDeltaFrameSizeSpec)
    with STMultiNodeSpec
    with ImplicitSender {
  import Replicator._
  import ReplicatorDeltaFrameSizeSpec._

  override def initialParticipants: Int = roles.size

  private val cluster = Cluster(system)
  private implicit val selfUniqueAddress: SelfUniqueAddress = DistributedData(system).selfUniqueAddress
  private val replicator = system.actorOf(Replicator.props(ReplicatorSettings(system)), "replicator")

  private val droppedProbe = TestProbe()
  system.eventStream.subscribe(droppedProbe.ref, classOf[Dropped])

  // Deltas are not compressed, but full state gossip is, so repetitive payloads make the deltas large while
  // the full state of a key still fits in a gossip message. Ascii, so that the size in bytes is the same as
  // the length.
  private def payload(id: String, size: Int): String = id + ("x" * (size - id.length))

  def join(from: RoleName, to: RoleName): Unit = {
    runOn(from) {
      cluster.join(node(to).address)
    }
    enterBarrier(from.name + "-joined")
  }

  private def update(key: ORSetKey[String], elements: Iterable[String]): Unit = {
    replicator ! Update(key, ORSet.empty[String], WriteLocal)(existing => elements.foldLeft(existing)(_ :+ _))
    expectMsgType[UpdateSuccess[_]]
  }

  private def elementsOf(key: ORSetKey[String]): Set[String] = {
    replicator ! Get(key, ReadLocal)
    expectMsgType[GetSuccess[ORSet[String]]].dataValue.elements
  }

  private def expectNoDroppedMessages(): Unit = {
    droppedProbe.expectNoMessage(1.second)
  }

  "Replicator delta propagation with small maximum-frame-size" must {

    "join cluster" in {
      join(first, first)
      join(second, first)
      within(10.seconds) {
        awaitAssert {
          replicator ! GetReplicaCount
          expectMsg(ReplicaCount(2))
        }
      }
      enterBarrier("after-1")
    }

    "split deltas of many keys into several messages" in {
      val keys = (1 to 40).map(n => ORSetKey[String](s"many-$n")).toVector
      val elements = keys.map(key => key -> (1 to 3).map(n => payload(s"${key.id}-$n", 1000)).toVector).toMap

      // in total 120 kB, which is more than the frame size even if it would be spread over two delta propagation ticks
      runOn(first) {
        keys.foreach(key => update(key, elements(key)))
      }
      enterBarrier("updated-2")

      runOn(second) {
        // shorter than the gossip interval, so that it is most likely replicated by the deltas, but the
        // check for Dropped messages is what verifies that the deltas fit in the frame size
        within(6.seconds) {
          awaitAssert {
            keys.foreach { key =>
              elementsOf(key) should ===(elements(key).toSet)
            }
          }
        }
      }
      enterBarrier("replicated-2")

      expectNoDroppedMessages()
      enterBarrier("after-2")
    }

    "split deltas of one key into chunks of consecutive versions" in {
      val key = ORSetKey[String]("one")
      val elements = (1 to 60).map(n => payload(s"one-$n", 2000)).toVector

      // one update for each element, in total 120 kB
      runOn(first) {
        elements.foreach(elem => update(key, List(elem)))
      }
      enterBarrier("updated-3")

      runOn(second) {
        // shorter than the gossip interval, so that it is most likely replicated by the deltas, but the
        // check for Dropped messages is what verifies that the deltas fit in the frame size
        within(6.seconds) {
          awaitAssert {
            elementsOf(key) should ===(elements.toSet)
          }
        }
      }
      enterBarrier("replicated-3")

      expectNoDroppedMessages()
      enterBarrier("after-3")
    }

    "use full state gossip for a single delta that is too large" in {
      val key = ORSetKey[String]("single")
      // 60 kB in one update
      val elements = (1 to 20).map(n => payload(s"single-$n", 3000)).toVector

      runOn(first) {
        update(key, elements)
      }
      enterBarrier("updated-4")

      runOn(second) {
        // full state gossip interval is 10 s
        within(25.seconds) {
          awaitAssert {
            elementsOf(key) should ===(elements.toSet)
          }
        }
      }
      enterBarrier("replicated-4")

      expectNoDroppedMessages()
      enterBarrier("after-4")
    }
  }

}
