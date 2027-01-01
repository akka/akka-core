/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.cluster.ddata

import java.io.NotSerializableException
import java.nio.charset.StandardCharsets

import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import akka.actor.ActorSystem
import akka.cluster.Cluster
import akka.serialization.SerializerWithStringManifest
import akka.testkit.EventFilter
import akka.testkit.TestKit
import akka.testkit.TestProbe

object UnserializableDeltaSpec {

  final case class TestData(elements: Set[String], delta: Option[TestDelta] = None) extends DeltaReplicatedData {
    override type T = TestData
    override type D = TestDelta

    def add(element: String): TestData =
      TestData(elements + element, Some(TestDelta(delta.fold(Set.empty[String])(_.elements) + element)))

    override def merge(that: TestData): TestData = TestData(elements.union(that.elements))
    override def mergeDelta(thatDelta: TestDelta): TestData = TestData(elements.union(thatDelta.elements))
    override def resetDelta: TestData = TestData(elements)
  }

  final case class TestDelta(elements: Set[String]) extends ReplicatedDelta {
    override type T = TestDelta
    override def merge(that: TestDelta): TestDelta = TestDelta(elements.union(that.elements))
    override def zero: DeltaReplicatedData = TestData(Set.empty)
  }

  case object TestKey extends Key[TestData]("test")

  /** Can serialize the full state, but not the delta */
  class TestSerializer extends SerializerWithStringManifest {
    override def identifier: Int = 9471
    override def manifest(o: AnyRef): String = o.getClass.getSimpleName
    override def toBinary(o: AnyRef): Array[Byte] = o match {
      case TestData(elements, _) => elements.toVector.sorted.mkString(",").getBytes(StandardCharsets.UTF_8)
      case other                 => throw new NotSerializableException(other.getClass.getName)
    }
    override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef =
      TestData(new String(bytes, StandardCharsets.UTF_8).split(',').toSet)
  }

  val config = ConfigFactory.parseString(s"""
    akka.actor {
      provider = "cluster"
      serializers.ddata-test = "${classOf[TestSerializer].getName}"
      serialization-bindings {
        "${classOf[TestData].getName}" = ddata-test
        "${classOf[TestDelta].getName}" = ddata-test
      }
    }
    akka.remote.artery.canonical.hostname = "127.0.0.1"
    akka.remote.artery.canonical.port = 0
    akka.cluster.jmx.multi-mbeans-in-same-jvm = on
    akka.cluster.distributed-data.gossip-interval = 1s
    akka.loggers = ["akka.testkit.TestEventListener"]
    """)
}

class UnserializableDeltaSpec
    extends TestKit(ActorSystem("UnserializableDeltaSpec", UnserializableDeltaSpec.config))
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {
  import Replicator._
  import UnserializableDeltaSpec._

  private val system2 = ActorSystem(system.name, system.settings.config)

  override def afterAll(): Unit = {
    shutdown(system2)
    shutdown(system)
  }

  private def elements(sys: ActorSystem): Set[String] = {
    val probe = TestProbe()(sys)
    DistributedData(sys).replicator.tell(Get(TestKey, ReadLocal), probe.ref)
    probe.expectMsgType[GetSuccess[TestData]].dataValue.elements
  }

  "Replicator" must {
    "keep running and use full state gossip when a delta can't be serialized" in {
      val probe = TestProbe()
      val replicator = DistributedData(system).replicator
      DistributedData(system2).replicator

      Cluster(system).join(Cluster(system).selfAddress)
      Cluster(system2).join(Cluster(system).selfAddress)
      List(system, system2).foreach { sys =>
        val sysProbe = TestProbe()(sys)
        sysProbe.within(20.seconds) {
          sysProbe.awaitAssert {
            DistributedData(sys).replicator.tell(GetReplicaCount, sysProbe.ref)
            sysProbe.expectMsg(1.second, ReplicaCount(2))
          }
        }
      }

      EventFilter.warning(start = "Couldn't serialize delta of [test]", occurrences = 1).intercept {
        replicator.tell(Update(TestKey, TestData(Set.empty), WriteLocal)(_.add("a")), probe.ref)
        probe.expectMsg(UpdateSuccess(TestKey, None))
      }

      // would have been lost if the replicator had been restarted
      elements(system) should ===(Set("a"))

      probe.within(15.seconds) {
        probe.awaitAssert {
          elements(system2) should ===(Set("a"))
        }
      }
      elements(system) should ===(Set("a"))
    }
  }
}
