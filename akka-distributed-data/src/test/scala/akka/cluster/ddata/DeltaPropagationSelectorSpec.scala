/*
 * Copyright (C) 2017-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.cluster.ddata

import org.scalactic.TypeCheckedTripleEquals
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import akka.actor.Address
import akka.cluster.UniqueAddress
import akka.cluster.ddata.Key.KeyId
import akka.cluster.ddata.Replicator.Internal.DataEnvelope
import akka.cluster.ddata.Replicator.Internal.Delta
import akka.cluster.ddata.Replicator.Internal.DeltaPropagation
import akka.cluster.ddata.Replicator.Internal.DeltaPropagation.NoDeltaPlaceholder

object DeltaPropagationSelectorSpec {
  class TestSelector(val selfUniqueAddress: UniqueAddress, override val allNodes: Vector[UniqueAddress])
      extends DeltaPropagationSelector {
    override val gossipIntervalDivisor = 5
    override def createDeltaPropagation(deltas: Map[KeyId, (ReplicatedData, Long, Long)]): DeltaPropagation =
      DeltaPropagation(selfUniqueAddress, false, deltas.map {
        case (key, (d, fromSeqNr, toSeqNr)) => (key, Delta(DataEnvelope(d), fromSeqNr, toSeqNr))
      })
    override def maxDeltaSize: Int = 10
    override def maxDeltaPropagationSize: Int = Int.MaxValue
    override def estimatedDeltaSize(key: KeyId, delta: ReplicatedData): Int = delta match {
      case g: GSet[_] => 10 * g.size
      case _          => 10
    }
  }

  val deltaA = GSet.empty[String] + "a"
  val deltaB = GSet.empty[String] + "b"
  val deltaC = GSet.empty[String] + "c"
}

class DeltaPropagationSelectorSpec extends AnyWordSpec with Matchers with TypeCheckedTripleEquals {
  import DeltaPropagationSelectorSpec._
  val selfUniqueAddress = UniqueAddress(Address("akka", "Sys", "localhost", 4999), 17L)
  val nodes = (2500 until 2600).map(n => UniqueAddress(Address("akka", "Sys", "localhost", n), 17L)).toVector

  "DeltaPropagationSelector" must {
    "collect none when no nodes" in {
      val selector = new TestSelector(selfUniqueAddress, Vector.empty)
      selector.update("A", deltaA)
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
      selector.cleanupDeltaEntries()
      selector.hasDeltaEntries("A") should ===(false)
    }

    "collect 1 when one node" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(1))
      selector.update("A", deltaA)
      selector.update("B", deltaB)
      selector.cleanupDeltaEntries()
      selector.hasDeltaEntries("A") should ===(true)
      selector.hasDeltaEntries("B") should ===(true)
      val expected =
        DeltaPropagation(
          selfUniqueAddress,
          false,
          Map("A" -> Delta(DataEnvelope(deltaA), 1L, 1L), "B" -> Delta(DataEnvelope(deltaB), 1L, 1L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected)))
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
      selector.cleanupDeltaEntries()
      selector.hasDeltaEntries("A") should ===(false)
      selector.hasDeltaEntries("B") should ===(false)
    }

    "collect 2+1 when three nodes" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(3))
      selector.update("A", deltaA)
      selector.update("B", deltaB)
      val expected =
        DeltaPropagation(
          selfUniqueAddress,
          false,
          Map("A" -> Delta(DataEnvelope(deltaA), 1L, 1L), "B" -> Delta(DataEnvelope(deltaB), 1L, 1L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected), nodes(1) -> Vector(expected)))
      selector.cleanupDeltaEntries()
      selector.hasDeltaEntries("A") should ===(true)
      selector.hasDeltaEntries("B") should ===(true)
      selector.collectPropagations() should ===(Map(nodes(2) -> Vector(expected)))
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
      selector.cleanupDeltaEntries()
      selector.hasDeltaEntries("A") should ===(false)
      selector.hasDeltaEntries("B") should ===(false)
    }

    "keep track of deltas per node" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(3))
      selector.update("A", deltaA)
      selector.update("B", deltaB)
      val expected1 =
        DeltaPropagation(
          selfUniqueAddress,
          false,
          Map("A" -> Delta(DataEnvelope(deltaA), 1L, 1L), "B" -> Delta(DataEnvelope(deltaB), 1L, 1L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected1), nodes(1) -> Vector(expected1)))
      // new update before previous was propagated to all nodes
      selector.update("C", deltaC)
      val expected2 = DeltaPropagation(
        selfUniqueAddress,
        false,
        Map(
          "A" -> Delta(DataEnvelope(deltaA), 1L, 1L),
          "B" -> Delta(DataEnvelope(deltaB), 1L, 1L),
          "C" -> Delta(DataEnvelope(deltaC), 1L, 1L)))
      val expected3 =
        DeltaPropagation(selfUniqueAddress, false, Map("C" -> Delta(DataEnvelope(deltaC), 1L, 1L)))
      selector.collectPropagations() should ===(Map(nodes(2) -> Vector(expected2), nodes(0) -> Vector(expected3)))
      selector.cleanupDeltaEntries()
      selector.hasDeltaEntries("A") should ===(false)
      selector.hasDeltaEntries("B") should ===(false)
      selector.hasDeltaEntries("C") should ===(true)
      selector.collectPropagations() should ===(Map(nodes(1) -> Vector(expected3)))
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
      selector.cleanupDeltaEntries()
      selector.hasDeltaEntries("C") should ===(false)
    }

    "bump version for each update" in {
      val delta1 = GSet.empty[String] + "a1"
      val delta2 = GSet.empty[String] + "a2"
      val delta3 = GSet.empty[String] + "a3"
      val selector = new TestSelector(selfUniqueAddress, nodes.take(1))
      selector.update("A", delta1)
      selector.currentVersion("A") should ===(1L)
      selector.update("A", delta2)
      selector.currentVersion("A") should ===(2L)
      val expected1 =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(delta1.merge(delta2)), 1L, 2L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected1)))
      selector.update("A", delta3)
      selector.currentVersion("A") should ===(3L)
      val expected2 =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(delta3), 3L, 3L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected2)))
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
    }

    "merge deltas" in {
      val delta1 = GSet.empty[String] + "a1"
      val delta2 = GSet.empty[String] + "a2"
      val delta3 = GSet.empty[String] + "a3"
      val selector = new TestSelector(selfUniqueAddress, nodes.take(3)) {
        override def nodesSliceSize(allNodesSize: Int): Int = 1
      }
      selector.update("A", delta1)
      val expected1 =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(delta1), 1L, 1L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected1)))

      selector.update("A", delta2)
      val expected2 =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(delta1.merge(delta2)), 1L, 2L)))
      selector.collectPropagations() should ===(Map(nodes(1) -> Vector(expected2)))

      selector.update("A", delta3)
      val expected3 = DeltaPropagation(
        selfUniqueAddress,
        false,
        Map("A" -> Delta(DataEnvelope(delta1.merge(delta2).merge(delta3)), 1L, 3L)))
      selector.collectPropagations() should ===(Map(nodes(2) -> Vector(expected3)))

      val expected4 =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(delta2.merge(delta3)), 2L, 3L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected4)))

      val expected5 =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(delta3), 3L, 3L)))
      selector.collectPropagations() should ===(Map(nodes(1) -> Vector(expected5)))

      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
    }

    "discard too large deltas" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(3)) {
        override def nodesSliceSize(allNodesSize: Int): Int = 1
      }
      var data = PNCounterMap.empty[String]
      (1 to 1000).foreach { n =>
        val d = data.resetDelta.increment(selfUniqueAddress, (n % 2).toString, 1)
        selector.update("A", d.delta.get)
        data = d
      }
      val expected =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(NoDeltaPlaceholder), 1L, 1000L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected)))
    }

    "discard too large delta from a single update" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(3)) {
        override def nodesSliceSize(allNodesSize: Int): Int = 1
      }
      val elements = (1 to 20).map(_.toString)
      val data = elements.foldLeft(ORSet.empty[String])(_.add(selfUniqueAddress, _)).resetDelta
      // removals are not merged, so this is a DeltaGroup of 20 ops from one update
      val removed = elements.foldLeft(data)(_.remove(selfUniqueAddress, _))
      removed.delta.get.asInstanceOf[ReplicatedDeltaSize].deltaSize should ===(20)
      selector.update("A", removed.delta.get)
      val expected =
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(NoDeltaPlaceholder), 1L, 1L)))
      selector.collectPropagations() should ===(Map(nodes(0) -> Vector(expected)))
    }

    "not send deltas when their size can't be determined" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(1)) {
        override def maxDeltaPropagationSize: Int = 25
        override def estimatedDeltaSize(key: KeyId, delta: ReplicatedData): Int =
          if (key == "A") Int.MaxValue else super.estimatedDeltaSize(key, delta)
      }
      selector.update("A", deltaA)
      selector.update("A", deltaB)
      selector.update("B", deltaB)
      // A is not split into chunks, since the size of each chunk would be unknown too
      val expected = Vector(
        DeltaPropagation(
          selfUniqueAddress,
          false,
          Map("A" -> Delta(DataEnvelope(NoDeltaPlaceholder), 1L, 2L), "B" -> Delta(DataEnvelope(deltaB), 1L, 1L))))
      selector.collectPropagations() should ===(Map(nodes(0) -> expected))
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
    }

    "split deltas of different keys into several messages when too large" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(1)) {
        override def maxDeltaPropagationSize: Int = 25
      }
      selector.update("A", deltaA)
      selector.update("B", deltaB)
      selector.update("C", deltaC)
      val result = selector.collectPropagations()
      result.keySet should ===(Set(nodes(0)))
      val messages = result(nodes(0))
      messages.map(_.deltas.size) should ===(Vector(2, 1))
      messages.flatMap(_.deltas.keys).toSet should ===(Set("A", "B", "C"))
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
    }

    "split deltas of one key into chunks of consecutive versions when too large" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(1)) {
        override def maxDeltaPropagationSize: Int = 25
      }
      val deltaD = GSet.empty[String] + "d"
      selector.update("A", deltaA)
      selector.update("A", deltaB)
      selector.update("A", deltaC)
      selector.update("A", deltaD)
      selector.update("B", deltaB)
      val expected = Vector(
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(deltaA.merge(deltaB)), 1L, 2L))),
        // B doesn't fit together with the second chunk of A
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(deltaC.merge(deltaD)), 3L, 4L))),
        DeltaPropagation(selfUniqueAddress, false, Map("B" -> Delta(DataEnvelope(deltaB), 1L, 1L))))
      selector.collectPropagations() should ===(Map(nodes(0) -> expected))
      selector.collectPropagations() should ===(Map.empty[UniqueAddress, Seq[DeltaPropagation]])
    }

    "discard a single delta that is too large for one message" in {
      val selector = new TestSelector(selfUniqueAddress, nodes.take(1)) {
        override def maxDeltaPropagationSize: Int = 25
      }
      selector.update("A", deltaA)
      selector.update("A", deltaB + "x" + "y")
      val expected = Vector(
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(deltaA), 1L, 1L))),
        DeltaPropagation(selfUniqueAddress, false, Map("A" -> Delta(DataEnvelope(NoDeltaPlaceholder), 2L, 2L))))
      selector.collectPropagations() should ===(Map(nodes(0) -> expected))
    }

    "fill messages up to exactly the max size" in {
      // the estimated size of each delta is 10
      def messageSizes(maxSize: Int): Vector[Int] = {
        val selector = new TestSelector(selfUniqueAddress, nodes.take(1)) {
          override def maxDeltaPropagationSize: Int = maxSize
        }
        selector.update("A", deltaA)
        selector.update("B", deltaB)
        selector.collectPropagations()(nodes(0)).map(_.deltas.size).toVector
      }

      messageSizes(19) should ===(Vector(1, 1))
      messageSizes(20) should ===(Vector(2))
      messageSizes(21) should ===(Vector(2))
    }

    "split or discard the deltas of one key only when above the max size" in {
      def deltas(maxSize: Int, updates: GSet[String]*): Vector[Delta] = {
        val selector = new TestSelector(selfUniqueAddress, nodes.take(1)) {
          override def maxDeltaPropagationSize: Int = maxSize
        }
        updates.foreach(selector.update("A", _))
        selector.collectPropagations()(nodes(0)).map(_.deltas("A")).toVector
      }

      val merged = deltaA.merge(deltaB)

      // two updates, the estimated size of the merged delta is 20
      val split = Vector(Delta(DataEnvelope(deltaA), 1L, 1L), Delta(DataEnvelope(deltaB), 2L, 2L))
      val notSplit = Vector(Delta(DataEnvelope(merged), 1L, 2L))
      deltas(19, deltaA, deltaB) should ===(split)
      deltas(20, deltaA, deltaB) should ===(notSplit)
      deltas(21, deltaA, deltaB) should ===(notSplit)

      // a single update of the same size
      deltas(19, merged) should ===(Vector(Delta(DataEnvelope(NoDeltaPlaceholder), 1L, 1L)))
      deltas(20, merged) should ===(Vector(Delta(DataEnvelope(merged), 1L, 1L)))
      deltas(21, merged) should ===(Vector(Delta(DataEnvelope(merged), 1L, 1L)))
    }

    "leave room for addresses and paths in the max propagation size" in {
      val frameSize = 32 * 1024
      val path = "/system/ddataReplicator"
      val shortAddress = Address("akka", "Sys", "127.0.0.1", 2552)
      val longAddress = Address("akka", "S" * 60, "h" * 200, 2552)

      def maxSize(self: Address, others: List[Address] = Nil, path: String = path): Int =
        DeltaPropagationSelector.maxPropagationSize(frameSize, self, others.iterator, path)

      // the sender and recipient paths and the fromNode address can all be literals in the message
      def literals(address: Address, path: String): Int = 3 * address.toString.length + 2 * path.length

      maxSize(shortAddress) should be > 0
      maxSize(shortAddress) should be < (frameSize - literals(shortAddress, path))
      maxSize(longAddress) should be < (frameSize - literals(longAddress, path))

      // the longest address matters, no matter which node that has it
      maxSize(shortAddress, List(longAddress, shortAddress)) should ===(maxSize(longAddress))
      maxSize(longAddress, List(shortAddress)) should ===(maxSize(longAddress))

      val longPath = path + "/" + ("p" * 100)
      maxSize(shortAddress, path = longPath) should be < (frameSize - literals(shortAddress, longPath))
    }

    "count size of strings in UTF-8 bytes" in {
      DeltaPropagationSelector.utf8Length("abc") should ===(3)
      DeltaPropagationSelector.utf8Length("\u00e5\u20ac") should ===(5)
    }

    "calculate right slice size" in {
      val selector = new TestSelector(selfUniqueAddress, nodes)
      selector.nodesSliceSize(0) should ===(0)
      selector.nodesSliceSize(1) should ===(1)
      (2 to 9).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(2)
        }
      }
      (10 to 14).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(3)
        }
      }
      (15 to 19).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(4)
        }
      }
      (20 to 24).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(5)
        }
      }
      (25 to 29).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(6)
        }
      }
      (30 to 34).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(7)
        }
      }
      (35 to 39).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(8)
        }
      }
      (40 to 44).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(9)
        }
      }
      (45 to 200).foreach { n =>
        withClue(s"n=$n") {
          selector.nodesSliceSize(n) should ===(10)
        }
      }
    }
  }
}
