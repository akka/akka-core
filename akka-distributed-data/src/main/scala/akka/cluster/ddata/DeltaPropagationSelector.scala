/*
 * Copyright (C) 2017-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.cluster.ddata

import java.nio.charset.StandardCharsets

import scala.collection.immutable
import scala.collection.immutable.TreeMap

import akka.actor.Address
import akka.annotation.InternalApi
import akka.cluster.UniqueAddress
import akka.cluster.ddata.Key.KeyId
import akka.cluster.ddata.Replicator.Internal.DeltaPropagation
import akka.cluster.ddata.Replicator.Internal.DeltaPropagation.NoDeltaPlaceholder

/**
 * INTERNAL API: Used by the Replicator actor.
 * Extracted to separate trait to make it easy to test.
 */
@InternalApi
private[akka] trait DeltaPropagationSelector {
  import DeltaPropagationSelector.DeltaChunk

  private var _propagationCount = 0L
  def propagationCount: Long = _propagationCount
  private var deltaCounter = Map.empty[KeyId, Long]
  private var deltaEntries = Map.empty[KeyId, TreeMap[Long, ReplicatedData]]
  private var deltaSentToNode = Map.empty[KeyId, Map[UniqueAddress, Long]]
  private var deltaNodeRoundRobinCounter = 0L

  def gossipIntervalDivisor: Int

  def allNodes: Vector[UniqueAddress]

  def createDeltaPropagation(deltas: Map[KeyId, (ReplicatedData, Long, Long)]): DeltaPropagation

  def maxDeltaSize: Int

  /**
   * Max size in bytes of the deltas in one `DeltaPropagation` message. The deltas to a node are split into
   * several messages if they don't fit in one. Evaluated once for each propagation tick.
   */
  def maxDeltaPropagationSize: Int

  /**
   * Estimated size in bytes of the delta for the key, as included in a `DeltaPropagation` message.
   * `Int.MaxValue` if the size can't be determined, e.g. because the delta can't be serialized, and then
   * the delta is not sent and full state gossip is used instead.
   */
  def estimatedDeltaSize(key: KeyId, delta: ReplicatedData): Int

  def currentVersion(key: KeyId): Long = deltaCounter.get(key) match {
    case Some(v) => v
    case None    => 0L
  }

  def update(key: KeyId, delta: ReplicatedData): Unit = {
    // bump the counter for each update
    val version = deltaCounter.get(key) match {
      case Some(c) => c + 1
      case None    => 1L
    }
    deltaCounter = deltaCounter.updated(key, version)

    val deltaEntriesForKey = deltaEntries.get(key) match {
      case Some(m) => m
      case None    => TreeMap.empty[Long, ReplicatedData]
    }

    deltaEntries = deltaEntries.updated(key, deltaEntriesForKey.updated(version, delta))
  }

  def delete(key: KeyId): Unit = {
    deltaEntries -= key
    deltaCounter -= key
    deltaSentToNode -= key
  }

  def nodesSliceSize(allNodesSize: Int): Int = {
    // 2 - 10 nodes
    math.min(math.max((allNodesSize / gossipIntervalDivisor) + 1, 2), math.min(allNodesSize, 10))
  }

  def collectPropagations(): Map[UniqueAddress, immutable.Seq[DeltaPropagation]] = {
    _propagationCount += 1
    val all = allNodes
    if (all.isEmpty)
      Map.empty
    else {
      // For each tick we pick a few nodes in round-robin fashion, 2 - 10 nodes for each tick.
      // Normally the delta is propagated to all nodes within the gossip tick, so that
      // full state gossip is not needed.
      val sliceSize = nodesSliceSize(all.size)
      val slice = {
        if (all.size <= sliceSize)
          all
        else {
          val i = (deltaNodeRoundRobinCounter % all.size).toInt
          val first = all.slice(i, i + sliceSize)
          if (first.size == sliceSize) first
          else first ++ all.take(sliceSize - first.size)
        }
      }
      deltaNodeRoundRobinCounter += sliceSize

      val maxSize = maxDeltaPropagationSize
      var result = Map.empty[UniqueAddress, immutable.Seq[DeltaPropagation]]

      // in most cases the delta group merging will be the same for each node,
      // so we cache the merged results and their sizes
      var cache = Map.empty[(KeyId, Long, Long), (ReplicatedData, Int)]

      def mergedGroup(key: KeyId, entries: TreeMap[Long, ReplicatedData]): (ReplicatedData, Int) = {
        val cacheKey = (key, entries.firstKey, entries.lastKey)
        cache.get(cacheKey) match {
          case Some(groupAndSize) => groupAndSize
          case None =>
            val reduced = entries.valuesIterator.reduceLeft { (d1, d2) =>
              val merged = d2 match {
                case NoDeltaPlaceholder => NoDeltaPlaceholder
                case _                  =>
                  // this is fine also if d1 is a NoDeltaPlaceholder
                  d1.merge(d2.asInstanceOf[d1.T])
              }
              merged match {
                case s: ReplicatedDeltaSize if s.deltaSize >= maxDeltaSize =>
                  // discard too large deltas
                  NoDeltaPlaceholder
                case _ => merged
              }
            }
            // also check the size when there is only one entry, since reduceLeft doesn't apply
            // the function then
            val group = reduced match {
              case s: ReplicatedDeltaSize if s.deltaSize >= maxDeltaSize => NoDeltaPlaceholder
              case _                                                     => reduced
            }
            val size = if (group == NoDeltaPlaceholder) 0 else estimatedDeltaSize(key, group)
            val groupAndSize = (group, size)
            cache = cache.updated(cacheKey, groupAndSize)
            groupAndSize
        }
      }

      // The deltas for a key are split into chunks of consecutive versions if they are too large to be
      // sent in one message. The receiving node applies the chunks in order, since causal delivery is
      // only about not missing any version in between.
      def chunks(key: KeyId, entries: TreeMap[Long, ReplicatedData]): Vector[DeltaChunk] = {
        val (group, size) = mergedGroup(key, entries)
        if (size <= maxSize)
          Vector(DeltaChunk(key, group, entries.firstKey, entries.lastKey, size))
        else if (entries.size == 1 || size == Int.MaxValue)
          // a single too large delta, or the size is unknown, full state gossip will be used instead
          Vector(DeltaChunk(key, NoDeltaPlaceholder, entries.firstKey, entries.lastKey, 0))
        else {
          val (first, second) = entries.splitAt(entries.size / 2)
          chunks(key, first) ++ chunks(key, second)
        }
      }

      slice.foreach { node =>
        // collect the deltas that have not already been sent to the node and merge
        // them into delta groups
        var deltas = Vector.empty[DeltaChunk]
        deltaEntries.foreach {
          case (key, entries) =>
            val deltaSentToNodeForKey = deltaSentToNode.getOrElse(key, TreeMap.empty[UniqueAddress, Long])
            val j = deltaSentToNodeForKey.getOrElse(node, 0L)
            val deltaEntriesAfterJ = deltaEntriesAfter(entries, j)
            if (deltaEntriesAfterJ.nonEmpty) {
              deltas ++= chunks(key, deltaEntriesAfterJ)
              deltaSentToNode =
                deltaSentToNode.updated(key, deltaSentToNodeForKey.updated(node, deltaEntriesAfterJ.lastKey))
            }
        }

        if (deltas.nonEmpty) {
          // Important to include the pruning state in the deltas. For example if the delta is based
          // on an entry that has been pruned but that has not yet been performed on the target node.
          val deltaPropagations = splitIntoMessages(deltas, maxSize).map(createDeltaPropagation)
          result = result.updated(node, deltaPropagations)
        }
      }

      result
    }
  }

  /**
   * Pack the deltas into as few messages as possible without exceeding `maxDeltaPropagationSize`.
   * Chunks of the same key are kept in order, in separate messages.
   */
  private def splitIntoMessages(
      deltas: Vector[DeltaChunk],
      maxSize: Int): Vector[Map[KeyId, (ReplicatedData, Long, Long)]] = {
    var messages = Vector.empty[Map[KeyId, (ReplicatedData, Long, Long)]]
    var current = Map.empty[KeyId, (ReplicatedData, Long, Long)]
    var currentSize = 0L
    deltas.foreach { chunk =>
      if (current.nonEmpty && (current.contains(chunk.key) || currentSize + chunk.size > maxSize)) {
        messages :+= current
        current = Map.empty
        currentSize = 0L
      }
      current = current.updated(chunk.key, (chunk.delta, chunk.fromSeqNr, chunk.toSeqNr))
      currentSize += chunk.size
    }
    if (current.nonEmpty)
      messages :+= current
    messages
  }

  private def deltaEntriesAfter(entries: TreeMap[Long, ReplicatedData], version: Long): TreeMap[Long, ReplicatedData] =
    entries.rangeFrom(version) match {
      case ntrs if ntrs.isEmpty             => ntrs
      case ntrs if ntrs.firstKey == version => ntrs.tail // exclude first, i.e. version j that was already sent
      case ntrs                             => ntrs
    }

  def hasDeltaEntries(key: KeyId): Boolean = {
    deltaEntries.get(key) match {
      case Some(m) => m.nonEmpty
      case None    => false
    }
  }

  private def findSmallestVersionPropagatedToAllNodes(key: KeyId, all: Vector[UniqueAddress]): Long = {
    deltaSentToNode.get(key) match {
      case None => 0L
      case Some(deltaSentToNodeForKey) =>
        if (deltaSentToNodeForKey.isEmpty) 0L
        else if (all.exists(node => !deltaSentToNodeForKey.contains(node))) 0L
        else deltaSentToNodeForKey.valuesIterator.min
    }
  }

  def cleanupDeltaEntries(): Unit = {
    val all = allNodes
    if (all.isEmpty)
      deltaEntries = Map.empty
    else {
      deltaEntries = deltaEntries.map {
        case (key, entries) =>
          val minVersion = findSmallestVersionPropagatedToAllNodes(key, all)

          val deltaEntriesAfterMin = deltaEntriesAfter(entries, minVersion)

          // TODO perhaps also remove oldest when deltaCounter is too far ahead (e.g. 10 cycles)

          key -> deltaEntriesAfterMin
      }
    }
  }

  def cleanupRemovedNode(address: UniqueAddress): Unit = {
    deltaSentToNode = deltaSentToNode.map {
      case (key, deltaSentToNodeForKey) =>
        key -> (deltaSentToNodeForKey - address)
    }
  }
}

/**
 * INTERNAL API
 */
@InternalApi
private[akka] object DeltaPropagationSelector {
  final case class DeltaChunk(key: KeyId, delta: ReplicatedData, fromSeqNr: Long, toSeqNr: Long, size: Int)

  /**
   * Max size in bytes of the deltas in one `DeltaPropagation` message, for it to fit in `maxFrameSize`.
   *
   * The sizes don't have to be exact, rather err on too small messages. Until the compression tables
   * have been advertised the Artery envelope contains the sender and recipient as literal actor paths,
   * and the recipient ActorSelection also contains the path elements. DeltaPropagation contains the
   * address of this node. The remaining margin is for the fixed fields of the envelope and messages.
   */
  def maxPropagationSize(
      maxFrameSize: Int,
      selfAddress: Address,
      otherAddresses: Iterator[Address],
      replicatorPath: String): Int = {
    val maxAddressSize =
      otherAddresses.map(a => utf8Length(a.toString)).foldLeft(utf8Length(selfAddress.toString))(math.max)
    maxFrameSize - 256 - 3 * maxAddressSize - 2 * utf8Length(replicatorPath)
  }

  def utf8Length(s: String): Int = s.getBytes(StandardCharsets.UTF_8).length
}
