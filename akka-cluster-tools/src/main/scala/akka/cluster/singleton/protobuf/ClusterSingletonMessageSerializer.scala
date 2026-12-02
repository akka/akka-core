/*
 * Copyright (C) 2015-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.cluster.singleton.protobuf

import java.io.NotSerializableException

import akka.actor.ExtendedActorSystem
import akka.cluster.singleton.ClusterSingletonManager.Internal.HandOverDone
import akka.cluster.singleton.ClusterSingletonManager.Internal.HandOverInProgress
import akka.cluster.singleton.ClusterSingletonManager.Internal.HandOverToMe
import akka.cluster.singleton.ClusterSingletonManager.Internal.TakeOverFromMe
import akka.cluster.singleton.protobuf.msg.{ ClusterSingletonMessages => cm }
import akka.serialization.BaseSerializer
import akka.serialization.SerializerWithStringManifest

/**
 * INTERNAL API: Serializer of ClusterSingleton messages.
 * It is actually not using protobuf, but if we add more messages to
 * the ClusterSingleton we want to make protobuf representations of them.
 */
private[akka] class ClusterSingletonMessageSerializer(val system: ExtendedActorSystem)
    extends SerializerWithStringManifest
    with BaseSerializer {

  private val HandOverToMeManifest = "A"
  private val HandOverInProgressManifest = "B"
  private val HandOverDoneManifest = "C"
  private val TakeOverFromMeManifest = "D"

  private val emptyByteArray = Array.empty[Byte]

  private val fromBinaryMap = collection.immutable.HashMap[String, Array[Byte] => AnyRef](
    HandOverToMeManifest -> { _ =>
      HandOverToMe
    },
    HandOverInProgressManifest -> { _ =>
      HandOverInProgress
    },
    HandOverDoneManifest -> (bytes => handOverDoneFromBinary(bytes)),
    TakeOverFromMeManifest -> (bytes => takeOverFromMeFromBinary(bytes)))

  override def manifest(obj: AnyRef): String = obj match {
    case HandOverToMe       => HandOverToMeManifest
    case HandOverInProgress => HandOverInProgressManifest
    case _: HandOverDone    => HandOverDoneManifest
    case _: TakeOverFromMe  => TakeOverFromMeManifest
    case _ =>
      throw new IllegalArgumentException(s"Can't serialize object of type ${obj.getClass} in [${getClass.getName}]")
  }

  override def toBinary(obj: AnyRef): Array[Byte] = obj match {
    case HandOverToMe       => emptyByteArray
    case HandOverInProgress => emptyByteArray
    case m: HandOverDone    => handOverDoneToBinary(m)
    case m: TakeOverFromMe  => takeOverFromMeToBinary(m)
    case _ =>
      throw new IllegalArgumentException(s"Can't serialize object of type ${obj.getClass} in [${getClass.getName}]")
  }

  private def handOverDoneToBinary(m: HandOverDone): Array[Byte] = {
    val builder = cm.HandOverDone.newBuilder()
    m.handedOver.foreach(builder.setHandedOver)
    m.uid.foreach(builder.setUid)
    builder.build().toByteArray
  }

  // the payload is empty from earlier versions
  private def handOverDoneFromBinary(bytes: Array[Byte]): HandOverDone = {
    val m = cm.HandOverDone.parseFrom(bytes)
    HandOverDone(
      handedOver = if (m.hasHandedOver) Some(m.getHandedOver) else None,
      uid = if (m.hasUid) Some(m.getUid) else None)
  }

  private def takeOverFromMeToBinary(m: TakeOverFromMe): Array[Byte] = {
    val builder = cm.TakeOverFromMe.newBuilder()
    m.uid.foreach(builder.setUid)
    builder.build().toByteArray
  }

  // the payload is empty from earlier versions
  private def takeOverFromMeFromBinary(bytes: Array[Byte]): TakeOverFromMe = {
    val m = cm.TakeOverFromMe.parseFrom(bytes)
    TakeOverFromMe(uid = if (m.hasUid) Some(m.getUid) else None)
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef =
    fromBinaryMap.get(manifest) match {
      case Some(f) => f(bytes)
      case None =>
        throw new NotSerializableException(
          s"Unimplemented deserialization of message with manifest [$manifest] in [${getClass.getName}]")
    }

}
