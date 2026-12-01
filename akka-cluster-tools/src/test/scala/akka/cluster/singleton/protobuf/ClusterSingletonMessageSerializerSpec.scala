/*
 * Copyright (C) 2015-2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.cluster.singleton.protobuf

import akka.actor.ExtendedActorSystem
import akka.cluster.singleton.ClusterSingletonManager.Internal.HandOverDone
import akka.cluster.singleton.ClusterSingletonManager.Internal.HandOverInProgress
import akka.cluster.singleton.ClusterSingletonManager.Internal.HandOverToMe
import akka.cluster.singleton.ClusterSingletonManager.Internal.TakeOverFromMe
import akka.testkit.AkkaSpec

class ClusterSingletonMessageSerializerSpec extends AkkaSpec {

  val serializer = new ClusterSingletonMessageSerializer(system.asInstanceOf[ExtendedActorSystem])

  def checkSerialization(obj: AnyRef): Unit = {
    val blob = serializer.toBinary(obj)
    val ref = serializer.fromBinary(blob, serializer.manifest(obj))
    ref should ===(obj)
  }

  "ClusterSingletonMessages" must {

    "be serializable" in {
      checkSerialization(HandOverDone(handedOver = Some(true), uid = Some(-1234567890123L)))
      checkSerialization(HandOverDone(handedOver = Some(false), uid = Some(1234567890123L)))
      checkSerialization(HandOverDone(handedOver = None, uid = None))
      checkSerialization(HandOverInProgress)
      checkSerialization(HandOverToMe)
      checkSerialization(TakeOverFromMe(uid = Some(-1234567890123L)))
      checkSerialization(TakeOverFromMe(uid = None))
    }

    "deserialize HandOverDone from an earlier version, with an empty payload" in {
      val done = HandOverDone(handedOver = Some(true), uid = Some(17L))
      serializer.fromBinary(Array.empty[Byte], serializer.manifest(done)) should ===(HandOverDone(None, None))
    }

    "deserialize TakeOverFromMe from an earlier version, with an empty payload" in {
      val takeOver = TakeOverFromMe(uid = Some(17L))
      serializer.fromBinary(Array.empty[Byte], serializer.manifest(takeOver)) should ===(TakeOverFromMe(None))
    }
  }
}
