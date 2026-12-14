/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.remote.serialization

import java.util.concurrent.atomic.AtomicBoolean

import scala.annotation.nowarn

import com.typesafe.config.ConfigFactory

import akka.actor.Actor
import akka.actor.Deploy
import akka.actor.IndirectActorProducer
import akka.actor.Props
import akka.remote.DaemonMsgCreate
import akka.remote.NotAllowedClassRemoteDeploymentAttemptException
import akka.serialization.SerializationExtension
import akka.testkit.AkkaSpec

object DaemonMsgCreateSerializerSettingsSpec {
  val constructed = new AtomicBoolean(false)

  class EmptyActor extends Actor {
    def receive = Actor.emptyBehavior
  }

  class Producer(@nowarn("msg=never used") label: String) extends IndirectActorProducer {
    constructed.set(true)
    override def produce(): Actor = new EmptyActor
    override def actorClass: Class[_ <: Actor] = classOf[EmptyActor]
  }

  def config(extra: String) = ConfigFactory.parseString(s"""
    akka.actor.provider = remote
    akka.remote.artery.canonical.port = 0
    $extra
    """).withFallback(AkkaSpec.testConf)
}

import DaemonMsgCreateSerializerSettingsSpec._

class DaemonMsgCreateSerializerUntrustedSpec extends AkkaSpec(config("akka.remote.artery.untrusted-mode = on")) {
  "DaemonMsgCreateSerializer in untrusted mode" must {
    "not instantiate IndirectActorProducer when deserializing" in {
      val ser = SerializationExtension(system)
      val bytes =
        ser.serialize(DaemonMsgCreate(Props(classOf[Producer], "x"), Deploy.local, "/remote/x", testActor)).get
      constructed.set(false)
      intercept[SecurityException] { ser.deserialize(bytes, 3, "").get }
      constructed.get should ===(false)
    }
  }
}

class DaemonMsgCreateSerializerAllowListSpec
    extends AkkaSpec(
      config(
        """
      akka.remote.deployment.enable-allow-list = on
      akka.remote.deployment.allowed-actor-classes = ["akka.remote.serialization.DaemonMsgCreateSerializerSettingsSpec.EmptyActor"]
      """)) {
  "DaemonMsgCreateSerializer with allow-list" must {
    "not instantiate IndirectActorProducer that is not allow-listed" in {
      val ser = SerializationExtension(system)
      val bytes =
        ser.serialize(DaemonMsgCreate(Props(classOf[Producer], "x"), Deploy.local, "/remote/x", testActor)).get
      constructed.set(false)
      intercept[NotAllowedClassRemoteDeploymentAttemptException] { ser.deserialize(bytes, 3, "").get }
      constructed.get should ===(false)
    }
    "deserialize allow-listed actor class" in {
      val ser = SerializationExtension(system)
      val bytes = ser.serialize(DaemonMsgCreate(Props(classOf[EmptyActor]), Deploy.local, "/remote/x", testActor)).get
      ser.deserialize(bytes, 3, "").get shouldBe a[DaemonMsgCreate]
    }
  }
}
