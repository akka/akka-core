/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.remote.artery

import java.util.concurrent.CopyOnWriteArrayList

import scala.annotation.nowarn
import scala.jdk.CollectionConverters._

import com.typesafe.config.ConfigFactory

import akka.actor.Actor
import akka.actor.IndirectActorProducer
import akka.actor.Props
import akka.remote.NotAllowedClassRemoteDeploymentAttemptException
import akka.remote.RARP
import akka.testkit.EventFilter

object RemoteDeploymentSettingsSpec {
  // names of the threads that ran the producer constructor
  val constructedOn = new CopyOnWriteArrayList[String]

  class EmptyActor extends Actor {
    def receive = Actor.emptyBehavior
  }

  class Producer(@nowarn("msg=never used") label: String) extends IndirectActorProducer {
    constructedOn.add(Thread.currentThread().getName)
    override def produce(): Actor = new EmptyActor
    override def actorClass: Class[_ <: Actor] = classOf[EmptyActor]
  }

  def config(extra: String) = ConfigFactory.parseString(s"""
    akka.remote.use-unsafe-remote-features-outside-cluster = on
    $extra
    """).withFallback(ArterySpecSupport.defaultConfig)
}

abstract class RemoteDeploymentSettingsSpec(extra: String)
    extends ArteryMultiNodeSpec(RemoteDeploymentSettingsSpec.config(extra)) {
  import RemoteDeploymentSettingsSpec._

  def refusal: EventFilter

  "A system with restricted remote deployment" must {
    "not construct the actor producer of a remote deployment" in {
      val port = RARP(system).provider.getDefaultAddress.port.get
      val senderSystem = newRemoteSystem(
        name = Some("Sender" + system.name),
        extraConfig = Some(s"""
          akka.actor.deployment./remote-producer.remote = "akka://${system.name}@localhost:$port"
          """))
      constructedOn.clear()
      refusal.intercept {
        senderSystem.actorOf(Props(classOf[Producer], "x"), "remote-producer")
      }
      // the sender constructs its own producer once
      constructedOn.size should ===(1)
      constructedOn.asScala.filter(_.startsWith(system.name + "-")) should be(empty)
    }
  }
}

class RemoteDeploymentUntrustedSpec
    extends RemoteDeploymentSettingsSpec("akka.remote.artery.untrusted-mode = on\nakka.loglevel = DEBUG") {
  def refusal = EventFilter.debug(start = "does not accept deployments", occurrences = 1)
}

class RemoteDeploymentNotAllowListedSpec
    extends RemoteDeploymentSettingsSpec("""
      akka.remote.deployment.enable-allow-list = on
      akka.remote.deployment.allowed-actor-classes = []
      """) {
  def refusal = EventFilter[NotAllowedClassRemoteDeploymentAttemptException](occurrences = 1)
}
