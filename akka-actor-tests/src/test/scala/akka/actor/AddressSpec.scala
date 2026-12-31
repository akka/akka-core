/*
 * Copyright (C) 2025 Lightbend Inc. <https://www.lightbend.com>
 */

package akka.actor

import scala.collection.immutable.SortedSet

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class AddressSpec extends AnyWordSpec with Matchers {

  "Address ordering" must {

    // in the expected order: by protocol, system, host and port
    val sortedAddresses = List(
      Address("akka", "sys1"),
      Address("akka", "sys1", "host1", 2552),
      Address("akka", "sys1", "host1", 2553),
      Address("akka", "sys1", "host2", 2552),
      Address("akka", "sys2"),
      Address("akka.tcp", "akka"),
      Address("akka.tcp", "sys1"),
      Address("akka.tcp", "sys1", "host1", 2552),
      Address("other", "a"))

    "sort addresses by protocol, system, host and port" in {
      sortedAddresses.reverse.sorted should ===(sortedAddresses)
      Address.addressOrdering.compare(Address("akka", "sys"), Address("akka.tcp", "sys")) should be < 0
      Address.addressOrdering.compare(Address("akka.tcp", "sys"), Address("akka", "sys")) should be > 0
      Address.addressOrdering.compare(Address("b", "a"), Address("a", "b")) should be > 0
    }

    "be consistent with equals" in {
      for (a <- sortedAddresses; b <- sortedAddresses) {
        withClue(s"$a compared with $b: ") {
          val result = Address.addressOrdering.compare(a, b)
          Integer.signum(result) should ===(-Integer.signum(Address.addressOrdering.compare(b, a)))
          (result == 0) should ===(a == b)
        }
      }
      SortedSet(sortedAddresses: _*).toList should ===(sortedAddresses)
    }
  }
}
