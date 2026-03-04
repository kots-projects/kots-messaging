package kots.messaging.amqp

import munit.FunSuite

import java.util.{ArrayList, HashMap}

final class AmqpDeathCountSuite extends FunSuite {

  private def entry(reason: String, count: Long): HashMap[String, AnyRef] = {
    val death = new HashMap[String, AnyRef]()
    death.put("reason", reason)
    death.put("count", java.lang.Long.valueOf(count))
    death
  }

  private def table(entries: HashMap[String, AnyRef]*): java.util.Map[String, AnyRef] = {
    val deaths = new ArrayList[AnyRef]()
    entries.foreach(deaths.add)
    val headers = new HashMap[String, AnyRef]()
    headers.put("x-death", deaths)
    headers
  }

  test("a message the broker never dead-lettered has no deaths") {
    assertEquals(AmqpBroker.deathCount(None), 0)
    assertEquals(AmqpBroker.deathCount(Some(new HashMap[String, AnyRef]())), 0)
  }

  test("rejections are counted from the broker's own record") {
    assertEquals(AmqpBroker.deathCount(Some(table(entry("rejected", 3)))), 3)
  }

  test("expiry in the loop is not a rejection") {
    assertEquals(AmqpBroker.deathCount(Some(table(entry("rejected", 2), entry("expired", 2)))), 2)
  }
}
