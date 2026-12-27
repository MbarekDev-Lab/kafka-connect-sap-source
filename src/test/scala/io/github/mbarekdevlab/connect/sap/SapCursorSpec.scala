package io.github.mbarekdevlab.connect.sap

import io.github.mbarekdevlab.connect.sap.domain.{SapCursor, SapObject}
import java.util.{HashMap => JHashMap, Map => JMap}
import org.scalacheck.Gen
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

final class SapCursorSpec extends AnyFunSuite with Matchers with ScalaCheckPropertyChecks:

  private val cursorGen: Gen[SapCursor] =
    for
      ts <- Gen.chooseNum(0L, Long.MaxValue / 2)
      id <- Gen.alphaNumStr.map(s => s"DOC-$s")
    yield SapCursor(ts, id)

  test("round-trip serialization through Connect offset map preserves cursor (property)"):
    forAll(cursorGen) { cursor =>
      val decoded = SapCursor.fromOffsetMap(cursor.toOffsetMap)
      decoded shouldBe Right(Some(cursor))
    }

  test("composite cursor ordering is strictly total and breaks timestamp ties by docId (property)"):
    forAll(cursorGen, cursorGen) { (a, b) =>
      val ord = summon[Ordering[SapCursor]]
      math.signum(ord.compare(a, b)) shouldBe -math.signum(ord.compare(b, a))

      if a.updatedAtEpochMs == b.updatedAtEpochMs then
        math.signum(ord.compare(a, b)) shouldBe math.signum(a.docId.compareTo(b.docId))
      else
        math.signum(ord.compare(a, b)) shouldBe math.signum(java.lang.Long.compare(a.updatedAtEpochMs, b.updatedAtEpochMs))
    }

  test("fromOffsetMap returns Right(None) on null or empty offset map"):
    SapCursor.fromOffsetMap(null) shouldBe Right(None)
    SapCursor.fromOffsetMap(new JHashMap[String, Object]()) shouldBe Right(None)

  test("fromOffsetMap parses numeric strings defensively"):
    val raw: JMap[String, Object] = JMap.of(
      SapCursor.UpdatedAtKey, "1735689600000",
      SapCursor.DocIdKey, "VBAK-00000007"
    )
    SapCursor.fromOffsetMap(raw) shouldBe Right(Some(SapCursor(1735689600000L, "VBAK-00000007")))

  test("fromOffsetMap rejects negative timestamps, missing fields, and wrong types"):
    val negative = JMap.of[String, Object](
      SapCursor.UpdatedAtKey, Long.box(-1L),
      SapCursor.DocIdKey, "VBAK-1"
    )
    SapCursor.fromOffsetMap(negative).isLeft shouldBe true

    val missingDocId = JMap.of[String, Object](SapCursor.UpdatedAtKey, Long.box(10L))
    SapCursor.fromOffsetMap(missingDocId).isLeft shouldBe true

    val badType = JMap.of[String, Object](
      SapCursor.UpdatedAtKey, java.lang.Boolean.TRUE,
      SapCursor.DocIdKey, "VBAK-1"
    )
    SapCursor.fromOffsetMap(badType).isLeft shouldBe true

  test("sourcePartition uniquely scopes SID, client, and logical SAP object"):
    val p1 = SapCursor.sourcePartition("PRD", "100", SapObject.SalesOrder)
    val p2 = SapCursor.sourcePartition("PRD", "200", SapObject.SalesOrder)
    val p3 = SapCursor.sourcePartition("PRD", "100", SapObject.Material)
    p1 should not be p2
    p1 should not be p3
    p1.get("sap_object") shouldBe "SALES_ORDER"

  test("sourcePartition and toOffsetMap preserve deterministic sorted key order across JVM restarts"):
    val partitionKeys = new java.util.ArrayList[String](
      SapCursor.sourcePartition("DEV", "100", SapObject.SalesOrder).keySet()
    )
    partitionKeys shouldBe java.util.List.of("sap_client", "sap_object", "sap_system_id")

    val offsetKeys = new java.util.ArrayList[String](
      SapCursor(1735689600000L, "VBAK-00000001").toOffsetMap.keySet()
    )
    offsetKeys shouldBe java.util.List.of(SapCursor.DocIdKey, SapCursor.UpdatedAtKey)
