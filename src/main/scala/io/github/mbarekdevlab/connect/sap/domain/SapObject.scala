package io.github.mbarekdevlab.connect.sap.domain

/** Logical SAP business objects supported by the source connector.
  *
  * Maps each logical name to its canonical SAP table / IDoc message type so
  * downstream BI consumers and topic routing stay decoupled from raw RFC names.
  */
enum SapObject(val code: String, val sapTable: String, val idocType: String, val defaultTopicSuffix: String):
  case SalesOrder extends SapObject("SALES_ORDER", "VBAK", "ORDERS05", "sales-orders")
  case BusinessPartner extends SapObject("BUSINESS_PARTNER", "BUT000", "DEBMAS07", "business-partners")
  case Material extends SapObject("MATERIAL", "MARA", "MATMAS05", "materials")

object SapObject:
  def fromCode(raw: String): Either[String, SapObject] =
    val normalized = Option(raw).map(_.trim.toUpperCase).getOrElse("")
    values.find(_.code == normalized).toRight(
      s"Unsupported SAP object '$raw'. Allowed values: ${values.map(_.code).mkString(", ")}"
    )

  val allCodes: List[String] = values.map(_.code).toList
