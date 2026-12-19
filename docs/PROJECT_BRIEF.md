# SAFE Geocoding Pipeline · Research brief

**The question** · Given the address in a company record, what location
does the evidence support, and at what level of precision?

For example, a search can identify the right street yet return a point
halfway along it. A street-level analysis may still be possible. Measuring
distance from that point to a particular building would be misleading.

## What a result should tell you

Each source row stays in the output, including incomplete addresses. The
pipeline keeps the original text, the search variants, the returned candidates
and the reasons for the decision. It assesses the strength of the address
match separately from the reliability of the coordinate. An ambiguous row
can remain unresolved.

We accept the supplied company and its association with the address as
given. A different office label cannot change a match. A conflicting house
number can. See the [scope decision](DECISIONS.md#d094--geocode-the-supplied-address).

## What is available

- **Research benchmark** · Cleaning and request planning are accepted
  through the Stage 12A catalogue. The 35,000 DEVELOPMENT records produced
  105,805 distinct planned requests. The 15,000 HOLDOUT rows stay sealed.
- **Production** · The team verified inventory and ingestion for 1,411 files
  and 141,048,582 rows. Later production stages remain open.
- **Software demonstration** · You can [follow a fictional result](INSPECTING_RESULTS.md#one-synthetic-record)
  or [run the example](../README.md#offline-quickstart). The example
  illustrates how decisions work. Real geocoding accuracy remains unmeasured.

Use the [handover](../HANDOVER.md) for what remains before release and
[sanitized reports](../reports/README.md) for figures you can discuss.
Keep real addresses, identifiers and row-level results in the
[controlled environment](PRIVACY_AND_SECURITY.md).
