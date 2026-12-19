# Official breach-notice source register

Tracker: [SemperVigil #46](https://github.com/jasondaemon/SemperVigil/issues/46). See the [acquisition and Admin design](BREACH_NOTICE_ACQUISITION.md).

- [Alabama through Maryland and District of Columbia](BREACH_NOTICE_US_EAST.md)
- [Massachusetts through Wyoming and federal HHS OCR](BREACH_NOTICE_US_WEST.md)
- [International authorities](BREACH_NOTICE_INTERNATIONAL.md)

Record each jurisdiction as verified public incident register, other public incident source, reporting-only, aggregate-only, no official public register evidenced by a bounded search, inaccessible, or unresolved. The last three are provisional findings with query scope and date. A state can have more than one authority or source. A statutory submission requirement does not establish public access.

## Initial verified chain

**California, Office of the Attorney General**. On 2026-12-06 UTC, the official [search/list](https://www.oag.ca.gov/privacy/databreach/list) exposed a [CSV export](https://www.oag.ca.gov/privacy/databreach/list-export), HTML pagination, organization-name and date filters, and HTML detail links. The CSV prefix was fetched and has organization, breach date(s) and reported date. It omits record IDs and detail URLs, so the adapter should reconcile the index to stable IDs in HTML links before document acquisition. The authority describes a sample notice sent to more than 500 California residents as reportable to the Attorney General and warns that the notifier may differ from the breached organization. Preserve the reported date distinctly from incident dates and capture notifier role as stated. A single name can have multiple records. Treat unexplained changes and duplicate names as a reconciliation task rather than merging them.

Representative inspection found a 4-page Maritz sample PDF with embedded text and a 5-page Volt sample PDF with no embedded text on page one. These are separate document outcomes. Preserve raw hashes and the extraction result without assuming OCR success or document completeness. The US registers retain the representative sample links, history and per-jurisdiction limits.

Anonymized case-level datasets are a distinct secondary source class. They support monitoring by time and sector while providing no basis for identifying organizations or linking cases to named notices. The international register distinguishes them from named decisions and aggregates.

## US coverage review

The independent review reconciled 51 unique rows covering all 50 states and DC. HHS OCR is a separate federal row. The categories describe the strongest source observed during the check; multiple source types can appear in an individual row.

| Observed posture | Jurisdictions | Count |
|---|---|---:|
| Current incident filing or summary chain directly inspected | CA, DE, ID, IN, IA, OR, SC, VT, WA | 9 |
| Accessible list whose freshness is unverified | HI | 1 |
| Historical filing source verified; comparable current registry unavailable or unverified | ME, WI | 2 |
| Intended register evidenced; access or linked route prevented direct validation | MA, MD, MT, NH | 4 |
| Public register shell reachable; incident rows not yet independently read | TX | 1 |
| Selected named cases, limited-sector evidence, reporting/aggregate sources, or unresolved | See state rows | 34 |

For initial DEV implementation review, California provides the indexed notice/document family, Delaware and Washington provide two official structured API examples, and Vermont provides a public summary-only comparison. Use Maine and Wisconsin for historical acquisition only within their documented coverage. The Delaware checkpoint should filter null notice dates explicitly and confirm stability of its system row IDs across updates. Keep Washington's state-resident count scoped to Washington.
