# Review study coverage and maintenance

[Upstream pull requests](https://github.com/kubernetes-sigs/vsphere-csi-driver/pulls?q=is%3Apr) were indexed at 2026-12-19 15:52 UTC, from [#2](https://github.com/kubernetes-sigs/vsphere-csi-driver/pull/2) on 2019-04-19 through [#4578](https://github.com/kubernetes-sigs/vsphere-csi-driver/pull/4578). The index included 3,200 merged, 701 closed unmerged and 55 open PRs. All 3,956 indexed PRs were retrieved. Of these, 1,416 had inline threads.

## GitHub records

| Account | Conversation comments | Review submissions | Inline comments including replies | Threads opened |
| --- | ---: | ---: | ---: | ---: |
| divyenpatel | 2,238 | 3,142 | 2,672 | 1,482 |
| xing-yang | 976 | 458 | 764 | 520 |
| copilot-pull-request-reviewer | 0 | 196 | 360 | 360 |
| All other accounts, including automation and unavailable authors | 36,189 | 9,774 | 11,896 | 5,848 |
| **Total** | **39,403** | **13,570** | **15,692** | **8,210** |

The 68,665 records in the first three columns include commands, acknowledgments, author replies and CI. Only 2,699 review submissions had nonempty body text. An inline thread groups one opening comment and its replies. Its opener is already included in the inline count. Counts use GitHub logins, including comments on one's own PRs. They measure activity, without implying validity, unique findings or reviewer quality.

| PR creation year | PRs | Conversation | Reviews | Inline | Threads |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2019 | 71 | 418 | 142 | 184 | 98 |
| 2020 | 267 | 3,489 | 1,870 | 2,463 | 1,147 |
| 2021 | 765 | 8,802 | 3,130 | 3,778 | 1,846 |
| 2022 | 626 | 9,458 | 2,005 | 2,486 | 1,396 |
| 2023 | 525 | 3,753 | 1,533 | 1,670 | 904 |
| 2024 | 335 | 2,223 | 991 | 1,038 | 555 |
| 2025 | 670 | 4,527 | 1,607 | 1,550 | 971 |
| 2026 | 697 | 6,733 | 2,292 | 2,523 | 1,293 |

## How to use the study

The latest incremental refresh re-enumerated all PRs, refetched five changed PRs and added nine conversation comments. [Reviewer perspectives](reviewer-perspectives.md) now include new examples from ten other contributors spanning placement, recovery, registration, migration, file access, backup and end-to-end testing. The “all other accounts” row includes them. Counts include automation and repeated replies.

The [operation index](component-interactions.md) groups observations from the driver, syncer, operators, API definitions, manifests, tests and designs at `58673154`. Later or branch-specific behavior is identified in the cases. Recheck the exact deployment. The [CSI specification](https://github.com/container-storage-interface/spec/blob/master/spec.md), [Kubernetes API conventions](https://kubernetes.io/docs/reference/using-api/api-concepts/) and upstream sidecar implementations help interpret contracts. Moving upstream references and vendor builds can diverge from the reviewed code.

## What was checked

- Enumerated the repository's PR connection through GitHub GraphQL. Followed independent cursors for conversation, submitted reviews, review threads and their comments. Checked unique IDs and counts against the index and each thread's total. No outstanding count mismatches. Collection spans a time window. Deleted, private, hidden and unsubmitted feedback cannot be reconstructed.
- Automatically sorted all records by source, author role, discussion context and text patterns. Tags cover state changes, concurrency, recovery, scale, API contracts, diagnostics, tests and maintenance. These heuristics miss implicit concerns and can mistake quoted material or automation for feedback.
- Read selected technical exchanges across years and components, prioritizing the three named reviewers. Grouped repeated points by the decision they challenge. Checked the published examples against replies, code changes or regression tests. This is a curated synthesis. No individual validity verdict is claimed for every comment. The checklist also contains checks derived from the current architecture.
- A confirmed concern has a concrete failure sequence supported by evidence. Partially valid means only part of the proposed mechanism held. A disproved concern has a guard or counterexample. Record accepted tradeoffs, deferred work and unresolved questions separately. A merge, approval, resolved flag or second reviewer agreeing cannot settle the technical question alone.

## Refresh procedure

1. Re-enumerate all states in the upstream repository. Refresh new or changed PRs and periodically refresh older threads for edits. Follow [GitHub pagination](https://docs.github.com/en/graphql/guides/using-pagination-in-the-graphql-api) on every connection. Checkpoint complete PRs outside Git, retry transient failures with backoff and respect rate limits. Reconcile totals before updating the table.
2. Retain original revision, location, hunk, participants, replies and follow-up links locally. Group concerns by operation, state owner, trigger and consequence. Separate technical points from commands, summaries and repeated suggestions. Inspect the original and resulting revisions, including unmerged designs and counterexamples.
3. Add a new [case](historical-cases.md) when it changes a review decision. Link a public discussion and guard or test. Update the [checklist](review-checklist.md) and [interaction map](component-interactions.md) where applicable. Keep private notes, raw exports, logs and environment details out of the skill.
4. Test on an unseen change before reading its review. Compare the result with the subsequent fix and rerun against the fixed version. Check for false positives, broken references and stale version assumptions. Update the cutoff and any gaps.

## Comparing skill revisions

Reserve historical changes before adding examples. Give independent reviewers the same starting tree, change, prompt and evidence for each skill version. Keep the prior discussion, expected failures, new regression tests and fixes out of the review inputs. Use a second variant with the targeted behavior corrected against the same base. Where feasible, verify the distinction separately with the regression tests.

Score the trigger, mechanism, impact and location together. Track repeats of the target defect on the control separately from other findings. Adjudicate additional issues against code and guards. A correction to one failure does not establish that the whole change is defect-free. Compare concision and references consulted. Keep the cases and answers outside the skill to preserve future independent tests.

In the first comparison against `58673154`, two reviewers per version each reviewed four changes in separate contexts. Each set mixed defective and corrected variants of four historical regressions adapted to a common base per pair. Focused tests failed on each defective variant and passed on its correction. Both versions identified all four target defects and repeated none of those findings on the corrected variants. Reviewers raised separate concerns on some controls. This small exercise supports preserving coverage. It cannot establish a general improvement in detection or precision.
