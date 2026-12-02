# Cancel many runs at once

When a bad deploy or a stuck dependency leaves many open runs, cancel every run a filter matches in one go. It always takes two steps: a preview that cancels nothing, then a confirm of exactly what the preview listed.

## From the runs list

1. Filter the list to the runs you mean, for example by Orkflow and start time. An unfiltered list never offers the action.
2. Choose **Cancel matching runs**.
3. Give a reason. Each run cancelled records it.
4. Choose **Preview**. The dialog lists the open runs that match, newest first, up to 100 unless you set **Most runs** (at most 500). Child runs are listed but never cancelled: cancelling their root reaches them. If the list was cut short, the dialog says so.
5. Choose **Cancel N runs**. The dialog shows each run's outcome. A run asked to cancel stays open until it ends.

If the list was cut short, cancel what it lists, wait for those runs to close, then preview again for the rest.

You need `run.cancel.bulk` and `run.read` in the namespace. Without them the action is not shown.

## From the command line

Preview:

```bash
orkctl run cancel -n payments -F orkflow_name=nightly-sync --reason "bad deploy 0.4.1"
```

Confirm, which previews again and cancels exactly what that preview lists:

```bash
orkctl run cancel -n payments -F orkflow_name=nightly-sync --reason "bad deploy 0.4.1" --yes
```

## When it is refused

| Refusal | What to do |
|---|---|
| `BULK_CANCEL_FILTER_REQUIRED` | Name the namespace and at least one filter. |
| `BULK_CANCEL_TOO_MANY` | Ask for at most 500 runs, and cancel the rest in a second pass. |
| `BULK_CANCEL_PREVIEW_REQUIRED` | Preview first, then confirm. |
| `BULK_CANCEL_PREVIEW_MISMATCH` | The runs or the filter changed since the preview. Preview again. |

## See also

- [TROUBLESHOOTING.md, “Many runs need cancelling at once”](https://github.com/orkstack/orkstack/blob/main/docs/TROUBLESHOOTING.md#many-runs-need-cancelling-at-once): outcomes, exit codes and the audit trail
- [REASONS.md, “Bulk cancel”](https://github.com/orkstack/orkstack/blob/main/docs/REASONS.md#bulk-cancel): every refusal
