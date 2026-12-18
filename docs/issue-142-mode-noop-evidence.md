# Issue #142: what a mode write can prove

Keep the conservative timeout. The adapter returns a bounded `repr` of the
native response, not a typed statement that this specific write found the
requested mode already active. The write ticket records issuance and RPC
return, not whether the panel applied the value.

`test_mode_noop_looking_receipt_and_late_mirror_cannot_confirm` in
`tests/test_scene_bridge.py` sends two synthetic response shapes through
`bus._normalize_receipt`. Their outcomes differ beyond the truncation point,
but the same no-op-looking text survives. This demonstrates information loss,
not a claim about the panel's response schema. With `home` validated at T-2,
an `away` request at T, and an `away` poll stamped T-1 arriving later, the
bridge cannot distinguish a satisfied no-op from a lost write and delayed
history. It times out and replays that result for the same command ID without
writing again.

A new command can use the refreshed watermark: equality **at request time**
plus RPC success is sufficient. Otherwise a matching execution stamped at or
after the request baseline is required. The existing watermark/baseline test
covers that retry. Neither receipt parsing nor a timeout-time mirror check is
a substitute. Changing this requires independently validated, request-bound
no-op evidence, such as an operator-approved capture distinguishing native
same-value responses from changed and unsuccessful writes. No live capture
was performed.

## Diagnostic-only receipt classification

`bus.classify_receipt` sorts each set-variables response into a
`ReceiptClass` by the shape of the **public** schema
(`Brilliant-Home-Technology-Public/thrift_types` commit
`b12fe27220e18f6ba9b5a134ff913dedeec13038`, `message_bus.thrift`):
`SetVariableResponse{1: i64 timestamp, 4: list<ModifiedVariable>
modified_variables = []}`. `ModifiedVariable` has `variable_name`, an optional
`Variable` (`name`, optional `value`, ...) and an optional
`deletion_timestamp`.

| Class | Shape |
|---|---|
| `changed` | Every requested variable is listed in `modified_variables` with the requested value. |
| `same_value` | Schema-shaped, with an empty `modified_variables`. |
| `accepted` | Schema-shaped, but the listed modifications do not cover the request (other names, other values, or a deletion). |
| `failed` | The RPC raised. |
| `unknown` | Not this shape, for example a missing list, a non-integer timestamp or an item without a string name. |

The class appears only in the adapter's log lines
(`set_variables(<label>) receipt: ... receipt_class=same_value`, at DEBUG; and
in the WARNING for a detached write). It is not passed across `BusClient`.
`mark_settled` still receives the bounded `repr` as before. **It does not
settle, confirm or reject any write, and the mode path is unchanged.** The
classes come from the schema's field names, not from observed panel behaviour.
`same_value` is a hypothesis: nothing establishes that the panel returns an
empty list for a write that changed nothing, or that it fills
`modified_variables` for a write that did change something. The bus's
response could also legitimately be empty for every write.

Unit tests (`tests/test_receipt_classification.py`) use synthetic objects
that only mirror the public schema. They are not captures.

## What an on-panel capture must show before this can settle anything

An operator-approved, read-only capture on the pilot panel would need to
record, for the scene/mode peripheral's `set_variables_request` (the call the
bridge makes for a mode write):

1. **Same-value write:** the panel already reports mode `A` (fresh
   `get_device` read) and the bridge writes `A`. Record the full response
   (type name, `timestamp`, every `modified_variables` entry) and whether an
   execution stamp follows.
2. **Changed write:** the panel is on `A` and the bridge writes `B`. Record the
   same fields and the execution stamp.
3. **Failed write:** an invalid mode id or a peripheral that refuses it.
   Record whether the call raises or returns, and the response fields.
4. Repeat 1 and 2 at least three times each, including right after a
   notification-stream restart (the stale-mirror case from this issue).
   This shows the shapes are stable, not timing artefacts.
5. Record the deployed firmware version; the result is only valid for it.

Only if (1) consistently gives an empty `modified_variables` **and** (2)
consistently lists the requested variable could a later change treat
`same_value` as request-relative no-op evidence. That change would need its
own review and must keep the conservative timeout for every other class. Until
then, the classification is a logging aid that tells, from field reports, which
shape the panel actually returns. No live capture was performed for this
change.
