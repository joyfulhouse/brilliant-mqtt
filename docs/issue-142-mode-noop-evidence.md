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
