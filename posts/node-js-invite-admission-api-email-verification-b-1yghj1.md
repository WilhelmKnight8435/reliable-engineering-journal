# Node.js Invite Admission API: Email Verification Before Device-Risk Account Creation

**Short answer:** use a Node.js signup gate API that verifies the invite and email first, scores the device second, and creates the account only after an idempotent approval.

Put the invite and email proof in a holding state, then score the device before creating a durable gaming account. That ordering limits fake beta populations and keeps a risky login from becoming a long-lived identity while you migrate away from a managed authentication service.

The useful unit is an admission record, not a user row. It contains the invite token hash, normalized email, device-signal snapshot, decision, and expiry. Account creation happens only after the invite is valid, the email challenge is redeemed, and the risk decision is still acceptable. A retry must return the same decision for the same admission id; otherwise a flaky client can turn one attempt into several accounts.

## What failure are we trying to stop?

In a game beta, abuse often looks ordinary in isolation: a fresh mailbox, a new browser profile, and a login from a residential address. The pattern appears only after several admissions share a device fingerprint, automation marker, or velocity bucket. If the system creates the account first, every later control becomes a cleanup job. The queue fills with verification mail, support sees duplicate profiles, and a migration has to preserve identities that should never have existed.

Email verification proves control of an address. It does not prove that the device is safe, that the invite was intended for this person, or that the request is unique. Treat those as separate signals with separate retention rules. Store a keyed digest or provider-issued opaque identifier for the device signal; avoid retaining raw fingerprint material unless your privacy review explicitly requires it.

## Can a Node.js invite signup gate API verify email safely?

Use explicit states: `invited`, `challenged`, `verified`, `denied`, and `consumed`. A challenge token is single use, expires after 15 minutes, and is bound to the admission id. The transition from `verified` to `consumed` is an atomic compare-and-swap. That is the point where the account id is attached.

Here is a small Go boundary that keeps policy independent from whichever risk service supplies the signal:

```go
package admission

import "context"

type RiskInput struct {
	InviteID   string
	EmailHash  string
	DeviceKey  string
	Attempts15 int
}

type Decision struct {
	Allow  bool
	Reason string
}

type RiskScorer interface {
	Score(context.Context, RiskInput) (Decision, error)
}

func Admit(ctx context.Context, scorer RiskScorer, in RiskInput) (Decision, error) {
	if in.InviteID == "" || in.EmailHash == "" || in.DeviceKey == "" {
		return Decision{Reason: "incomplete admission"}, nil
	}
	if in.Attempts15 > 5 {
		return Decision{Reason: "velocity limit"}, nil
	}
	return scorer.Score(ctx, in)
}
```

The scorer should be called after the email challenge is redeemed, but before the transaction that creates the account. Persist the returned reason code, policy version, and timestamp. Do not persist a vendor-specific response blob as your policy record; a migration needs an explainable decision that can be replayed against a new scorer.

Start with a small policy. A reused invite, an expired challenge, or a device key tied to a confirmed abuse case can be a hard deny. A high request rate should usually be a temporary hold, because shared consoles and carrier NAT can make many legitimate players look alike. Unknown signals belong in a review or step-up path, not an automatic ban.

Make the thresholds configuration data and version them. I would rather ship `policy-17` with a conservative hold window than hide a number in application code and discover it during a tournament weekend. The trade-off is visible: stricter gates reduce abuse exposure while increasing false holds and support work. Measure both.

The API approach should expose one admission operation, not a route list. A Node.js handler can call this Go policy boundary, persist the result, and return a stable admission id to the client. The client may retry; the server must create one account at most.

## How do we verify, migrate, and roll back safely?

Run shadow scoring first. The new scorer receives a copy of admission inputs, but its decision does not affect players. Compare allow, hold, and deny rates by platform, region, and invite cohort. Alert on a sudden change in the distribution of reasons, not only on latency; a scorer that returns “unknown” for every request can look healthy at the transport layer.

This is where I keep the runbook blunt: a timeout is a hold, never an automatic allow.

During cutover, keep the old admission id as an audit reference and write the new policy version beside it. Dual writes must be idempotent. A request with the same admission id should either return the recorded result or complete the same pending transition. Never issue a second account id because a client timed out after the database commit. In practice, that means the database transaction owns the final create step, while the Node.js API treats a timeout as “check status and retry.” Keep the old scorer available until every pending admission has either expired or reached `consumed`; switching it off immediately strands legitimate players in `verified`. The extra overlap costs operational attention, but it gives the on-call engineer a reversible switch and a clear audit trail during a provider migration.

Keep it boring.

Rollback is a policy switch, not a data deletion. Stop new decisions from the replacement scorer, finish or expire in-flight challenges, and resume the last known policy for new admissions. Keep the evidence for the failed window so that a later review can distinguish a bad signal from a real abuse spike. Delete raw device data according to the retention schedule, while retaining the minimum audit fields needed to explain an account decision.

The operational dashboard needs four counters: challenge redemption failures, scorer timeouts, decisions by reason, and duplicate transition attempts. Page on sustained scorer timeouts and on a rise in duplicate transitions. A missed page here is expensive: it becomes a polluted identity table that the migration has to carry forever.

## References

- https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html
- https://www.rfc-editor.org/rfc/rfc6265
- https://www.rfc-editor.org/rfc/rfc5322
- https://www.w3.org/TR/fingerprinting-guidance/
