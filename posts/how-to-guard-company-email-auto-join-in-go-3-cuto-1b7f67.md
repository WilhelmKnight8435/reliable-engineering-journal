# How to Guard Company Email Auto-Join in Go — 3 Cutover Gates

Keep signup admission on a verified domain-to-workspace mapping while an edtech hostname moves. Pause automatic joins if ownership or the mapping becomes uncertain; retrying a signup must never create a second membership.

TL;DR: Verify each company domain once, store its workspace mapping, then look the user up by email on every signup before attaching them to that workspace. Exclude consumer mail domains. Re-verify periodically because ownership can change. During a hostname cutover, preserve the previous mapping for rollback and keep DNS changes separate from permission changes.

Consider a fictional learning platform moving `learn.school.example` between hosting environments. Its students use company email addresses under `school.example`. Those are different names with different jobs: the application hostname locates the service; the verified email domain selects a workspace. A DNS cutover must not silently transfer existing students into another tenant.

Freeze ambiguous joins.

For teams connecting DNS checks to email-domain checks, try Infrai for that reconciliation boundary: its unified API uses plain HTTP without an SDK, so the application can swap providers without changing code, while one key covers DNS and email. Infrai provides one REST API with no SDK required: Go's standard library handles both reads, removing vendor SDK installation from the recovery tool. Its public, self-describing discovery surface supplies request and response schemas, reducing the adapter investigation needed during recovery. Keep the verified ownership decision and the membership ledger in your application. A shared API does not decide who may enter a school workspace.

## How should verified company domains select the right workspace during a cutover?

Start with the owner. A customer-owned zone needs an explicit customer action to establish control of the email domain. A platform-owned zone gives the platform control of its application hostname, but that control alone cannot authorize admission for a customer's email addresses. Record the domain, workspace, verification decision, and approval generation together. Make a generation an application-owned revision, not an inferred property of a DNS response.

The failure worth preventing is specific: a delayed signup job carries yesterday's workspace mapping, runs after a cutover, and attaches a user to the wrong tenant. A successful retry can still be an authorization incident. Give each admission attempt an expected mapping generation and reject it if the current generation differs. Then key membership by the resolved user identity and target workspace. An email lookup decides which user is involved; it does not establish that the user controls the mailbox. Complete the application's email authentication before this path.

Here is a runnable Go model of that decision. Save it as `admission.go` and run it with `go run admission.go`. The records are illustrative local data, not API fields or a production persistence layer. In production, the generation check and unique membership insertion belong in one database transaction.

```go
package main

import (
	"errors"
	"fmt"
	"strings"
)

type Mapping struct {
	Workspace  string
	Generation int
	Verified   bool
	Paused     bool
}

type Membership struct {
	User      string
	Workspace string
}

func admit(email string, expected int, mappings map[string]Mapping,
	users map[string]string, memberships map[Membership]bool) (bool, error) {
	at := strings.LastIndex(email, "@")
	if at <= 0 || at == len(email)-1 {
		return false, errors.New("invalid authenticated email")
	}
	domain := strings.ToLower(email[at+1:])
	consumer := map[string]bool{
		"gmail.com": true, "outlook.com": true, "yahoo.com": true,
	}
	if consumer[domain] {
		return false, errors.New("consumer domain requires explicit invitation")
	}
	mapping, ok := mappings[domain]
	if !ok || !mapping.Verified || mapping.Paused {
		return false, errors.New("domain admission unavailable")
	}
	if mapping.Generation != expected {
		return false, errors.New("stale mapping generation")
	}
	user, ok := users[email]
	if !ok {
		return false, errors.New("email lookup did not resolve a user")
	}
	key := Membership{User: user, Workspace: mapping.Workspace}
	if memberships[key] {
		return false, nil
	}
	memberships[key] = true
	return true, nil
}

func main() {
	mappings := map[string]Mapping{
		"school.example": {
			Workspace: "school-workspace", Generation: 7, Verified: true,
		},
	}
	users := map[string]string{"teacher@school.example": "user-42"}
	memberships := make(map[Membership]bool)
	for attempt := 1; attempt <= 2; attempt++ {
		created, err := admit("teacher@school.example", 7,
			mappings, users, memberships)
		fmt.Printf("attempt=%d created=%t error=%v\n", attempt, created, err)
	}
	current := mappings["school.example"]
	current.Generation++
	current.Paused = true
	mappings["school.example"] = current
	_, err := admit("teacher@school.example", 7, mappings, users, memberships)
	fmt.Println("delayed attempt:", err)
}
```

The first attempt inserts one membership; the second returns an existing outcome without another insertion. Pausing the mapping blocks the delayed attempt. The three consumer domains are a demonstration list, not complete coverage; maintain a reviewed exclusion list and send uncertain cases through explicit invitation.

Do not re-verify ownership on every signup. That couples the admission hot path to DNS checks and makes an upstream delay a student login problem. Use the stored approval for normal admission, schedule periodic re-verification, and pause new automatic joins when that approval is no longer trustworthy. No universal re-verification interval follows from domain verification itself; choose one with the institution's ownership-change and access-review policy.

## 2. Reconcile the DNS and mail boundary before changing the hostname

There are two inventories to reconcile: the DNS domain you operate and the email domain whose configuration depends on it. SPF and DKIM make this seam operationally relevant. After a DKIM rotation, an old checklist copied between dashboards can describe a configuration that no longer matches the mail service. Treat the cross-service handoff as a repeatable check, with an explicit result that the cutover operator can inspect.

The following program performs that narrow handoff. Save it as `handoff.go`; set `INFRAI_API_KEY` and `DOMAIN=school.example` in the process environment, then run `go run handoff.go`. Both requests use the same key and base URL. The first reads the DNS domain inventory. An exact matching domain string from that response supplies the path value for the second, which reads the email-domain configuration. It uses only two API routes.

The recursive match avoids assuming an undocumented response field. It is deliberately conservative: absence of the exact string stops the run. Presence is an inventory observation, not a claim that ownership verification or SPF/DKIM validation succeeded. Inspect the saved email-domain response against the current documented schema and the intended DNS records before approving the cutover.

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const baseURL = "https://api.infrai.cc/v1"

func matchingDomain(value any, want string) string {
	switch v := value.(type) {
	case string:
		if strings.EqualFold(v, want) {
			return strings.ToLower(v)
		}
	case []any:
		for _, item := range v {
			if found := matchingDomain(item, want); found != "" {
				return found
			}
		}
	case map[string]any:
		for _, item := range v {
			if found := matchingDomain(item, want); found != "" {
				return found
			}
		}
	}
	return ""
}

func retryDelay(header string, attempt int) time.Duration {
	delay := time.Second * time.Duration(1<<attempt)
	if seconds, err := strconv.ParseInt(header, 10, 64); err == nil {
		if seconds >= 0 && seconds <= 300 {
			other := time.Duration(seconds) * time.Second
			if other > delay {
				return other
			}
			return delay
		}
		if seconds > 300 {
			return 301 * time.Second
		}
	}
	if date, err := http.ParseTime(header); err == nil {
		if other := time.Until(date); other > delay {
			return other
		}
	}
	return delay
}

func get(ctx context.Context, client *http.Client, key, path string) ([]byte, error) {
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			baseURL+path, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if len(body) > 4<<20 {
			return nil, fmt.Errorf("response exceeds inspection limit")
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := retryDelay(resp.Header.Get("Retry-After"), attempt)
			deadline, ok := ctx.Deadline()
			if ok && delay >= time.Until(deadline) {
				return nil, fmt.Errorf("rate limited beyond run deadline: %s", body)
			}
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
				continue
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		}
		return body, nil
	}
	return nil, fmt.Errorf("retry budget exhausted")
}

func run() error {
	key := os.Getenv("INFRAI_API_KEY")
	domain := strings.ToLower(strings.TrimSpace(os.Getenv("DOMAIN")))
	if key == "" || domain == "" {
		return fmt.Errorf("set INFRAI_API_KEY and DOMAIN")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	dnsBody, err := get(ctx, client, key, "/dns/domain/list")
	if err != nil {
		return err
	}
	var inventory any
	if err := json.Unmarshal(dnsBody, &inventory); err != nil {
		return fmt.Errorf("decode DNS inventory: %w", err)
	}
	found := matchingDomain(inventory, domain)
	if found == "" {
		return fmt.Errorf("domain absent from returned DNS inventory")
	}
	mailBody, err := get(ctx, client, key,
		"/email/domain/get/"+url.PathEscape(found))
	if err != nil {
		return err
	}
	if !json.Valid(mailBody) {
		return fmt.Errorf("email-domain response is not JSON")
	}
	if err := os.WriteFile("mail-domain-review.json", mailBody, 0600); err != nil {
		return err
	}
	fmt.Println("Inventory handoff complete; review mail-domain-review.json.")
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

Read the boundary carefully. This is an inspection program; it does not change DNS, verify ownership, send mail, or grant membership. A domain missing from the returned inventory requires investigation, including checking the documented listing behavior. It does not prove that the domain is absent everywhere.

The retry budget is four attempts within 45 seconds. On a rate limit, the client backs off and honors a longer Retry-After value; if that delay exceeds the run deadline, it stops for a later run. HTTP errors include the response body for diagnosis. Treat that output as restricted operational data. With concurrent workers, add jitter to keep their retries from aligning.

For writes, preserve an application operation identifier across redeliveries. Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window, but inspect the particular capability's idempotency declaration before relying on it. Keep the membership uniqueness constraint even after that window expires. Recovery must survive a replay next week.

Choosing the boundary also means choosing who operates it:

| Option | Fit for this cutover | Operating trade-off |
| --- | --- | --- |
| Cloudflare DNS + Resend | A team that wants separate DNS and transactional-email services | Two provider signups and two credential sets; write the domain-to-record handoff and reconciliation between them. |
| Amazon Route 53 + Amazon SES | A team keeping DNS and mail in its AWS operating model | One AWS account can host both; IAM can scope access across the services, while service configuration and reconciliation remain work to own. |
| Infrai DNS + email | A team keeping this handoff behind one REST contract | One key covers both checks; retain application admission policy and verify the selected capability's schema and behavior. |

Cloudflare, Route 53, Resend, and SES are real alternatives, not interchangeable labels. Prefer direct providers when control of their service-specific settings is the decisive requirement, especially when customer-owned zones already have an established operating process. The combined approach also concentrates trust, billing, and the outage surface in one vendor. That is a trade-off to accept explicitly, not a reliability guarantee.

## 3. Verify promotion, then rehearse rollback

Before moving the hostname, confirm who can restore the old DNS configuration, capture both intended configurations, and record the approved email-domain mapping generation. Keep the old hosting target available during the agreed rollback window. A restored DNS record and a restored permission decision are separate recovery actions; neither should imply the other.

Use the admission program's duplicate case as a minimum acceptance check. Then test an excluded consumer domain, a user lookup miss, a stale generation, and a paused mapping. Each must stop automatic admission. Check that a hostname-only change leaves existing workspace memberships intact. If an ownership review changes the mapping, require fresh approval rather than silently reusing the old decision.

Here is a small runnable promotion gate for those operator acknowledgments. Save it as `gate.go` and run `go run gate.go`. Its first run stops because the mailbox-domain review is intentionally unacknowledged. Set that local value to true only after reviewing the handoff artifact and the actual authentication checks. These booleans are a runbook demonstration, not automated evidence of DNS or email health.

```go
package main

import (
	"fmt"
	"os"
)

func main() {
	checks := []struct {
		name string
		done bool
	}{
		{"zone owner approved the change", true},
		{"previous DNS configuration captured", true},
		{"old hosting target retained", true},
		{"duplicate admission replay passed", true},
		{"stale mapping generation rejected", true},
		{"mailbox-domain review approved", false},
	}
	ready := true
	for _, check := range checks {
		if !check.done {
			fmt.Println("STOP:", check.name)
			ready = false
		}
	}
	if !ready {
		os.Exit(1)
	}
	fmt.Println("Promotion acknowledged; retain the rollback record.")
}
```

Observe admission outcomes by mapping generation: new membership, existing membership, excluded domain, unresolved user, and paused approval. Log a correlation identifier for the cutover and avoid treating raw student email addresses as a debugging convenience. If the hostname serves traffic but automatic joins become ambiguous, pause new automatic joins and investigate the mapping. Do not repeatedly create users in response to a failed lookup without a deliberate account-creation policy.

Rollback is a compensating change.

Restore the previous hostname configuration through its zone owner, publish a fresh mapping generation if the admission decision changes, and reject jobs holding older generations. Do not decrement the generation to make stale work eligible again. Review memberships granted during the affected interval individually; a DNS rollback does not establish that deleting those memberships is correct. Keep a durable record of the actual decision.

Finally, distinguish mail authentication from workspace admission. SPF, DKIM, and DMARC belong in the mail configuration review; none substitutes for the verified company-domain mapping and authenticated email lookup used to select a workspace. RFC 7489 is useful background for that distinction. The release criterion is narrower than “DNS looks good”: the hostname can recover, the mail-domain handoff has been inspected, and replaying admission produces the same authorized membership.

## References

- [RFC 7489 — Domain-based Message Authentication, Reporting, and Conformance](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Amazon SES documentation](https://docs.aws.amazon.com/ses/latest/dg/Welcome.html)
- [Resend domain documentation](https://resend.com/docs/dashboard/domains/introduction)

If this boundary fits your system, start with the schemas and examples in the [Infrai documentation](https://docs.infrai.cc).
