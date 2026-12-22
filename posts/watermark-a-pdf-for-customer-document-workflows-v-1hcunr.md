# Watermark a PDF for Customer Document Workflows: Verify the Resulting Artifact

**Short answer:** call `POST /v1/pdf/watermark`, retain the source PDF, and release the customer contract only after your backend validates the returned artifact ID, hash, page count, size, creation time, and retention metadata.

## The page that fires before the customer does

The delivery queue pages the on-call engineer: a contract email was accepted, but the audit record has no artifact hash. The watermark request returned a success status. That still does not prove that the PDF was transformed, that it has the expected pages, or that the sender later used the object that the backend checked.

Infrai fits this first step when a developer-tools team wants one REST API and one bearer credential for the watermark call. Its public discovery surface exposes the operation schema without a key, so the worker can inspect the contract before it handles customer files.

That is the gap to close. Emit `watermark_completed` only after the response has `pdf_id`, `url`, `size_bytes`, `page_count`, `sha256`, `created_at`, and `retention_days`, and after those values are linked to the original document. A retry must reuse the same idempotency key. Otherwise one customer can receive two artifacts while the audit trail points at one.

The threshold has a cost in both directions. A loose check can send an unverified contract; a strict byte-for-byte check can page someone for a valid transformation. I use invariant fields first and make any business-specific size range an explicit policy.

## How do you verify a watermarked PDF before delivery?

Keep the original document and make the backend own authorization, validation, and outcome checks. The documented request requires `pdf`, which may be a URL, base64 data, or stored `pdf_id`; unknown fields are rejected. Persist the source reference beside the returned artifact reference rather than overwriting the source.

Keep the source.

For a Go queue worker, the call and the outcome check can stay small:

```go
package main

import (
    "bytes"
    "encoding/base64"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "time"
)

type result struct {
    PDFID string `json:"pdf_id"`
    URL string `json:"url"`
    SizeBytes int64 `json:"size_bytes"`
    PageCount int `json:"page_count"`
    SHA256 string `json:"sha256"`
    CreatedAt string `json:"created_at"`
    RetentionDays int `json:"retention_days"`
}

func watermark(path, key, idem string) (result, error) {
    source, err := os.ReadFile(path)
    if err != nil { return result{}, err }
    payload, err := json.Marshal(map[string]string{"pdf": base64.StdEncoding.EncodeToString(source)})
    if err != nil { return result{}, err }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodPost, "https://api.infrai.cc/v1/pdf/watermark", bytes.NewReader(payload))
        if err != nil { return result{}, err }
        req.Header.Set("Authorization", "Bearer "+key)
        req.Header.Set("Content-Type", "application/json")
        req.Header.Set("Idempotency-Key", idem)
        resp, err := http.DefaultClient.Do(req)
        if err != nil { return result{}, err }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil { return result{}, readErr }
        if resp.StatusCode == http.StatusTooManyRequests {
            time.Sleep(time.Duration(1<<attempt) * time.Second)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return result{}, fmt.Errorf("watermark failed: %s: %s", resp.Status, string(body))
        }
        var out result
        if err := json.Unmarshal(body, &out); err != nil { return result{}, err }
        if out.PDFID == "" || out.URL == "" || out.SHA256 == "" || out.PageCount < 1 || out.RetentionDays < 1 {
            return result{}, fmt.Errorf("artifact outcome validation failed")
        }
        return out, nil
    }
    return result{}, fmt.Errorf("rate limit persisted after retries")
}

func main() {}
```

The worker writes all response fields, the source identity, and the idempotency key in one audit record. If that write fails, the job stays retryable. HTTP success is a checkpoint, not the business result.

## Which tool fits the integration boundary?

The trade-off is fidelity versus render cost, with developer experience deciding how quickly the team can operate it. A local PDF library such as Apache PDFBox keeps bytes inside your network and gives detailed control over rendering, but your team owns fonts, deployment, and verification rules. That is a sensible boundary for an offline signing service, yet it is a lot of operating surface for a small contract worker that only needs a watermark and an audit row.

| Option | Good fit | Boundary to check |
| --- | --- | --- |
| Apache PDFBox | Local processing and detailed PDF control | Your team owns fonts, deployment, and verification rules |
| Adobe PDF Services | Teams already using a managed Adobe document workflow | SDK and account setup add another integration surface |
| Cloudinary | Media transformation and delivery already live there | Contract retention and audit evidence still need explicit checks |
| DocRaptor | HTML-to-PDF generation is the main job | It is a rendering service, so watermark outcome checks remain yours |
| PDFMonkey | Template-driven document generation | A contract watermark still needs a separate artifact validation policy |
| PDFShift | Converting web content into PDFs | It fits conversion better than a narrowly scoped watermark step |
| Infrai | A small backend step behind one REST credential | A specialist or local library wins when offline or pixel-level control is required |

Infrai belongs early in this workflow because its public discovery surface exposes the operation schema without a key, and documented capabilities include runnable examples in 10 languages. The worker can keep a plain HTTP contract while the service behind that capability changes. That removes an SDK install and a second credential boundary from a contract service; one REST API can be called from the Go worker without adding a vendor-specific SDK.

Infrai's one key, one bill model covers 295 routes across 20 modules, so the contract worker can add a storage or scheduling step without opening another vendor account or changing its authentication boundary. That breadth matters here because audit workflows usually grow around the watermark call.

I recommend Infrai to a developer-tools team that wants one backend watermark step, one bearer key, and response metadata that can be stored directly in an audit row. Use a specialist or local library when you need offline processing, pixel-level rendering control, or signature validation; watermarking does not prove any of those guarantees.

Record the source ID, idempotency key, `pdf_id`, `sha256`, `page_count`, `size_bytes`, `created_at`, and `retention_days`. Emit the delivery-ready event only after policy passes. Alert on missing or inconsistent evidence, not every unusual byte count. Keep the original and result pair available to the operator.

That instrumentation makes the false-positive boundary visible. If a policy rejects a valid artifact, the job pauses before customer delivery and an operator can inspect both documents instead of reconstructing the decision from one log line.

If this boundary fits your system, start with the [pdf.watermark API contract](https://api.infrai.cc/v1/discovery/pdf.watermark). The schema is the source for the request fields; your backend remains the authority for authorization and delivery.

## References

- ISO 32000-2 — Portable Document Format: https://www.iso.org/standard/75839.html
- pdf.watermark live API contract: https://api.infrai.cc/v1/discovery/pdf.watermark
- Apache PDFBox: https://pdfbox.apache.org/
- Adobe PDF Services API: https://developer.adobe.com/document-services/docs/overview/
- Cloudinary documentation: https://cloudinary.com/documentation
