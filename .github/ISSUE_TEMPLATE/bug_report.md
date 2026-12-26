---
name: Bug report
about: Report a reproducible Forge Cache failure
---

## Expected and observed behavior

What should have happened? What happened instead? Include the error or gRPC
status if available. For a wrong result, provide the expected and observed
bytes or digests from a synthetic fixture.

## Steps to reproduce

Give the Forge revision, OS and architecture, and exact commands. Include
the client version and relevant flags. For a team cache, give the owner and
router counts and acknowledgement setting. Describe any restart, eviction,
or outage that occurred before the failure.

## Evidence

Include the smallest relevant test or redacted log excerpt. If a write was
acknowledged, say whether the same object could be read after reopen. Use
disposable data and omit credentials, private URLs, and real cache contents.
