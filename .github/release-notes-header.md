## Changelog

Full release notes: <https://harryperformance.com/docs/releases/changelog>

## Verifying this release

Every archive and container image is published with signed build provenance.
To verify that an artifact came from this repository's release workflow:

```bash
gh attestation verify <archive> --repo OneClickDBA/harry-performance-scraper

gh attestation verify \
  oci://ghcr.io/oneclickdba/harry-performance-scraper:<tag> \
  --repo OneClickDBA/harry-performance-scraper
```

`SHA256SUMS` is attested alongside the archives it covers, so verifying that
one file is enough to trust every digest it lists.
