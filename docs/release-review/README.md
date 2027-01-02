# Documentation review before every release

Before every release of Keelstate, keelstate-rs or keelstate-blood, recheck the documentation and infographics in that repository. This applies to every new release, including prereleases. Versions v0.1.0 through v0.1.3 were released before this rule and are exempt.

Ordinary pull requests only run the consistency check. They do not need a release review record.

## Procedure

1. Recheck the README and the shared README source, user documentation, dashboard, measured results, Rust vs Python and Blood vs Rust comparisons, known issues and release notes. Look at both desktop and mobile infographics. Resolve differences between README text, alt text and infographic data.
2. Update anything that is out of date. Finalize the release notes in `CHANGELOG.md`.
3. Generate the record for the exact version:

```bash
python3 scripts/check_release_docs.py init v0.1.4
```

4. In `docs/release-review/v0.1.4.json`, set `reviewed_on` to the review date (YYYY-MM-DD). For every item set `status` to `updated` or `rechecked-unchanged`.
5. For the dashboard, measured results and both comparisons, set `measured_version` to the version on which the measurements were actually taken, for example `v0.1.4`. Use an object such as `{"keelstate": "v0.1.4", "keelstate-blood": "v0.1.3"}` when implementations were measured at different versions. If an earlier measurement is retained, explain why in `note` and keep the earlier version visible in the infographic and alt text.
6. If files change after the record is generated, recheck those files. Refreshing resets each changed item to `pending`:

```bash
python3 scripts/check_release_docs.py refresh v0.1.4
```

7. Verify and commit the completed record before creating the tag:

```bash
python3 scripts/check_release_docs.py ci
python3 scripts/check_release_docs.py release v0.1.4
```

The `files` map contains SHA-256 hashes of the reviewed infographics and documents. Shared files hosted in another repository are recorded by URL. A release fails if the record is missing, belongs to another version, has an unchecked item, or if a reviewed file was added, removed or changed after sign-off.

The tag workflow checks every pushed version tag. Existing release workflows run the same check before building, signing or attaching release assets. GitHub Actions cannot prevent someone from pushing a tag or publishing a release manually, so run the release check before doing either.
