# Publishing the SDKs

Releases are tag-driven: `.github/workflows/release.yml` runs tests, builds, and publishes the matching package.

| Tag | Package | Destination |
|---|---|---|
| `js-v0.1.0` | `keyway-js` (`sdks/js`) | npm |
| `ts-v0.1.0` | `keyway-ts` (`sdks/ts`) | npm |
| `py-v0.1.0` | `keyway-sso` (`sdks/python`) | PyPI |

The workflow checks that the tag matches the version in `package.json` / `pyproject.toml` before publishing, so a mistyped tag fails safely.

## One-time setup

Auth defaults to OIDC trusted publishing (no tokens stored in GitHub). Configure once in each registry:

1. **npm** — in your npm account, add a trusted publisher for `keyway-js` and `keyway-ts`:
   * Repository owner: `HalxDocs`, repository: `keyway`, workflow: `release.yml`
   * Environment: leave blank
2. **PyPI** — in your PyPI account, add a trusted publisher for `keyway-sso`:
   * Owner: `HalxDocs`, repository: `keyway`, workflow: `release.yml`
   * Environment: leave blank
3. Push the tag: `git tag js-v0.1.0 && git push origin js-v0.1.0`.

If you prefer tokens, set repo secrets `NPM_TOKEN` and/or `PYPI_API_TOKEN` instead — the workflow detects them and uses them automatically.

## Notes

* npm publishes with `--provenance` (public attestations); the workflow upgrades npm to >=11.5.1 for OIDC.
* PyPI uses `pypa/gh-action-pypi-publish` with OIDC by default, token as fallback.
* `keyway` is taken on PyPI by an unrelated package, hence `keyway-sso` (imported as `keyway_sso`).
