# npm Publishing (`@humanive/chatgpt-sync`)

`@humanive/chatgpt-sync` publishes the `chatgpt-sync` CLI to `https://registry.npmjs.org` via **GitHub Actions OIDC Trusted Publishing** (no `NPM_TOKEN` secret).

> Note: Automatic Sigstore SLSA provenance requires the GitHub repository to be **public**. Confirm repository visibility before publishing publicly.

## One-Time Bootstrap (Maintainer Only)

```bash
npm login --registry=https://registry.npmjs.org
npm test
npm run test:pack
npm publish --access public --registry https://registry.npmjs.org
```

Configure Trusted Publishing once on `https://www.npmjs.com/package/@humanive/chatgpt-sync/access`:

| Field | Value |
| --- | --- |
| Organization or user | `Humanive` |
| Repository | `chatgpt-sync` |
| Workflow filename | `release.yml` |
| Environment name | *(leave empty)* |
| Allowed actions | Enable direct `npm publish` |

## Cutting Subsequent Releases

```bash
git checkout main && git pull --ff-only
npm version patch
git push origin main --follow-tags
```
