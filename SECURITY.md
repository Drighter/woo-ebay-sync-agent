# Security Policy

## Credential Hygiene

- **Never commit `.env`, API keys, OAuth tokens, or SQLite database files** to Git.
- Always store production credentials in a managed secret store (such as **Google Secret Manager**, AWS Secrets Manager, or encrypted environment variables).
- Keep `WOO_WEBHOOK_SECRET` and `ADMIN_API_KEY` as high-entropy random values (`>= 32` characters).
- Always run initial onboarding with `DRY_RUN=true` until SKU mappings and duplicate holds have been reviewed.

## Reporting a Vulnerability

If you discover a security vulnerability in this project, please open a private security advisory on GitHub or contact the repository maintainers directly before posting exploit details publicly.
