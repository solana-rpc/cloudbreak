# Security policy

## Report a vulnerability

Report security issues privately through GitHub: open the repository's **Security** tab and select **Report a vulnerability**, or go straight to the [private vulnerability report form](https://github.com/solana-rpc/cloudbreak/security/advisories/new). Do not open a public issue, pull request or discussion for a security problem.

Include what you can:

- The affected version (`getVersion` returns it) and component (API, indexer, snapshot loader, query tracker).
- The JSON-RPC request or config that triggers the issue.
- The impact you observed, for example a crash, wrong data, data exposure or a denial of service.

The maintainers answer as soon as possible and keep you updated until it is fixed. We credit reporters in the advisory unless you ask us not to.

## Supported versions

Only the latest release gets security fixes. Run released versions, not `main`.

## Scope

In scope: this repository's code, its default configuration and its CI workflows. Out of scope: vulnerabilities in upstream Agave or Yellowstone code (report them to those projects), and attacks that need access to the operator's Postgres or config files.
