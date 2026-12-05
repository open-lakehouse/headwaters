## proto

- Dataset: allow for different table types (other than DB_TABLE)

## auth

- Authorization: check `Headwaters::Namespace` grants for the authenticated
  principal through the `authz` Cedar PDP (olai-auth `HttpAuthorizer`) on ingest
  and reads (ADR 0018 covers authentication only).
- Bundled UI: send the caller's token on read API calls, so the UI works with
  `auth.mode = "olai-auth"` and no token-adding gateway.
