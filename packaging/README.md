# GitHub App Sync Packaging

The source sync runtime now expects a packaged GitHub App config file instead of user-entered PAT settings.

Remote sync snapshots are schema v2 and only include `active` and `pending` rows. Rejected rows and delete tombstones remain local-only under the bridge data directory.

## Packaged file

Ship a file named `github-app-sync-config.json` with the app bundle, or set `BALUFFO_SYNC_APP_CONFIG_PATH` to its location.

Expected JSON shape:

```json
{
  "schemaVersion": 1,
  "appId": "123456",
  "installationId": "98765432",
  "repo": "your-org/job-sources-backup",
  "branch": "main",
  "path": "baluffo/source-sync.json",
  "allowedRepo": "your-org/job-sources-backup",
  "allowedBranch": "main",
  "allowedPathPrefix": "baluffo/source-sync.json",
  "keyDerivation": "embedded",
  "embeddedKeyHint": "build-generated-hint",
  "embeddedKeyVersion": "v1",
  "keySalt": "base64url-random-salt",
  "privateKeyPemEnc": "v2.base64url-encrypted-private-key-envelope"
}
```

Runtime requirement for passphrase mode:

- set `BALUFFO_SYNC_KEY_PASSPHRASE` on machines that should use sync
- optional emergency kill switch: set `BALUFFO_SYNC_DISABLE=1`

## Encryption format

The encrypted key supports three derivation modes implemented in `src/source_sync.py`:

- `machine`: key material is derived from machine identity, app id, installation id, and `keySalt`
- `passphrase`: key material is derived from app id, installation id, `keySalt`, and `BALUFFO_SYNC_KEY_PASSPHRASE`
- `embedded`: key material is derived from `embeddedKeyHint` + embedded runtime constants (deterrence only)
- current generated `privateKeyPemEnc` values use a `v2.` AES-GCM envelope
- `machine` and `embedded` v2 keys use HKDF-SHA256; `passphrase` v2 keys use PBKDF2-HMAC-SHA256
- legacy no-prefix ciphertexts remain decryptable for existing packaged configs
- plaintext private keys should not be shipped in production bundles
- on Windows, decrypted key material is re-wrapped into a local DPAPI cache for subsequent launches
- on Linux, decrypted key material is re-wrapped using `cryptography.fernet.Fernet` with a key stored via system keyring (falling back to `~/.config/baluffo/sync.key`, 0o600 permissions). The cache file (`.localkey.json`) uses `schemaVersion: 2` with a `"wrapped"` field; old `schemaVersion: 1` caches with `"dpapi"` field are silently ignored on Linux.
- on Linux, generate the packaged config with equivalent bash syntax:
  ```bash
  python scripts/build_sync_app_config.py \
    --app-id 123456 \
    --installation-id 98765432 \
    --repo owner/repo \
    --allowed-repo owner/repo \
    --allowed-branch main \
    --allowed-path-prefix baluffo/source-sync.json \
    --private-key /path/to/github-app-private-key.pem \
    --embedded-key-version v1
  ```
- on Linux, build-time env vars use standard shell syntax:
  ```bash
  export BALUFFO_SYNC_BUILD_APP_ID="123456"
  export BALUFFO_SYNC_BUILD_INSTALLATION_ID="98765432"
  export BALUFFO_SYNC_BUILD_REPO="your-org/job-sources-backup"
  export BALUFFO_SYNC_BUILD_PRIVATE_KEY_PATH="/path/to/github-app-private-key.pem"
  npm run build:ship-bundle
  ```

For local compatibility fixtures only, `privateKeyPem` may be read instead of `privateKeyPemEnc`.
The build helper no longer generates plaintext packaged configs.

## Build-time notes

- Do not commit production `github-app-sync-config.json`
- Do not commit generated `github-app-sync-config.localkey.json`
- The portable release archive, its validation and every cache, mirror and
  tree copy ignore generated `*.localkey.json` runtime files, so a smoke run's
  key never ships; the app re-derives it from its config on the next start
- Generate a unique `keySalt` per distribution target
- Encrypt the GitHub App private key PEM before bundling
- Bundle the config next to the app or point `BALUFFO_SYNC_APP_CONFIG_PATH` to the deployed file

## Root config defaults

Packaged sync defaults now come from:

- `baluffo.config.json`
- optional `baluffo.config.local.json`

Build-time precedence is:

- CLI
- env
- `baluffo.config.local.json`
- `baluffo.config.json`
- code fallback

That root config now provides the default packaged sync path, repo/branch/path defaults, allowlist defaults,
and default build key derivation. `BALUFFO_SYNC_BUILD_*` env vars still override those values when present.

## Helper command

You can generate the packaged config locally with:

```powershell
python scripts/build_sync_app_config.py `
  --app-id 123456 `
  --installation-id 98765432 `
  --repo owner/repo `
  --allowed-repo owner/repo `
  --allowed-branch main `
  --allowed-path-prefix baluffo/source-sync.json `
  --private-key C:\path\to\github-app-private-key.pem `
  --embedded-key-version v1
```

The helper defaults to `embedded` derivation so generated configs remain portable across machines.
For portable passphrase mode instead of embedded mode, set:

```powershell
$env:BALUFFO_SYNC_KEY_PASSPHRASE="replace-with-strong-passphrase"
python scripts/build_sync_app_config.py --key-derivation passphrase --portable-passphrase-env BALUFFO_SYNC_KEY_PASSPHRASE ...
```

## Automatic build generation

`scripts/build_ship_bundle.py` and `scripts/build_portable_exe.py` now auto-generate
`packaging/github-app-sync-config.json` during the build when a prebuilt config file is
not already present.

Supported build-time inputs:

- `BALUFFO_SYNC_BUILD_APP_ID`
- `BALUFFO_SYNC_BUILD_INSTALLATION_ID`
- `BALUFFO_SYNC_BUILD_REPO`
- `BALUFFO_SYNC_BUILD_PRIVATE_KEY_PATH` or `BALUFFO_SYNC_BUILD_PRIVATE_KEY_PEM`
- optional: `BALUFFO_SYNC_BUILD_BRANCH`
- optional: `BALUFFO_SYNC_BUILD_PATH`
- optional: `BALUFFO_SYNC_BUILD_ALLOWED_REPO`
- optional: `BALUFFO_SYNC_BUILD_ALLOWED_BRANCH`
- optional: `BALUFFO_SYNC_BUILD_ALLOWED_PATH_PREFIX`
- optional: `BALUFFO_SYNC_BUILD_KEY_DERIVATION` (`embedded` default, `machine`, or `passphrase`)
- optional: `BALUFFO_SYNC_BUILD_PASSPHRASE_ENV`
- optional: `BALUFFO_SYNC_BUILD_EMBEDDED_KEY_HINT`
- optional: `BALUFFO_SYNC_BUILD_EMBEDDED_KEY_VERSION`
- optional: `BALUFFO_SYNC_BUILD_KEY_SALT`

Defaults used by the build:

- key derivation: `embedded`
- branch: `main`
- path: `baluffo/source-sync.json`
- allowlist repo/branch/path-prefix: mirrors the target repo/branch/path unless explicitly overridden

Example:

```powershell
$env:BALUFFO_SYNC_BUILD_APP_ID="123456"
$env:BALUFFO_SYNC_BUILD_INSTALLATION_ID="98765432"
$env:BALUFFO_SYNC_BUILD_REPO="your-org/job-sources-backup"
$env:BALUFFO_SYNC_BUILD_PRIVATE_KEY_PATH="C:\secrets\github-app-private-key.pem"
npm run build:ship-bundle
```

## Security note

Embedded mode is obfuscation and blast-radius reduction, not strong secret protection on client-owned machines.
