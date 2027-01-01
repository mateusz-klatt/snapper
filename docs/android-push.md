# Backend-owned Android push

Android push is optional and disabled by default. Existing APNs registration,
payloads and preferences remain unchanged. Each backend supplies its own Firebase
project and server credentials; no publisher relay or shared publisher credential
is needed. Configured metadata means a validated local sender, not demonstrated
Google reachability or device delivery.

## Runtime configuration

The API and `snapper notify` load one encrypted `android_push_credentials`
row from the database at startup. Both use the same credentials and the same
activation decision. The general settings API, settings cache and event bus
exclude this value. Without a row, Android stays off and APNs remains on.
Absence alone does not retire an existing shared configuration.

### Provisioning

1. Run `snapper android-push-state` against the target database after schema
   migration. It reads the current `revision`, `active_configuration_id` and
   `setting_id` without loading secrets or sending a notification. Use the revision
   for `expected_configuration_revision`. All three values start as null.
2. Register `ch.snapper.android` in the backend owner's Firebase project and
   authorize a service account for Firebase Messaging in that same project.
   Use a new UUID for the configuration. The public Firebase options and
   private service account go in one JSON string in a `[[settings]]` entry.
   Keep the JSON inside a TOML literal string to preserve PEM newline escapes.

The following example contains placeholders only.

```toml
[[settings]]
key = "android_push_credentials"
category = "fcm"
description = "Android push sender"
value = '''
{
    "enabled": true,
    "apns_enabled": true,
    "expected_configuration_revision": null,
    "configuration": {
        "configuration_id": "11111111-1111-4111-8111-111111111111",
        "protocol": "fcm_fid",
        "package_name": "ch.snapper.android",
        "project_id": "your-firebase-project",
        "application_id": "your-registered-firebase-android-app-id",
        "api_key": "your-public-client-api-key",
        "messaging_sender_id": "your-project-sender-id"
    },
    "credentials": {
        "type": "service_account",
        "project_id": "your-firebase-project",
        "client_email": "sender@example.invalid",
        "private_key": "replace-with-the-JSON-encoded-service-account-PEM",
        "private_key_id": "your-key-id",
        "token_uri": "https://oauth2.googleapis.com/token"
    }
}
'''
```

For intentional production bootstrap, `make migrate-prod` and
`make docker-migrate-prod` run `db-init` followed by `db-seed --profile prod`.
The Docker target validates the profile before the migration. For an
initialized Docker database, use `make docker-upgrade-prod` for schema-only
upgrades. The loader checks `data/seed/prod.toml`, then
`proprietary/data/seed/prod.toml`, then the bundled profile location. The image
ships only the public `dev` profile. A host override must contain the entire
intended profile.

Keep the Docker production seed outside the shared `./data` volume.
`make docker-migrate-prod` mounts the directory selected by `SNAPPER_SEED_DIR`
read-only at `/app/proprietary/data/seed` for profile validation and seeding.
The container user (UID 888) must be able to traverse the directories and read
the profile. Production preflight rejects a seed profile left under shared
`./data/seed`, where it takes precedence over the mounted profile. See the
[Docker upgrade procedure](../README.md#upgrading-a-docker-deployment).

Treat the seed as a secret. Database encryption only protects the stored row.
Keep the source profile, its backups, build contexts and any images containing
it private. Never include a live key in public examples, logs or issue reports.
Seeding validates the sender and encrypts the value using the same settings
mechanism as APNs. It inserts a missing key once. Editing the profile and
rerunning the migration cannot replace an existing or retired setting.

Remove the obsolete `SNAPPER_ANDROID_PUSH_CONFIG_FILE` variable from older
deployments. The sender does not read credential files or discover ambient
credentials. Restart both services after provisioning. Verify the configuration
head and Android registration separately from device delivery. OAuth uses the
fixed Google token endpoint and the Firebase Messaging scope.

### Activation and replacement

Optional Android API-key restrictions must match the installed APK's app-signing
certificate, including the Play app-signing certificate for Play distribution.
The upload certificate is a separate key. Public client options alone cannot
send messages.

The API and notifier each disable Android locally and log recovery advice if
the row is unencrypted, cannot be decrypted, contains an invalid sender or
conflicts with the current configuration. If the sender passed validation
but the revision check fails, the process keeps the explicit APNs choice.
An unreadable decision leaves APNs enabled with its normal startup requirements.
A local failure leaves the shared head and bindings unchanged.

The API and notifier can start together with the same sender. If one
process activates it while the other is checking its history, the second
process reads the committed configuration again. It accepts the existing
activation only when the configuration ID and all public options match.
This does not change the revision required for a replacement or allow a
retired ID to be reused.

To rotate a key, change public options or recover from a broken sender:

1. Run `snapper android-push-state`. Save the current `setting_id` and copy
   `revision` into `expected_configuration_revision` in the same seed profile.
   A missing setting needs the initial seed. The replacement command only
   updates an existing setting.
2. Update the JSON in that profile. Keep the existing configuration UUID
   for a new service key with identical public options. Use a fresh UUID
   for changed public options. The command rejects retired IDs.
3. Apply the single setting in a maintenance window, substituting the
   actual setting ID for the example below. Restart the API and notifier
   together and verify the shared revision and device registration.

```sh
snapper android-push-apply --profile prod --expected-setting-id 123
```

In Docker, run it in a one-shot container with the same pulled digest as the
deployment. Export the release's `SNAPPER_IMAGE` and the path to the private
profile directory in `SNAPPER_SEED_DIR`. Keep that directory outside shared
`./data`.

```sh
export SNAPPER_IMAGE='klattm/snapper@sha256:<release-digest>'
export SNAPPER_SEED_DIR='/path/to/private/seed'
docker compose run --rm --no-deps --pull never \
    -v "$SNAPPER_SEED_DIR:/app/proprietary/data/seed:ro" \
    snapper android-push-apply --profile prod --expected-setting-id 123
```

The command checks the row ID and configuration revision, encrypts the
replacement and preserves the previous version. It reads the same TOML
profile as `db-seed` and applies only the sender setting. It never needs the
old key to be decryptable. A successful write takes effect at process startup.
Read the state again if either version changed in the meantime.

To disable Android globally, replace the JSON with an explicit
`enabled: false` decision with the current `expected_configuration_revision`
and omit both configuration and credentials. Use the same command and restart
both services. This retires active Android bindings. Restarting with the same
decision is idempotent. Set `apns_enabled` to false only for an intentional
deployment without APNs.

## Registration and delivery

Authenticated Android clients read `/api/devices/android/config`, then prepare
`/api/devices/android/registration-state?configuration_id=...&installation_id=...`.
Registration uses `POST /api/devices/android` with CSRF, explicit `fcm_fid`, the
captured installation revision, expected user and a fresh binding ID. No trading
permission or wallet is required. Registration FIDs are never returned by inventory.
The legacy APNs list excludes Android rows; Android inventory uses
`GET /api/devices/android`. Existing owned delete and preference endpoints support
both providers and retain all seven notification types.

Same-installation replacement requires the current revision. A delayed first
submission cannot retire a newer binding. Retired bindings never reactivate;
another installation claiming an active FID receives a conflict without takeover
or owner disclosure. Mutations are not automatically replayed by the client.

FCM HTTP v1 sends `message.fid` and data-only opaque registration, binding,
configuration and alert IDs with a fixed 24-hour expiry. Every attempt revalidates
current user, registration, configuration, captured scope, preferences and
authority. Retry and terminal transitions compare the charged attempt count.
Provider acceptance is recorded separately from APNs IDs and is not proof of
device delivery.

Configured servers advertise preview schema 2 with the
`X-Snapper-Android-Preview: 2` response header on the authenticated configuration
endpoint. If the header is absent, clients use the original registration and
delivery protocol. An upgraded Android app defaults to generic notifications
and opts a binding into private previews only after the device owner enables
the app's preview setting. It then sends an
`X-Snapper-Android-Preview-Key` registration header with a random 32-byte key in
canonical unpadded base64url over HTTPS. The server stores it encrypted with that
exact binding. The bundled Caddy configuration excludes the key header from
access and error logs. Apply the same redaction to any additional reverse proxy.
Changing the preview key or choice requires replacing the binding.
That replacement carries forward current alert preferences only for the same
active account, Firebase project, installation and FID.
Preview registration requires the caller's `read:notifications` permission.
The stored key is encrypted with the key derived from `MASTER_PASSWORD`, and
`snapper settings-rotate-encryption` does not rewrite it. After that password
changes, the device receives the generic hint until its owner turns
**Alert previews** off and on again in the app, which registers a new key.

For an opted-in binding the sender reads the recipient's locale first. It then
reads the delivery and the alert again and repeats every admission check. At last
one database snapshot decides about the alert's operator and wallet scope together
with the recipient's current role, the registration version and the queued
attempt. The text is taken from that same alert revision, with no further read
before the provider request. Nothing is sent if the alert's scope has ended for
the recipient, the registration has changed or a newer attempt exists. A
recipient whose role no longer grants `read:notifications` receives the generic
hint if the registration and attempt remain eligible.

Schema 2 adds an encrypted `preview` field to the existing data map and sets
`schema_version` to `2`. AES-256-GCM protects compact UTF-8 JSON containing only
`title` and `body`. Android resolves them from the admitted alert revision and
the user's current locale using the same backend catalog and stored-text
fallback as APNs. APNs carries rendered text in `aps.alert`. Android puts the
text inside the device-encrypted field. The field contains a fresh 12-byte nonce
followed by ciphertext and its authentication tag, encoded in unpadded base64url.
Associated data is UTF-8 with newline separators and no trailing newline. Its
seven fields are `snapper_alert_hint`, `2`, `configuration_id`, `binding_id`,
`registration_public_id`, `alert_public_id`, and the transmitted `expires_at`.
Private alert contents are never sent in plaintext to FCM. Missing, invalid or
oversize previews fall back to the original seven-field schema 1 packet.

Only explicit FCM `UNREGISTERED` invalidates a binding. Other permanent 4xx errors
do not; 429/5xx retry within the original expiry and three-attempt budget.
Retry-After is respected. A message 401 clears its OAuth token for a later hint
but does not replay that message. Retired configurations fail subsequent admission
checks, and workers cannot retarget an old outbox row to a replacement registration.
Admission checks cannot recall a provider request already in flight and do not
guarantee exactly-once delivery.

Native handling requires explicit consent, notification permission and the current
accepted durable binding. Clients that support schema 2 must show a generic
public notification on a secure lock screen and can show the private preview
when unlocked. Opening the exact alert requires current foreground
authentication and permission checks.
A background service must not read protected session cookies or construct an
authenticated repository. One Firebase project per process remains the
conservative lifecycle boundary.

## Validation boundary

Automated tests use disposable SQLite databases, generated synthetic signing keys
and in-process fake HTTP/providers. They do not send to Google or configure a
phone. Real FID registration, killed-process delivery, offline cleanup and
cross-project process lifecycle must be validated with disposable Firebase projects
before claiming working device delivery. Backend availability alone does not prove
those behaviors.

Primary references: [HTTP v1 authorization](https://firebase.google.com/docs/cloud-messaging/send/v1-api),
[FID message target](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages),
[FCM error handling](https://firebase.google.com/docs/cloud-messaging/error-codes),
[runtime Firebase options](https://firebase.google.com/docs/projects/multiprojects).
