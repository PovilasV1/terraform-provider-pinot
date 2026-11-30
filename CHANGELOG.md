## 1.2.0

FEATURES:

* resource/pinot_user: `password_wo` and `password_wo_version` write-only attributes (Terraform 1.11+) keep the password out of state.
* resource/pinot_table: `kafka_password_wo` and `kafka_password_wo_version` write-only attributes (Terraform 1.11+) keep the Kafka password out of state; `sasl_jaas_config` stays null when they are used.

BUG FIXES:

* resource/pinot_user: rotating a password no longer locks the user out. Pinot stored the new password unhashed, so logins failed; the provider now sends `passwordChanged=true` so Pinot bcrypt-hashes it.
* resource/pinot_user: a user deleted outside Terraform is now re-created on the next apply instead of breaking refresh and destroy.
* resource/pinot_user, resource/pinot_schema: destroying a user or schema that is already gone succeeds.
* resource/pinot_table, resource/pinot_schema: a `tableName`, `tableType` or `schemaName` that doesn't match the resource now fails at plan, not at apply.
* Dependencies: golang.org/x/net, golang.org/x/text and google.golang.org/grpc bumped past reachable vulnerabilities; Go 1.26 is now required to build.

DEPRECATIONS:

* resource/pinot_user: `password` is deprecated in favour of `password_wo`. It no longer keeps a removed password in state.
* resource/pinot_table: `kafka_password` is deprecated in favour of `kafka_password_wo`.
