# Credential management

Never commit credentials or vault exports. Use ephemeral scoped CI tokens and read-only permissions by default. External secrets belong in an approved vault accessed through short-lived OIDC federation restricted to this repository and environment. Local access uses an OS credential manager or vault CLI. Never log secrets or pass them in command arguments. Rotate exposed credentials. See [shared policy](https://github.com/shai-ar/open-research/pull/20). Vault provisioning and secret scanning settings require separate verification.
