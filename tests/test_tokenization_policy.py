from __future__ import annotations

from fabric_shortcut_proxy import config
import pytest
from fabric_shortcut_proxy.tokenization.policy import (
    algorithm_specs,
    default_registry_path,
    TokenizationPolicy,
    TokenizationPolicyError,
    TokenizationPolicyRegistry,
    TokenizationSelection,
    legacy_policy,
    load_registry,
    load_default_registry,
    policy_fingerprint,
    save_registry,
    selection_from_transform,
)


def test_legacy_sha256_transform_normalizes_to_durable_policy():
    transform = config.ColumnTransform(
        kind="deterministic_hash",
        key_ref="customer-pii-v1",
        domain="customer-email",
        normalization="trim_lower",
    )
    policy = legacy_policy(transform)

    assert policy.kind == "durable_token"
    assert policy.transform_kind == "deterministic_hash"
    assert policy.algorithm == "sha256"
    assert policy.to_public()["key_ref"] == "customer-pii-v1"
    assert "secret" not in policy.to_public()


def test_policy_builds_compatible_sha256_token(monkeypatch):
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", "uat-secret")
    transform = config.ColumnTransform(
        kind="deterministic_hash",
        key_ref="customer-pii-v1",
        domain="customer-email",
        normalization="trim_lower",
    )
    policy = legacy_policy(transform)
    assert policy.deterministic_token(" Alice@Example.com ") == (
        "15A720CD53AD7C0ADBB4010CE8EF57EBBA3AD5CFCF63F315007B314E59FAE31D"
    )


def test_tokenization_key_resolves_from_encrypted_store(monkeypatch):
    class Store:
        def __init__(self, _path):
            pass

        def get_tokenization_key(self, key_ref):
            return "stored-key" if key_ref == "customer-pii-v1" else None

    monkeypatch.delenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", raising=False)
    monkeypatch.setattr(config, "ENABLE_CREDENTIAL_STORE", True)
    monkeypatch.setattr("fabric_shortcut_proxy.security.credential_store.CredentialStore", Store)
    assert config.resolve_tokenization_key("customer-pii-v1") == "stored-key"


def test_tokenization_key_environment_precedes_store(monkeypatch):
    class Store:
        def __init__(self, _path):
            raise AssertionError("store should not be opened when the environment has a key")

    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", "deployment-key")
    monkeypatch.setattr("fabric_shortcut_proxy.security.credential_store.CredentialStore", Store)
    assert config.resolve_tokenization_key("customer-pii-v1") == "deployment-key"


def test_tokenization_key_reads_through_keyvault_on_local_miss(monkeypatch):
    class Store:
        available = True
        read_through = None

        def __init__(self, _path):
            pass

        def get_tokenization_key(self, key_ref):
            if self.read_through:
                record = self.read_through("secret", f"tokenization:{key_ref}")
                return record["value"]
            return None

    class VaultConfig:
        enabled = True

    monkeypatch.delenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", raising=False)
    monkeypatch.setattr(config, "ENABLE_CREDENTIAL_STORE", True)
    monkeypatch.setattr("fabric_shortcut_proxy.security.credential_store.CredentialStore", Store)
    monkeypatch.setattr("fabric_shortcut_proxy.security.keyvault.config_from_settings", lambda _settings: VaultConfig())
    monkeypatch.setattr("fabric_shortcut_proxy.security.keyvault.KeyVaultSecretSource", lambda _config: object())
    monkeypatch.setattr(
        "fabric_shortcut_proxy.security.keyvault.read_through_for",
        lambda _source, _config: lambda kind, key: (
            {"value": "vault-key"}
            if (kind, key) == ("secret", "tokenization:customer-pii-v1") else None
        ),
    )
    assert config.resolve_tokenization_key("customer-pii-v1") == "vault-key"


def test_random_legacy_transform_has_no_key():
    policy = legacy_policy(config.ColumnTransform(kind="random_token"))
    assert policy.kind == "random_token"
    assert policy.transform_kind == "random_token"
    assert policy.key_ref is None


def test_table_selector_contains_only_action_and_policy_id():
    transform = config.ColumnTransform(
        kind="deterministic_hash", key_ref="customer-pii-v1"
    )
    selection = selection_from_transform(transform)
    assert selection.to_dict() == {
        "action": "durable_token", "policy_id": "legacy-inline"
    }
    assert TokenizationSelection("keep").to_dict() == {"action": "keep"}
    assert TokenizationSelection("remove").to_dict() == {"action": "remove"}


def test_table_selector_rejects_policy_details_on_keep_or_remove():
    with pytest.raises(TokenizationPolicyError, match="must not reference"):
        TokenizationSelection("keep", policy_id="secret-policy")
    with pytest.raises(TokenizationPolicyError, match="requires a policy_id"):
        TokenizationSelection("random_token")


def test_registry_rejects_unknown_and_disabled_policies():
    registry = TokenizationPolicyRegistry([
        TokenizationPolicy(
            policy_id="active",
            kind="durable_token",
            key_ref="key-v1",
        ),
        TokenizationPolicy(
            policy_id="disabled",
            kind="durable_token",
            key_ref="key-v1",
            enabled=False,
        ),
    ])
    assert registry.get("active").policy_id == "active"
    with pytest.raises(TokenizationPolicyError, match="unknown"):
        registry.get("missing")
    with pytest.raises(TokenizationPolicyError, match="disabled"):
        registry.get("disabled")


def test_registry_enforces_selector_policy_kind():
    registry = TokenizationPolicyRegistry([
        TokenizationPolicy(policy_id="durable", kind="durable_token", key_ref="k"),
        TokenizationPolicy(policy_id="random", kind="random_token"),
    ])
    assert registry.resolve_selection(
        TokenizationSelection("durable_token", "durable")
    ).policy_id == "durable"
    assert registry.selection("random").to_dict() == {
        "action": "random_token", "policy_id": "random"
    }
    with pytest.raises(TokenizationPolicyError, match="not 'random_token'"):
        registry.resolve_selection(TokenizationSelection("random_token", "durable"))
    with pytest.raises(TokenizationPolicyError, match="does not resolve"):
        registry.resolve_selection(TokenizationSelection("keep"))


def test_registry_round_trips_secret_free_json_shape():
    registry = TokenizationPolicyRegistry([
        TokenizationPolicy(
            policy_id="customer-pii-v1", kind="durable_token",
            key_ref="customer-pii-v1", domain="customer-email",
            normalization="trim_lower",
        ),
        TokenizationPolicy(policy_id="support-v1", kind="random_token"),
    ])
    loaded = TokenizationPolicyRegistry.from_dict(registry.to_dict())
    assert loaded.list_public() == registry.list_public()
    assert "secret" not in str(registry.to_dict()).lower()


def test_policy_json_rejects_secret_material():
    with pytest.raises(TokenizationPolicyError, match="key material"):
        TokenizationPolicy.from_dict({
            "policy_id": "bad", "kind": "durable_token",
            "key_ref": "customer-pii-v1", "secret": "do-not-store",
        })


def test_registry_file_round_trip_and_missing_file(tmp_path):
    path = tmp_path / "tokenization.json"
    empty = load_registry(str(path))
    assert empty.list_public() == []
    registry = TokenizationPolicyRegistry([
        TokenizationPolicy(policy_id="support-v1", kind="random_token")
    ])
    save_registry(str(path), registry)
    assert load_registry(str(path)).list_public() == registry.list_public()


def test_default_registry_uses_operator_selected_path(tmp_path, monkeypatch):
    path = tmp_path / "central-policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    registry = TokenizationPolicyRegistry([
        TokenizationPolicy(policy_id="support-v1", kind="random_token")
    ])
    save_registry(str(path), registry)
    assert default_registry_path() == str(path)
    assert load_default_registry().list_public() == registry.list_public()


def test_default_registry_uses_fsp_config_dir(tmp_path, monkeypatch):
    monkeypatch.delenv("TOKENIZATION_POLICY_FILE", raising=False)
    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))

    assert default_registry_path() == str(tmp_path / "config.tokenization.json")


async def test_config_builder_policy_mutation_uses_fsp_config_dir(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    monkeypatch.delenv("TOKENIZATION_POLICY_FILE", raising=False)
    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("ADMIN_TOKEN", "admin-test-token")
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    payload = {
        "policy_id": "customer-pii-v1", "kind": "durable_token",
        "key_ref": "customer-pii-v1", "domain": "customer-email",
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        saved = await client.post(
            "/_config/api/tokenization/policies", json=payload,
            headers={"X-Admin-Token": "admin-test-token"},
        )
        catalog = await client.get(
            "/_config/api/tokenization/policies",
            headers={"X-Admin-Token": "admin-test-token"},
        )

    assert saved.status_code == 200
    assert (tmp_path / "config.tokenization.json").is_file()
    assert catalog.json()["path"] == str(tmp_path / "config.tokenization.json")
    assert catalog.json()["policies"][0]["policy_id"] == "customer-pii-v1"


async def test_config_builder_policy_catalog_is_secret_free(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    path = tmp_path / "central-policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    save_registry(str(path), TokenizationPolicyRegistry([
        TokenizationPolicy(
            policy_id="customer-pii-v1", kind="durable_token",
            key_ref="customer-pii-v1", domain="customer-email",
        ),
    ]))
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/_config/api/tokenization/policies")
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert body["algorithms"] == ["blake2b", "sha256"]
    assert body["policies"][0]["key_ref"] == "customer-pii-v1"
    assert "uat-secret" not in response.text


async def test_config_builder_policy_catalog_reports_malformed_file(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    path = tmp_path / "central-policies.json"
    path.write_text("{broken", encoding="utf-8")
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/_config/api/tokenization/policies")
    assert response.status_code == 503
    assert response.json()["ok"] is False


async def test_config_builder_policy_mutation_requires_admin_and_never_stores_secret(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    path = tmp_path / "central-policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    monkeypatch.setenv("ADMIN_TOKEN", "admin-test-token")
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    payload = {
        "policy_id": "customer-pii-v1", "kind": "durable_token",
        "key_ref": "customer-pii-v1", "domain": "customer-email",
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        denied = await client.post("/_config/api/tokenization/policies", json=payload)
        allowed = await client.post(
            "/_config/api/tokenization/policies", json=payload,
            headers={"X-Admin-Token": "admin-test-token"},
        )
    assert denied.status_code == 401
    assert allowed.status_code == 200
    assert "admin-test-token" not in path.read_text(encoding="utf-8")
    assert allowed.json()["policy"]["key_ref"] == "customer-pii-v1"


async def test_manager_session_can_mutate_policy_without_admin_token(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    path = tmp_path / "central-policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    monkeypatch.setenv("FSP_IDENTITY_FILE", str(tmp_path / "identities.json"))
    monkeypatch.setattr(config, "MANAGER_AUTH_ENABLED", True, raising=False)
    monkeypatch.setattr(config, "MANAGER_AUTH_USERNAME", "operator", raising=False)
    monkeypatch.setattr(config, "MANAGER_AUTH_PASSWORD", "manager-secret", raising=False)
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    payload = {
        "policy_id": "customer-pii-v1", "kind": "durable_token",
        "key_ref": "customer-pii-v1", "domain": "customer-email",
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        login = await client.post(
            "/_config/api/authorization/login",
            json={"user_id": "operator", "password": "manager-secret"},
        )
        saved = await client.post("/_config/api/tokenization/policies", json=payload)
    assert login.status_code == 200
    assert saved.status_code == 200
    assert saved.json()["policy"]["policy_id"] == "customer-pii-v1"


async def test_config_builder_policy_disable_is_admin_only_and_retains_metadata(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    path = tmp_path / "central-policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    monkeypatch.setenv("ADMIN_TOKEN", "admin-test-token")
    registry = TokenizationPolicyRegistry([
        TokenizationPolicy(
            policy_id="support-v1", kind="random_token", domain="support",
        ),
    ])
    save_registry(str(path), registry)
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        denied = await client.delete("/_config/api/tokenization/policies/support-v1")
        disabled = await client.delete(
            "/_config/api/tokenization/policies/support-v1",
            headers={"X-Admin-Token": "admin-test-token"},
        )
        catalog = await client.get("/_config/api/tokenization/policies")
    assert denied.status_code == 401
    assert disabled.status_code == 200
    assert catalog.json()["policies"][0]["enabled"] is False
    assert catalog.json()["policies"][0]["domain"] == "support"


async def test_config_builder_policy_mutation_rejects_secret_field(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    path = tmp_path / "central-policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    monkeypatch.setenv("ADMIN_TOKEN", "admin-test-token")
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/_config/api/tokenization/policies",
            json={"policy_id": "bad", "kind": "durable_token", "key_ref": "k", "secret": "x"},
            headers={"X-Admin-Token": "admin-test-token"},
        )
    assert response.status_code == 400
    assert "key material" in response.json()["error"]


async def test_config_builder_supports_multiple_named_policies(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    path = tmp_path / "central-policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    monkeypatch.setenv("ADMIN_TOKEN", "admin-test-token")
    from fabric_shortcut_proxy.configbuilder.router import router

    app = FastAPI()
    app.include_router(router)
    durable = {
        "policy_id": "customer-email-v1", "kind": "durable_token",
        "key_ref": "customer-pii-v1", "domain": "customer-email",
        "normalization": "trim_lower",
    }
    random = {
        "policy_id": "support-note-v1", "kind": "random_token",
        "algorithm": "sha256", "digest_size": 32,
    }
    headers = {"X-Admin-Token": "admin-test-token"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.post("/_config/api/tokenization/policies", json=durable, headers=headers)
        second = await client.post("/_config/api/tokenization/policies", json=random, headers=headers)
        catalog = await client.get("/_config/api/tokenization/policies")
    assert first.status_code == second.status_code == 200
    policies = catalog.json()["policies"]
    assert [policy["policy_id"] for policy in policies] == [
        "customer-email-v1", "support-note-v1"
    ]
    assert policies[0]["kind"] == "durable_token"
    assert policies[1]["kind"] == "random_token"


def test_registry_disables_policy_without_deleting_metadata():
    registry = TokenizationPolicyRegistry([
        TokenizationPolicy(policy_id="support-v1", kind="random_token"),
    ])
    registry.disable("support-v1")
    assert registry.list_public()[0]["enabled"] is False
    with pytest.raises(TokenizationPolicyError, match="disabled"):
        registry.get("support-v1")


def test_policy_fingerprint_is_stable_and_secret_free():
    policy = TokenizationPolicy(
        policy_id="customer-pii-v1",
        kind="durable_token",
        key_ref="customer-pii-v1",
        domain="customer-email",
        normalization="trim_lower",
    )
    fingerprint = policy_fingerprint(policy)
    assert fingerprint == policy_fingerprint(policy)
    assert len(fingerprint) == 24
    assert "customer-secret" not in fingerprint


def test_policy_rejects_unsupported_algorithm_and_invalid_kind():
    with pytest.raises(TokenizationPolicyError, match="algorithm"):
        TokenizationPolicy(policy_id="bad", kind="durable_token", algorithm="sha512", key_ref="k")
    with pytest.raises(TokenizationPolicyError, match="kind"):
        TokenizationPolicy(policy_id="bad", kind="deterministic_hash", key_ref="k")


def test_blake2b_is_arrow_ready_without_native_claim(monkeypatch):
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", "uat-secret")
    policy = TokenizationPolicy(
        policy_id="customer-pii-b2-v1",
        kind="durable_token",
        algorithm="blake2b",
        key_ref="customer-pii-v1",
        digest_size=32,
    )
    assert len(policy.deterministic_token("alice@example.com")) == 64
    assert "blake2b" in {spec.name for spec in algorithm_specs()}


def test_segment_policy_matching_and_versioned_rotation():
    from dataclasses import replace

    mask = TokenizationPolicy.from_dict({
        "policy_id": "display", "kind": "static_mask", "normalization": "formatted_digits",
        "visible_suffix": 4,
    })
    prefix = TokenizationPolicy.from_dict({
        "policy_id": "prefix", "kind": "partial_token", "key_ref": "example-v1",
        "domain": "cards", "normalization": "formatted_digits", "segment_drop_suffix": 4,
    })
    full = replace(prefix, policy_id="full", segment_drop_suffix=0)
    digits = "1234567890123456"
    alternate = "1234567890126789"
    key = "synthetic-test-key"

    assert mask.apply_segment(digits) == "************3456"
    assert mask.apply_segment("+00 (12) 3456") == "****3456"
    first = prefix.apply_segment(digits, key=key)
    assert first == prefix.apply_segment("1234 5678 9012-3456", key=key)
    assert first == prefix.apply_segment(alternate, key=key)
    assert full.apply_segment(digits, key=key) != full.apply_segment(alternate, key=key)
    assert full.apply_segment("00123456", key=key) != full.apply_segment("123456", key=key)
    assert full.apply_segment("+46 12 3456", key=key) != full.apply_segment("012 3456", key=key)
    assert prefix.apply_segment(digits, key="rotated-test-key") != first
    rotated = replace(prefix, policy_version=2)
    assert rotated.apply_segment(digits, key=key) != first
    registry = TokenizationPolicyRegistry([prefix])
    with pytest.raises(TokenizationPolicyError, match="higher policy version"):
        registry.replace(replace(prefix, segment_drop_suffix=3))
    registry.replace(rotated)
    assert registry.get(prefix.policy_id) == rotated

    for policy in (mask, prefix):
        assert policy.apply_segment(None, key=key) is None
        for invalid in ("", "1234", "123456 ext. 7", "()", 12345678):
            with pytest.raises(TokenizationPolicyError) as error:
                policy.apply_segment(invalid, key=key)
            if invalid:
                assert str(invalid) not in str(error.value)


def test_mount_projection_rejects_segment_plaintext_alias(tmp_path, monkeypatch):
    from fabric_shortcut_proxy.storage.mounts import _parse_columns

    path = tmp_path / "policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    save_registry(str(path), TokenizationPolicyRegistry([TokenizationPolicy.from_dict({
        "policy_id": "display", "kind": "static_mask", "visible_suffix": 4,
    })]))
    with pytest.raises(ValueError, match="cannot also be published as plaintext"):
        _parse_columns([
            {"name": "display", "source": "identifier",
             "tokenization": {"action": "static_mask", "policy_id": "display"}},
            {"name": "original", "source": "identifier"},
        ])


def test_durable_policy_assignment_revision_changes_with_key_reference(tmp_path, monkeypatch):
    from fabric_shortcut_proxy.config import column_defs_from_json

    path = tmp_path / "policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    schema = [{
        "field_id": 1, "name": "customer_token", "source": "customer_id", "type": "string",
        "tokenization": {"action": "durable_token", "policy_id": "customers"},
    }]
    revisions = []
    for key_ref in ("customers-v1", "customers-v2"):
        save_registry(str(path), TokenizationPolicyRegistry([
            TokenizationPolicy(policy_id="customers", kind="durable_token", key_ref=key_ref),
        ]))
        revisions.append(column_defs_from_json(schema)[0].policy_version)
    assert revisions[0] and revisions[1] and revisions[0] != revisions[1]
