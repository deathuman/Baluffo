from __future__ import annotations

import os
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]

_ESBUILD_CARET_RE = re.compile(r'"esbuild": "\^0\.\d+\.\d+"')


def _read(rel_path: str) -> str:
    return (ROOT / rel_path).read_text(encoding="utf-8")


def _dockerfile_runtime_env() -> dict[str, str]:
    content = _read("Dockerfile")
    runtime_stage = content.split("FROM python:3.13-slim", 1)[1]
    lines = runtime_stage.splitlines()
    env: dict[str, str] = {}
    index = 0
    while index < len(lines):
        line = lines[index].strip()
        if line.startswith("ENV "):
            parts = [line[4:]]
            while parts[-1].rstrip().endswith("\\"):
                parts[-1] = parts[-1].rstrip()[:-1].rstrip()
                index += 1
                parts.append(lines[index].strip())
            for token in " ".join(parts).split():
                if "=" in token:
                    key, value = token.split("=", 1)
                    env[key] = value
        index += 1
    return env


def test_dockerignore_excludes_local_runtime_and_secret_artifacts() -> None:
    content = _read(".dockerignore")

    for pattern in (
        ".git",
        ".github",
        ".tmp",
        ".container-frontend",
        "_out",
        "dist",
        "docs/**",
        "tests/**",
        "tools",
        "tools/**",
        "!tools/coverage_board_identity.py",
        "node_modules",
        ".venv/",
        ".venv/**",
        "**/.venv/**",
        "**/.venv/lib64",
        "**/.venv/lib64/**",
        "baluffo.config.local.json",
        "packaging/github-app-sync-config.json",
        "packaging/github-app-sync-config.localkey.json",
        "data/*",
        "*.db",
        "*.jsonl",
    ):
        assert pattern in content

    assert "!data/defaults/" in content
    assert "!data/contracts/" in content


def test_ghcr_workflow_builds_multi_arch_image_without_pr_push() -> None:
    content = _read(".github/workflows/build-container.yml")

    assert "push:" in content
    assert "branches: [main]" in content
    assert "workflow_call:" in content
    assert "workflow_dispatch:" in content
    # A v* tag builds the image through release.yml, which publishes only once
    # all three channels have succeeded, so this workflow must not trigger on a tag.
    assert 'tags: ["v*"]' not in content
    # `paths-ignore` cannot re-include a path, and the one tools/ leaf the app
    # imports is shipped code: the trigger has to be a `paths` composition.
    assert "paths-ignore:" not in content
    assert content.count("    paths:") == 2
    assert '- "**"' in content
    for ignored_path in (
        "docs/**",
        "tests/**",
        "tools/**",
        ".github/**",
        "README.md",
        "CONTRIBUTING.md",
        "SECURITY.md",
        "AGENTS.md",
        "LICENSE",
    ):
        assert f'- "!{ignored_path}"' in content
    assert '- "tools/coverage_board_identity.py"' in content
    assert "IMAGE_NAME: ghcr.io/deathuman/baluffo" in content
    assert "docker/setup-buildx-action@v4" in content
    assert "docker/metadata-action@v6" in content
    assert "docker/build-push-action@v7" in content
    # Each platform is built on a runner of that platform and the two digests are
    # joined into one index. QEMU user-mode emulation is what killed the
    # arm64 leg on 2026-12-13 (`qemu: uncaught target signal 4 (Illegal
    # instruction)` in the Playwright browser download), so the workflow must
    # never reintroduce it, and it must never fall back to one cross-built
    # `platforms:` pair either.
    assert "setup-qemu-action" not in content
    workflow = yaml.safe_load(content)
    triggers = workflow.get("on") or workflow.get(True)
    assert triggers["push"]["branches"] == ["main"]
    assert triggers["push"]["paths"] == ["src/app_version.py"], (
        "a main push must only rebuild and publish when the release version moves."
    )
    assert "!_out/**" in triggers["pull_request"]["paths"]
    assert "workflow_dispatch" in triggers
    assert "workflow_call" in triggers
    assert workflow["jobs"]["build"]["strategy"]["matrix"]["include"] == [
        {"arch": "amd64", "platform": "linux/amd64", "runner": "ubuntu-latest"},
        {"arch": "arm64", "platform": "linux/arm64", "runner": "ubuntu-24.04-arm"},
    ]
    # Every build step names one platform, taken from that matrix.
    for step in workflow["jobs"]["build"]["steps"]:
        if "platforms" in step.get("with", {}):
            assert step["with"]["platforms"] == "${{ matrix.platform }}", (
                f"{step['name']} must build the matrix platform, not a fixed list."
            )
    # The Umbrel listing pins the bare `<version>` tag, so a tag build must
    # publish it too; a branch dispatch stays a probe build and must not.
    assert (
        "type=raw,value=${{ steps.version.outputs.version }},"
        "enable=${{ github.ref_type == 'tag' || github.ref == 'refs/heads/main' }}"
    ) in content
    assert "type=raw,value=${{ steps.version.outputs.version }}\n" not in content
    assert "type=ref,event=tag" in content
    assert "Missing BALUFFO_SYNC_BUILD_PRIVATE_KEY_PEM secret for container publish." in content
    assert "secret-files:" in content
    assert (
        "BALUFFO_SYNC_BUILD_PRIVATE_KEY_PEM=${{ env.BALUFFO_CONTAINER_SYNC_PRIVATE_KEY_FILE }}"
        in content
    )


def test_latest_tag_is_emitted_only_for_main_branch_pushes() -> None:
    """A tag build must not move `latest`; docs/RELEASE.md keeps it on main."""
    workflow = yaml.safe_load(_read(".github/workflows/build-container.yml"))
    # The store tags are named where the two platform digests are joined, so
    # `merge` is the one place that can add `latest`.
    step = next(
        step
        for step in workflow["jobs"]["merge"]["steps"]
        if step.get("name") == "Extract Docker metadata"
    )
    metadata = step["with"]

    # A per-platform build pushes by digest and carries no store tag at all, so
    # a single arch can never move `<version>` or `latest` on its own.
    platform_step = next(
        step
        for step in workflow["jobs"]["build"]["steps"]
        if step.get("name") == "Extract Docker metadata"
    )
    assert platform_step["with"]["tags"].strip() == "type=sha,prefix=sha-", (
        "a per-platform build must not name a store tag; the joined index does."
    )

    # ...but the image config still has to say which release it belongs to.
    # `tools/verify_release.py` reads `org.opencontainers.image.version` off each
    # platform's config and fails unless it is the version or its `v` tag, and a
    # `sha-` tag alone makes metadata-action label it `sha-<short>`.
    publish_step = next(
        step
        for step in workflow["jobs"]["build"]["steps"]
        if step.get("name") == "Build and publish (main / tags)"
    )
    assert (
        "org.opencontainers.image.version=${{ steps.version.outputs.version }}"
        in publish_step["with"]["labels"]
    ), "the per-platform config must be labelled with the app version, not its sha tag."

    # `type=ref,event=tag` would add latest in the action's default auto mode.
    assert metadata["flavor"].strip() == "latest=false"
    tags = metadata["tags"]
    assert "type=raw,value=latest,enable=${{ github.ref == 'refs/heads/main' }}" in tags
    assert "is_default_branch" not in tags


def test_merge_publishes_only_from_both_platforms() -> None:
    """A partial matrix must not move a store tag to a single-platform index."""
    workflow = yaml.safe_load(_read(".github/workflows/build-container.yml"))
    merge = workflow["jobs"]["merge"]

    assert merge["needs"] == "build", "merge must wait for every matrix leg."
    assert merge["if"] == "github.event_name != 'pull_request'", (
        "a pull request must never publish the index."
    )
    strategies = workflow["jobs"]["build"]["strategy"]
    assert strategies["fail-fast"] is False, (
        "both platforms must report their own result; fail-fast hides the second."
    )


def test_build_container_workflow_gates_secrets_to_non_pr_events() -> None:
    content = _read(".github/workflows/build-container.yml")

    pr_step = content.split("- name: Build (pull_request)", 1)[1].split(
        "- name: Build and publish (main / tags)", 1
    )[0]
    publish_step = content.split("- name: Build and publish (main / tags)", 1)[1]

    for name in (
        "BALUFFO_SYNC_BUILD_APP_ID",
        "BALUFFO_SYNC_BUILD_INSTALLATION_ID",
        "BALUFFO_SYNC_BUILD_REPO",
        "BALUFFO_SYNC_BUILD_PRIVATE_KEY_PEM",
        "BALUFFO_SYNC_BUILD_BRANCH",
        "BALUFFO_SYNC_BUILD_PATH",
        "BALUFFO_SYNC_BUILD_ALLOWED_REPO",
        "BALUFFO_SYNC_BUILD_ALLOWED_BRANCH",
        "BALUFFO_SYNC_BUILD_ALLOWED_PATH_PREFIX",
        "BALUFFO_SYNC_BUILD_KEY_DERIVATION",
        "BALUFFO_SYNC_BUILD_PASSPHRASE_ENV",
        "BALUFFO_SYNC_BUILD_EMBEDDED_KEY_HINT",
        "BALUFFO_SYNC_BUILD_EMBEDDED_KEY_VERSION",
        "BALUFFO_SYNC_BUILD_KEY_SALT",
    ):
        assert name not in pr_step, f"PR build step must not wire {name}"
        assert name in publish_step, f"publish step must wire {name}"

    assert "if: github.event_name == 'pull_request'" in pr_step
    assert "push: false" in pr_step
    assert "BALUFFO_CONTAINER_REQUIRE_SYNC_CONFIG=false" in pr_step

    assert "if: github.event_name != 'pull_request'" in publish_step
    # It pushes, but by digest: the store tags are named once, in `merge`, from
    # the digests the two build jobs push.
    assert "push-by-digest=true" in publish_step
    assert ",push=true" in publish_step
    assert "BALUFFO_CONTAINER_REQUIRE_SYNC_CONFIG=true" in publish_step


def test_container_frontend_bundle_script_uses_esbuild_dev_dependency() -> None:
    package_json = _read("package.json")
    package_lock = _read("package-lock.json")
    script = _read("scripts/build_container_frontend.mjs")

    assert '"build:container-frontend": "node scripts/build_container_frontend.mjs"' in package_json
    # The caret range is the contract (one compatible esbuild major); pinning the
    # exact patch broke on in-range Dependabot lockfile refreshes.
    assert _ESBUILD_CARET_RE.search(package_json), (
        "package.json must declare a caret-range esbuild devDependency"
    )
    assert '"node_modules/esbuild"' in package_lock
    assert "strip-import-query" in script
    assert "admin.html" in script
    assert "jobs.html" in script
    assert "saved.html" in script


def test_dockerfile_prepares_bind_mount_before_non_root_runtime() -> None:
    content = _read("Dockerfile")

    assert "# syntax=docker/dockerfile:" in content
    assert "FROM node:25.8-slim AS container-frontend" in content
    assert "RUN npm ci --ignore-scripts" in content
    assert "npm run build:container-frontend -- --out-dir /container-frontend" in content
    assert "COPY --from=container-frontend /container-frontend ./.container-frontend" in content
    assert "useradd --uid 1000 --gid baluffo" in content
    assert "src.container_entrypoint" in content
    assert "http://127.0.0.1:8080/app/ready" in content
    assert "http://127.0.0.1:8080/ops/health" not in content
    assert "USER baluffo" not in content
    assert "src.container_server" not in content.split("CMD", 1)[-1]


def test_dockerfile_container_default_enables_direct_availability_enforcement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _dockerfile_runtime_env()
    assert env.get("BALUFFO_AVAILABILITY_DIRECT_ENFORCE") == "1"
    monkeypatch.setenv(
        "BALUFFO_AVAILABILITY_DIRECT_ENFORCE",
        env["BALUFFO_AVAILABILITY_DIRECT_ENFORCE"],
    )

    from src.bridge.admin_entrypoint_services import get_job_availability_service
    from src.bridge.admin_service_holder import BridgeServices

    root = SimpleNamespace(
        BRIDGE_SERVICES=BridgeServices(),
        RUNTIME_CONFIG=SimpleNamespace(data_dir=tmp_path),
        desktop_local_data_store=lambda: None,
        os=os,
    )
    service = get_job_availability_service(root_mod=root)

    assert getattr(service, "enforce_direct", False) is True


def test_dockerfile_resolves_jemalloc_for_every_build_platform() -> None:
    """The preload path is arch-specific; a hardcoded one silently no-ops on arm64."""
    content = _read("Dockerfile")

    assert "LD_PRELOAD=/usr/lib/libjemalloc.so.2" in content
    for arch_dir in ("x86_64-linux-gnu", "aarch64-linux-gnu"):
        assert f"LD_PRELOAD=/usr/lib/{arch_dir}" not in content
    assert "dpkg -L libjemalloc2" in content
    assert "grep -E '/libjemalloc\\.so\\.2$'" in content
    assert 'test -n "$jemalloc"' in content
    assert 'ln -sf "$jemalloc" /usr/lib/libjemalloc.so.2' in content


def test_dockerfile_generates_container_sync_config_from_buildkit_secrets() -> None:
    content = _read("Dockerfile")

    assert "ARG BALUFFO_CONTAINER_REQUIRE_SYNC_CONFIG=false" in content
    assert "scripts/build_container_sync_config.py --require" in content
    assert "COPY packaging/github-app-sync-config.json" not in content
    for secret_name in (
        "BALUFFO_SYNC_BUILD_APP_ID",
        "BALUFFO_SYNC_BUILD_INSTALLATION_ID",
        "BALUFFO_SYNC_BUILD_REPO",
        "BALUFFO_SYNC_BUILD_PRIVATE_KEY_PEM",
    ):
        assert f"--mount=type=secret,id={secret_name},required=false" in content
