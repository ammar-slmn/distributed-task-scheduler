from __future__ import annotations

import os
import subprocess
from pathlib import Path


class DockerCommandError(RuntimeError):
    pass


class DockerOps:
    def __init__(self, repo_root: Path, env_file: Path):
        self.repo_root = repo_root
        self.env_file = env_file

    def compose(self, *args: str, check: bool = True, capture: bool = False, timeout: int | None = None) -> subprocess.CompletedProcess[str]:
        command = ["docker", "compose", "--env-file", str(self.env_file), *args]
        env = os.environ.copy()
        env["DTS_ENV_FILE"] = self.env_file.as_posix()
        result = subprocess.run(
            command,
            cwd=self.repo_root,
            env=env,
            check=False,
            text=True,
            stdout=subprocess.PIPE if capture else None,
            stderr=subprocess.PIPE if capture else None,
            timeout=timeout,
        )
        if check and result.returncode != 0:
            stderr = result.stderr or ""
            stdout = result.stdout or ""
            raise DockerCommandError(f"Command failed: {' '.join(command)}\n{stdout}\n{stderr}")
        return result

    def down_volumes(self) -> None:
        self.compose("down", "-v", "--remove-orphans", timeout=180)

    def up(self) -> None:
        self.compose("up", "--build", "-d", timeout=900)

    def scale_workers(self, count: int) -> None:
        self.compose("up", "-d", "--scale", f"worker={count}", "worker", timeout=300)

    def service_container_ids(self, service: str) -> list[str]:
        result = self.compose("ps", "-q", service, capture=True, timeout=60)
        return [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]

    def service_health_statuses(self, service: str) -> list[str]:
        statuses: list[str] = []
        for container_id in self.service_container_ids(service):
            result = subprocess.run(
                ["docker", "inspect", "--format", "{{if .State.Health}}{{.State.Health.Status}}{{else}}no-healthcheck{{end}}", container_id],
                cwd=self.repo_root,
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=60,
            )
            statuses.append((result.stdout or result.stderr).strip())
        return statuses

    def kill_container(self, container_id: str) -> None:
        subprocess.run(["docker", "kill", container_id], cwd=self.repo_root, check=True, timeout=60)

    def logs(self, output_path: Path) -> None:
        result = self.compose("logs", "--no-color", capture=True, check=False, timeout=180)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text((result.stdout or "") + (result.stderr or ""), encoding="utf-8")


def docker_version(repo_root: Path) -> str:
    result = subprocess.run(["docker", "--version"], cwd=repo_root, check=False, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return (result.stdout or result.stderr).strip()


def docker_compose_version(repo_root: Path) -> str:
    result = subprocess.run(["docker", "compose", "version"], cwd=repo_root, check=False, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return (result.stdout or result.stderr).strip()
