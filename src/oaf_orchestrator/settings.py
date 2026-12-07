# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``OAF_*`` settings for ``oaf-orchestrator``.

Every value has a working default except the secrets, which are read from files (ADR 0020 point 3:
each service receives only its own token). The two processes this package ships read the same
settings and differ in which login they use: the listeners run as ``oaf_app``, the run worker as
``oaf_worker`` (``OAF_DATABASE_USER``).
"""

from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL, make_url


class SettingError(Exception):
    """A required setting is missing or unusable; the message names it and holds no secret."""


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="OAF_")

    # "dev" allows a password typed into OAF_DATABASE_URL; anything else refuses one.
    env: str = "production"
    database_url: SecretStr | None = None
    database_host: str = "postgres"
    database_port: int = 5432
    database_name: str = "oaf"
    database_user: str = "oaf_app"
    database_password_file: Path | None = None
    # This service's own token, for its calls to the internal listeners of oaf-api and oaf-runner.
    service_token_file: Path | None = None
    # The internal listeners this service calls (ADR 0020 point 1). oaf-api serves its internal
    # listener as a second process, ``api-internal``, so that is the default host; M01, M04 and
    # M06 are all reached there.
    api_internal_url: str = "http://api-internal:9000"
    runner_internal_url: str = "http://runner:9000"
    # What the **box** is told, in its engine spec: the broker and the API relay as seen from the
    # per-run network (ADR 0019). They are oaf-runner's ``OAF_BOX_BROKER_URL`` and
    # ``OAF_BOX_API_URL`` and must name the same two listeners: the broker's ``/c/<route>`` on
    # :8080 and the relay on :8081, which is the box's only path to the public API. Neither is a
    # secret.
    box_broker_url: str = "http://broker:8080"
    box_api_url: str = "http://broker:8081"
    # The public run API the gateway forwards to (R11), and the internal listener.
    port: int = Field(default=8003, ge=1, le=65535)
    internal_port: int = Field(default=9000, ge=1, le=65535)
    # ``oaf-engines``' static descriptor file (M07 section 1); the worker reads it to resolve the
    # image a run's pinned engine runs as.
    engines_descriptor: Path | None = None
    # The diagnostic box image (``oaf-box``'s ``oaf-box-diagnostic``), **by digest** and never a
    # tag: a diagnostic run's box runs exactly this. Only the worker starts boxes; without it every
    # diagnostic run fails at its start (``engine.not_found``).
    diagnostic_image: str | None = Field(
        default=None, pattern=r"^[a-z0-9][a-z0-9./:_-]*@sha256:[0-9a-f]{64}$"
    )
    # OAF_WORKFLOW_IMAGE: the one workflow box image (M09 *The step executor*, ADR 0004), by
    # digest. Started at a workflow run's first box step; without it a workflow run that reaches a
    # box step fails there (``engine.not_found``). A run that only branches never needs it.
    workflow_image: str | None = Field(
        default=None, pattern=r"^[a-z0-9][a-z0-9./:_-]*@sha256:[0-9a-f]{64}$"
    )
    # OAF_INGESTION_IMAGE: the knowledge ingestion box image (the minimal image's ingestion entry
    # point, oaf-box#5), by digest. Without it every ``knowledge_ingestion`` system run fails at
    # its start (``engine.not_found``).
    ingestion_image: str | None = Field(
        default=None, pattern=r"^[a-z0-9][a-z0-9./:_-]*@sha256:[0-9a-f]{64}$"
    )
    # The worker's own name on a lease, so an operator can tell two workers apart.
    worker_name: str = "oaf-orchestrator-worker"
    # How long the worker waits before asking for work again when the queue was empty.
    idle_poll_s: float = Field(default=1.0, gt=0)
    # How often the worker sweeps lapsed leases (A21, oaf-orchestrator#54): the renewal interval,
    # so a run whose worker died is requeued or failed at most lease (30 s) + this after its last
    # renewal. Every worker runs the loop; A21's lock lets one sweep at a time.
    reap_every_s: float = Field(default=10.0, gt=0)
    # The tenancy lifecycle consumer (``oaf-orchestrator-consumers``) reads M2's outbox as the
    # run worker's login (``OAF_DATABASE_USER=oaf_worker``) and applies each event as its own
    # maintenance login, ``oaf_orchestrator_consumers``, whose password file bootstrap writes
    # (oaf-api#406). Never ``oaf_maint``: A85 refuses every other login. Only that process reads
    # these.
    maint_database_user: str = "oaf_orchestrator_consumers"
    maint_database_password_file: Path | None = None
    # ADR 0015's backstop poll for that consumer: M2's outbox raises no NOTIFY yet.
    consumer_poll_s: float = Field(default=5.0, gt=0)

    def service_token(self) -> SecretStr | None:
        if self.service_token_file is None:
            return None
        return SecretStr(self.service_token_file.read_text().strip())

    def required_service_token(self) -> SecretStr:
        """This service's token, or ``SettingError``: every outward call needs it, so a process
        that has none refuses to start rather than failing each call with a 401."""
        if self.service_token_file is None:
            raise SettingError("set OAF_SERVICE_TOKEN_FILE")
        try:
            token = self.service_token_file.read_text().strip()
        except OSError:
            raise SettingError("OAF_SERVICE_TOKEN_FILE cannot be read") from None
        if not token:
            raise SettingError("OAF_SERVICE_TOKEN_FILE is empty")
        return SecretStr(token)

    def database_conninfo_url(self) -> str:
        """The database URL for this process's login, or ``SettingError``.

        Either ``OAF_DATABASE_PASSWORD_FILE`` (with host, port, name and user, or completing an
        ``OAF_DATABASE_URL`` that carries no password), or ``OAF_DATABASE_URL`` alone; a password
        inside the URL is accepted only with ``OAF_ENV=dev``.
        """
        if self.database_url is not None:
            try:
                url = make_url(self.database_url.get_secret_value())
            except Exception:
                raise SettingError("OAF_DATABASE_URL is not a database URL") from None
            if url.password and self.env != "dev":
                raise SettingError(
                    "OAF_DATABASE_URL carries a password; use OAF_DATABASE_PASSWORD_FILE"
                )
            if self.database_password_file is not None:
                url = url.set(password=self._password())
            return url.render_as_string(hide_password=False)
        if self.database_password_file is None:
            raise SettingError("set OAF_DATABASE_PASSWORD_FILE or OAF_DATABASE_URL")
        return URL.create(
            "postgresql+psycopg",
            username=self.database_user,
            password=self._password(),
            host=self.database_host,
            port=self.database_port,
            database=self.database_name,
        ).render_as_string(hide_password=False)

    def maint_conninfo_url(self) -> str:
        """The maintenance login's database URL, or ``SettingError``.

        Driver, host, port, name and query parameters are this process's; the user is
        ``OAF_MAINT_DATABASE_USER`` (``oaf_orchestrator_consumers``; ``oaf_maint`` is refused) and
        the password comes from ``OAF_MAINT_DATABASE_PASSWORD_FILE``
        only. There is no URL form: a
        maintenance password typed into an environment variable is the one this refuses outright.
        """
        if self.maint_database_user == "oaf_maint":
            # The operator's login, whose password is stored nowhere (ADR 0010 point 7a). A85
            # refuses it anyway; refusing it here stops the process at start instead of at every
            # event.
            raise SettingError("OAF_MAINT_DATABASE_USER must not be oaf_maint")
        if self.maint_database_password_file is None:
            raise SettingError("set OAF_MAINT_DATABASE_PASSWORD_FILE")
        try:
            password = self.maint_database_password_file.read_text().strip()
        except OSError:
            raise SettingError("OAF_MAINT_DATABASE_PASSWORD_FILE cannot be read") from None
        if not password:
            raise SettingError("OAF_MAINT_DATABASE_PASSWORD_FILE is empty")
        # Everything but the login is this process's URL, query included: ``sslmode`` and the
        # certificate paths must hold for the maintenance connection as they do for the other.
        base = make_url(self.database_conninfo_url())
        return base.set(username=self.maint_database_user, password=password).render_as_string(
            hide_password=False
        )

    def _password(self) -> str:
        assert self.database_password_file is not None
        try:
            return self.database_password_file.read_text().strip()
        except OSError:
            raise SettingError("OAF_DATABASE_PASSWORD_FILE cannot be read") from None
