"""
ClickHouse backup logic for databases.
"""

from __future__ import annotations

from typing import Sequence

from ch_backup import logging
from ch_backup.backup_context import BackupContext
from ch_backup.clickhouse.metadata_cleaner import MetadataCleaner
from ch_backup.clickhouse.models import Database
from ch_backup.clickhouse.schema import (
    embedded_schema_db_sql,
    rewrite_database_schema,
    to_attach_query,
    to_create_query,
)
from ch_backup.logic.backup_manager import BackupManager


def can_reuse_database(
    source: Database, live: Database, force_non_replicated: bool
) -> bool:
    """Recognize the Atomic database created when restoring a Replicated source locally."""
    return source.engine == live.engine or (
        force_non_replicated
        and source.engine == "Replicated"
        and live.engine == "Atomic"
    )


class DatabaseBackup(BackupManager):
    """
    Database backup class
    """

    def backup(
        self, context: BackupContext, databases: Sequence[Database]
    ) -> list[Database]:
        """
        Backup database objects metadata.
        """
        db_with_create_statements = []
        db_with_embedded_metadata = []

        for db in databases:
            if db.has_embedded_metadata():
                db_with_embedded_metadata.append(db)
            else:
                db_with_create_statements.append(db)

        backed_up_databases = []
        if db_with_create_statements:
            backed_up_databases = (
                context.backup_layout.upload_database_create_statements(
                    context.backup_meta, db_with_create_statements
                )
            )

        context.backup_layout.wait()

        for db in backed_up_databases + db_with_embedded_metadata:
            context.backup_meta.add_database(db)

        context.backup_layout.upload_backup_metadata(context.backup_meta)

        return backed_up_databases + db_with_embedded_metadata

    @staticmethod
    def restore(
        context: BackupContext,
        databases: dict[str, Database],
        keep_going: bool,
        metadata_cleaner: MetadataCleaner | None,
    ) -> list[Database]:
        """
        Restore database objects.
        """
        # pylint: disable=too-many-branches
        logging.debug("Retrieving list of databases")
        present_databases = {db.name: db for db in context.ch_ctl.get_databases()}

        databases_to_restore: dict[str, Database] = {}
        for name, db in databases.items():
            if name in present_databases and not can_reuse_database(
                db,
                present_databases[name],
                context.config.get("force_non_replicated", False),
            ):
                logging.debug(f"Database {name} engine mismatch, deleting")
                context.ch_ctl.drop_database_if_exists(name)
                del present_databases[name]

            if name not in present_databases:
                databases_to_restore[name] = db
                continue

        if metadata_cleaner:
            replicated_databases = [
                database
                for database in databases_to_restore.values()
                if database.is_replicated_db_engine()
            ]
            metadata_cleaner.clean_database_metadata(replicated_databases)

        logging.debug("Downloading database create statements")
        databases_to_download = [
            name
            for name, db in databases_to_restore.items()
            if not db.has_embedded_metadata()
        ]
        create_statements = dict(
            context.backup_layout.get_database_create_statements(
                context.backup_meta, databases_to_download
            )
        )

        logging.info("Restoring databases: {}", ", ".join(databases_to_restore.keys()))
        for db in databases_to_restore.values():
            if db.has_embedded_metadata():
                db_sql = embedded_schema_db_sql(db)
            else:
                db_sql = create_statements[db.name]
            try:
                if db.is_atomic() or db.has_embedded_metadata():
                    logging.debug(f"Going to restore database `{db.name}` using CREATE")
                    db_sql = to_create_query(db_sql)
                    schema = rewrite_database_schema(
                        db,
                        db_sql,
                        context.config["force_non_replicated"],
                        context.config["override_replica_name"],
                    )
                    logging.debug(f"Creating database `{db.name}`")
                    context.ch_ctl.restore_database(db, schema)
                else:
                    logging.debug(f"Going to restore database `{db.name}` using ATTACH")
                    db_sql = to_attach_query(db_sql)
                    context.backup_layout.write_database_metadata(db, db_sql)
                    logging.debug(f"Attaching database `{db.name}`")
                    context.ch_ctl.attach_database(db)
            except Exception as e:
                if keep_going:
                    logging.exception(
                        f"Restore of database {db.name} failed, skipping due to --keep-going flag. Reason {e}"
                    )
                else:
                    raise

        logging.info("All databases restored")
        return list(databases_to_restore.values())
