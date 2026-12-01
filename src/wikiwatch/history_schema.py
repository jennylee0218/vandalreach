"""Columns of the `mediawiki_history` TSV dumps: 78 tab-separated columns, no header row.

Order from wikitech "MediaWiki history dumps" (read 2026-11-30) and checked field by field against a
real row of 2026-10.enwiki.2026-09.tsv.bz2 (e.g. col 29 page_id=1967998, col 61 revision_id=1372484816,
col 67 revision_text_bytes_diff=-17, col 78 revision_tags=wikieditor).
"""

EVENT = [
    "wiki_db", "event_log_id", "event_entity", "event_type", "event_timestamp", "event_comment",
    "event_user_id", "event_user_central_id", "event_user_text_historical", "event_user_text",
    "event_user_blocks_historical", "event_user_blocks", "event_user_groups_historical", "event_user_groups",
    "event_user_is_bot_by_historical", "event_user_is_bot_by", "event_user_is_created_by_self",
    "event_user_is_created_by_system", "event_user_is_created_by_peer", "event_user_is_anonymous",
    "event_user_is_temporary", "event_user_is_permanent", "event_user_is_cross_wiki",
    "event_user_registration_timestamp", "event_user_creation_timestamp", "event_user_first_edit_timestamp",
    "event_user_revision_count", "event_user_seconds_since_previous_revision",
]
PAGE = [
    "page_id", "page_title_historical", "page_title", "page_namespace_historical",
    "page_namespace_is_content_historical", "page_namespace", "page_namespace_is_content", "page_is_redirect",
    "page_is_deleted", "page_creation_timestamp", "page_first_edit_timestamp", "page_revision_count",
    "page_seconds_since_previous_revision",
]
USER = [
    "user_id", "user_central_id", "user_text_historical", "user_text", "user_blocks_historical", "user_blocks",
    "user_groups_historical", "user_groups", "user_is_bot_by_historical", "user_is_bot_by",
    "user_is_created_by_self", "user_is_created_by_system", "user_is_created_by_peer", "user_is_anonymous",
    "user_is_temporary", "user_is_permanent", "user_registration_timestamp", "user_creation_timestamp",
    "user_first_edit_timestamp",
]
REVISION = [
    "revision_id", "revision_parent_id", "revision_minor_edit", "revision_deleted_parts",
    "revision_deleted_parts_are_suppressed", "revision_text_bytes", "revision_text_bytes_diff",
    "revision_text_sha1", "revision_content_model", "revision_content_format",
    "revision_is_deleted_by_page_deletion", "revision_deleted_by_page_deletion_timestamp",
    "revision_is_identity_reverted", "revision_first_identity_reverting_revision_id",
    "revision_seconds_to_identity_revert", "revision_is_identity_revert", "revision_is_from_before_page_creation",
    "revision_tags",
]
HISTORY_COLUMNS = EVENT + PAGE + USER + REVISION
assert len(HISTORY_COLUMNS) == 78, len(HISTORY_COLUMNS)
