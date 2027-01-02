#!/usr/bin/env python3
"""
Phase 0 adapter wrapping existing S3/ZeroFS Keelstate modules behind the backend protocols.
Zero behavior change for existing s3_zerofs deployments.
"""
from __future__ import annotations

from typing import Any, Dict, Optional, Tuple


class S3EpochAuthorityAdapter:
    """Thin adapter delegating EpochAuthority calls to s3_epoch.EpochStore."""

    def __init__(self, epoch_store: Any) -> None:
        self._store = epoch_store

    @property
    def last_replaced_rec(self) -> Optional[Dict[str, Any]]:
        return getattr(self._store, "last_replaced_rec", None)

    def verify_cas_support(self) -> Dict[str, Any]:
        return self._store.verify_cas_support()

    def get_owner(
        self,
        dataset: str,
        timeout_override: Optional[float] = None,
        max_attempts_override: Optional[int] = None,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        return self._store.get_owner(
            dataset,
            timeout_override=timeout_override,
            max_attempts_override=max_attempts_override,
        )

    def promote_epoch(
        self,
        dataset: str,
        host_id: str,
        expect_epoch: Optional[int] = None,
        promote_id: Optional[str] = None,
        extra_fields: Optional[Dict[str, Any]] = None,
        initial_owner: Optional[Tuple[Optional[Dict[str, Any]], Optional[str]]] = None,
        min_new_epoch: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], Optional[str]]:
        return self._store.promote_epoch(
            dataset,
            host_id,
            expect_epoch=expect_epoch,
            promote_id=promote_id,
            extra_fields=extra_fields,
            initial_owner=initial_owner,
            min_new_epoch=min_new_epoch,
        )

    def record_flush(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        *,
        head_guid: Optional[str] = None,
    ) -> Dict[str, Any]:
        return self._store.record_flush(dataset, host_id, epoch)

    def rollback_epoch(
        self,
        dataset: str,
        expected_etag: Optional[str],
        prev_rec: Optional[Dict[str, Any]],
    ) -> bool:
        return self._store.rollback_epoch(dataset, expected_etag, prev_rec)

    def update_password_verifier(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        pw_salt: str,
        pw_verifier: str,
    ) -> Optional[Dict[str, Any]]:
        return self._store.update_password_verifier(dataset, host_id, epoch, pw_salt, pw_verifier)


class S3PitrBackendAdapter:
    """Thin adapter delegating PitrBackend calls to pitr_lib.PitrStore."""

    def __init__(self, pitr_store: Any) -> None:
        self._store = pitr_store

    def snapshot(self, source_dir: str, tier: str = "hot", full: bool = False, force: bool = False,
                 expected_epoch: Optional[int] = None, timestamp_override: Optional[str] = None) -> Dict[str, Any]:
        return self._store.snapshot(source_dir, tier=tier, full=full, force=force,
                                    expected_epoch=expected_epoch, timestamp_override=timestamp_override)

    def list_history(self, tier: Optional[str] = None, since: Optional[str] = None,
                     limit: int = 50, verify: bool = False) -> Dict[str, Any]:
        return self._store.list_history(tier=tier, since=since, limit=limit, verify=verify)

    def show_snapshot(self, selector: str, include_files: bool = False,
                      diff_prev: bool = False, verify_chunks: bool = False) -> Dict[str, Any]:
        return self._store.show_snapshot(selector, include_files=include_files,
                                         diff_prev=diff_prev, verify_chunks=verify_chunks)

    def restore(self, selector: str, to_dir: Optional[str] = None, promote: bool = False,
                target_dir: Optional[str] = None, verify_only: bool = False,
                dry_run: bool = False, expected_epoch: Optional[int] = None) -> Dict[str, Any]:
        return self._store.restore(selector, to_dir=to_dir, promote=promote, target_dir=target_dir,
                                   verify_only=verify_only, dry_run=dry_run, expected_epoch=expected_epoch)

    def prune(self, keep_hot: str = "24h", keep_daily: int = 7, keep_weekly: int = 4,
              grace_secs: int = 3600, pin_selector: Optional[str] = None, dry_run: bool = False,
              expected_epoch: Optional[int] = None, now_override: Optional[str] = None,
              unsafe_grace: bool = False) -> Dict[str, Any]:
        return self._store.prune(keep_hot=keep_hot, keep_daily=keep_daily, keep_weekly=keep_weekly,
                                 grace_secs=grace_secs, pin_selector=pin_selector, dry_run=dry_run,
                                 expected_epoch=expected_epoch, now_override=now_override,
                                 unsafe_grace=unsafe_grace)
