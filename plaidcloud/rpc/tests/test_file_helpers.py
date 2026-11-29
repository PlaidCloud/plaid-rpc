#!/usr/bin/env python
# coding=utf-8

import os
import errno
import tempfile

import pytest

import stat
import concurrent.futures
import threading

from plaidcloud.rpc import file_helpers
from plaidcloud.rpc.file_helpers import makedirs, private_download_folder


class TestMakedirs:

    def test_creates_directory(self, tmp_path):
        new_dir = str(tmp_path / 'newdir')
        makedirs(new_dir)
        assert os.path.isdir(new_dir)

    def test_creates_nested_directories(self, tmp_path):
        nested = str(tmp_path / 'a' / 'b' / 'c')
        makedirs(nested)
        assert os.path.isdir(nested)

    def test_existing_directory_no_error(self, tmp_path):
        existing = str(tmp_path / 'existing')
        os.makedirs(existing)
        # Should not raise
        makedirs(existing)
        assert os.path.isdir(existing)

    def test_permission_error_propagates(self, tmp_path):
        # Create a directory, then try to create a sub-directory in a
        # non-existent path that would cause an OSError other than EEXIST
        bad_path = '/nonexistent_root_dir_abc123/test'
        with pytest.raises(OSError):
            makedirs(bad_path)


@pytest.mark.skipif(os.name != 'posix', reason='uid ownership and modes are POSIX')
class TestPrivateDownloadFolder:

    @pytest.fixture(autouse=True)
    def own_tmp(self, tmp_path, monkeypatch):
        monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
        monkeypatch.setattr(file_helpers, '_fallback_download_folder', None)
        return tmp_path

    def test_created_private_inside_tempdir_and_per_user(self, own_tmp):
        path = private_download_folder()
        assert os.path.dirname(path) == str(own_tmp)
        assert str(os.geteuid()) in os.path.basename(path)
        assert stat.S_IMODE(os.lstat(path).st_mode) == 0o700

    def test_second_call_reuses_the_folder(self):
        assert private_download_folder() == private_download_folder()

    def _assert_private_fallback(self, own_tmp, path):
        fallback = private_download_folder()
        assert fallback != path
        assert os.path.dirname(fallback) == str(own_tmp)
        assert os.path.basename(fallback).startswith('plaid-download-')
        assert stat.S_IMODE(os.lstat(fallback).st_mode) == 0o700
        assert private_download_folder() == fallback  # one fallback, not one per call

    def test_a_folder_open_to_others_falls_back_to_a_private_one(self, own_tmp):
        path = private_download_folder()
        os.chmod(path, 0o777)
        self._assert_private_fallback(own_tmp, path)

    def test_a_symlink_planted_at_the_path_falls_back_to_a_private_one(self, own_tmp):
        path = private_download_folder()
        os.rmdir(path)
        target = own_tmp / 'elsewhere'
        target.mkdir(mode=0o700)
        os.symlink(target, path)
        self._assert_private_fallback(own_tmp, path)

    def test_concurrent_first_calls_agree_and_do_not_raise(self):
        barrier = threading.Barrier(16)

        def call():
            barrier.wait()
            return private_download_folder()

        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            assert len({f.result() for f in [pool.submit(call) for _ in range(16)]}) == 1

    def test_a_folder_owned_by_someone_else_falls_back(self, monkeypatch):
        path = private_download_folder()
        real_lstat = os.lstat

        def lstat_owned_by_other(path):
            info = real_lstat(path)
            return os.stat_result((info.st_mode, info.st_ino, info.st_dev, info.st_nlink, info.st_uid + 1,
                                   info.st_gid, info.st_size, 0, 0, 0))

        monkeypatch.setattr(os, 'lstat', lstat_owned_by_other)
        assert private_download_folder() != path


def test_non_posix_uses_a_plain_plaid_download_folder(tmp_path, monkeypatch):
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
    monkeypatch.setattr(os, 'name', 'nt')
    path = private_download_folder()
    assert path == os.path.join(str(tmp_path), 'plaid', 'download')
    assert os.path.isdir(path)
    assert private_download_folder() == path
