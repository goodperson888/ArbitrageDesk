"""Release provenance and source integrity, without running a platform client."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from scripts.build_windows import archive, verify, write_build_info
from src.common.release_info import release_info


class ReleaseInfoTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.package = self.root / 'ArbitrageDesk'
        self.package.mkdir()
        (self.package / 'VERSION').write_text('2026.12.3-rc.1', encoding='utf-8')
        (self.package / 'app.py').write_text('offline example\n', encoding='utf-8')
        release_info.cache_clear()

    def test_version_available_without_git_or_build_manifest(self):
        self.assertEqual(release_info(self.package)['version'], '2026.12.3-rc.1')
        self.assertEqual(release_info(self.package)['revision'], '')
        (self.package / 'build-info.json').write_text('[]', encoding='utf-8')
        release_info.cache_clear()
        self.assertEqual(release_info(self.package)['version'], '2026.12.3-rc.1')

    def test_manifest_detects_source_change_missing_file_and_added_file(self):
        write_build_info(self.root, self.package)
        self.assertEqual(verify(self.package)['target'], 'windows-x64')
        source = self.package / 'app.py'
        source.write_text('changed', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'checksum'):
            verify(self.package)
        source.unlink()
        with self.assertRaisesRegex(ValueError, 'checksum'):
            verify(self.package)
        source.write_text('offline example\n', encoding='utf-8')
        extra = self.package / 'extra.py'
        extra.touch()
        with self.assertRaisesRegex(ValueError, 'checksum'):
            verify(self.package)

    def test_archive_has_matching_digest_and_rejects_runtime_state(self):
        write_build_info(self.root, self.package)
        output = Path(archive(self.package))
        checksum = output.with_suffix('.zip.sha256').read_text(encoding='ascii').split()[0]
        self.assertEqual(hashlib.sha256(output.read_bytes()).hexdigest(), checksum)
        (self.package / 'data').mkdir()
        (self.package / 'data/position.db').touch()
        with self.assertRaisesRegex(ValueError, 'private files'):
            archive(self.package)

    def test_public_release_metadata_never_reflects_arbitrary_manifest_fields(self):
        write_build_info(self.root, self.package)
        path = self.package / 'build-info.json'
        data = json.loads(path.read_text(encoding='utf-8'))
        data.update(revision='a' * 40, target='unsafe\nvalue', secret='fixture-secret')
        path.write_text(json.dumps(data), encoding='utf-8')
        result = release_info(self.package)
        self.assertEqual(result['revision'], 'a' * 40)
        self.assertNotIn('secret', result)
        self.assertEqual(result['target'], 'source')


if __name__ == '__main__':
    unittest.main()
