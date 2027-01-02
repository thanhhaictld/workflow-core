"""Checks for repository links rendered by the MkDocs hook."""
from pathlib import Path
from types import SimpleNamespace
import unittest

from docs_repo_links import on_page_markdown

ROOT = Path(__file__).resolve().parent.parent


class Files:
    def get_file_from_path(self, path):
        if path == "distributed/application/index.md":
            return SimpleNamespace(inclusion=SimpleNamespace(is_included=lambda: True))
        return None


class RepositoryLinksTests(unittest.TestCase):
    def test_published_and_repository_only_targets(self):
        page = SimpleNamespace(file=SimpleNamespace(abs_src_path=str(ROOT / "docs/distributed/index.md")))
        markdown = (
            "[guide](application/index.md)\n"
            "[runtime](../runtime/execution-history.md#history)\n"
            "[compose](../../deploy/preview/README.md)\n"
            "```md\n[example](../runtime/execution-history.md)\n```\n"
        )
        rendered = on_page_markdown(markdown, page=page, config={"repo_url": "https://github.com/thanhhaictld/outpost-oss"}, files=Files())
        self.assertIn("[guide](application/index.md)", rendered)
        self.assertIn("https://github.com/thanhhaictld/outpost-oss/blob/master/docs/runtime/execution-history.md#history", rendered)
        self.assertIn("https://github.com/thanhhaictld/outpost-oss/blob/master/deploy/preview/README.md", rendered)
        self.assertIn("[example](../runtime/execution-history.md)", rendered)


if __name__ == "__main__":
    unittest.main()
