"""Resolve repository-relative Markdown links for the published documentation."""
from pathlib import Path
import re
from urllib.parse import quote, unquote, urlsplit, urlunsplit

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
LINK = re.compile(r"(?<!!)\]\(([^\s)]+)(?=\s|\))")


def on_page_markdown(markdown, *, page, config, files):
    """Keep local links in Markdown while linking unpublished files on GitHub."""
    source = Path(page.file.abs_src_path)
    inside_fence = False
    result = []
    for line in markdown.splitlines(keepends=True):
        if line.lstrip().startswith(("```", "~~~")):
            inside_fence = not inside_fence
        if inside_fence:
            result.append(line)
            continue

        def rewrite(match):
            parts = urlsplit(match.group(1))
            if parts.scheme or parts.netloc or not parts.path or parts.path.startswith("/"):
                return match.group(0)
            target = (source.parent / unquote(parts.path)).resolve()
            if not target.is_relative_to(ROOT) or not target.exists():
                return match.group(0)
            if target.is_relative_to(DOCS):
                doc_path = target.relative_to(DOCS).as_posix()
                item = files.get_file_from_path(doc_path)
                if item is not None and item.inclusion.is_included():
                    return match.group(0)
            kind = "tree" if target.is_dir() else "blob"
            repo_path = quote(target.relative_to(ROOT).as_posix(), safe="/")
            repo = urlsplit(config["repo_url"].rstrip("/"))
            url = urlunsplit((repo.scheme, repo.netloc, repo.path + "/" + kind + "/master/" + repo_path, parts.query, parts.fragment))
            return "](" + url

        result.append(LINK.sub(rewrite, line))
    return "".join(result)
