#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for documentation versioning and link preparation."""

import contextlib
import fnmatch
import io
import json
import posixpath
import re
import tempfile
import tomllib
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

import docs_versions as dv
import prepare_docs_links as phd


REPO_ROOT = Path(__file__).resolve().parent.parent


class DocsVersionsTest(unittest.TestCase):
    def test_version_scripts_share_segment_rules_and_storage_prefix(self):
        patterns = []
        storage_prefixes = []
        for name in ("version-switcher.js", "version-search.js"):
            source = (REPO_ROOT / "docs/javascripts" / name).read_text()
            match = re.search(r"const VERSION_SEGMENT = /(.+)/;", source)
            self.assertIsNotNone(match, f"{name} must define VERSION_SEGMENT")
            patterns.append(re.compile(match.group(1)))
            storage = re.search(r'const (?:VERSION_)?STORAGE_PREFIX = "([^"]+)";', source)
            self.assertIsNotNone(storage, f"{name} must define STORAGE_PREFIX")
            storage_prefixes.append(storage.group(1))
        self.assertEqual(patterns[0].pattern, patterns[1].pattern)
        self.assertEqual(storage_prefixes[0], storage_prefixes[1])

        for segment in ("main", "latest", "0.3", "12.34", "0", "0.3.1", "v0.3", "0.x", "٠.٣"):
            with self.subTest(segment=segment):
                python_accepts = segment in (dv.MAIN, dv.LATEST) or bool(dv.MINOR_RE.fullmatch(segment))
                for pattern in patterns:
                    self.assertEqual(bool(pattern.fullmatch(segment)), python_accepts)

    def test_latest_uses_numeric_not_lexicographic_order(self):
        entries = []
        for minor in ("0.9", "0.10", "0.2"):
            entries = dv.build_manifest(entries, minor)
        self.assertEqual([entry["version"] for entry in entries], ["0.10", "0.9", "0.2", "main"])
        self.assertEqual(dv.latest_version(entries), "0.10")

    def test_main_is_latest_before_first_final_release(self):
        entries = dv.build_manifest([], dv.MAIN)
        self.assertEqual(entries, [{"version": "main", "title": dv.MAIN_TITLE, "aliases": ["latest"]}])
        self.assertEqual(dv.latest_version(entries), "main")
        entries = dv.build_manifest(entries, "0.3", "0.3.0")
        self.assertEqual(entries[-1], {"version": "main", "title": dv.MAIN_TITLE, "aliases": []})
        self.assertEqual(entries[0]["aliases"], ["latest"])
        self.assertEqual(dv.latest_version(entries), "0.3")

    def test_patch_release_overwrites_minor_entry(self):
        entries = dv.build_manifest([], "0.3", "0.3.0")
        entries = dv.build_manifest(entries, "0.3", "0.3.1")
        self.assertEqual([entry["version"] for entry in entries], ["0.3", "main"])
        self.assertEqual(entries[0]["release"], "0.3.1")

    def test_re_finalize_without_release_clears_stale_release(self):
        entries = dv.build_manifest([], "0.3", "0.3.1")
        self.assertNotIn("release", dv.build_manifest(entries, "0.3")[0])

    def test_downgrade_refused_unless_forced(self):
        entries = dv.build_manifest([], "0.3", "0.3.2")
        with self.assertRaises(dv.DocsVersionError):
            dv.check_not_downgrade(entries, "0.3", "0.3.1")
        dv.check_not_downgrade(entries, "0.3", "0.3.1", force=True)
        dv.check_not_downgrade(entries, "0.3", "0.3.2")

    def test_invalid_arguments_rejected(self):
        cases = [
            ("0.3", "0.3.0rc1"),
            ("٠.٣", None),
            ("0.3", "0.4.0"),
            ("main", "0.3.0"),
            ("root", "0.3.0"),
            ("v0.3", None),
            ("0.3.1", None),
        ]
        for target, release in cases:
            with self.subTest(target=target, release=release):
                with self.assertRaises(dv.DocsVersionError):
                    dv.validate_args(target, release)

    @staticmethod
    def make_site(root: Path, minor: str = "0.3", landing: bool = False):
        pages = ["index.html", "guide/index.html", "guide/page.html", "404.html"]
        if landing:
            pages.append(f"{dv.LANDING_PAGE}/index.html")
        for relative in pages:
            path = root / minor / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("<html></html>")

    def test_latest_redirects_are_relative_and_keep_hash_and_query(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_site(root)
            self.assertEqual(dv.write_latest_redirects(root, "0.3"), 3)
            index = (root / "latest/index.html").read_text()
            self.assertIn('"../0.3/getting-started/"', index)
            self.assertIn("location.search + location.hash", index)
            self.assertIn('"../../0.3/guide/"', (root / "latest/guide/index.html").read_text())
            self.assertIn('"../../0.3/guide/page.html"', (root / "latest/guide/page.html").read_text())

    def test_redirect_page_escapes_url_and_label(self):
        page = dv.redirect_page('../a<"b/', 'docs <"latest"')
        self.assertIn('href="../a&lt;&quot;b/"', page)
        self.assertIn("docs &lt;&quot;latest&quot;", page)
        script = page.split("<script>", 1)[1].split("</script>", 1)[0]
        self.assertIn("\\u003c", script)
        self.assertNotIn("<", script)

    def test_latest_redirects_replace_previous_alias(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_site(root, "0.3")
            dv.write_latest_redirects(root, "0.3")
            self.make_site(root, "0.4")
            (root / "0.4/guide/page.html").unlink()
            dv.write_latest_redirects(root, "0.4")
            self.assertFalse((root / "latest/guide/page.html").exists())
            self.assertIn('"../0.4/getting-started/"', (root / "latest/index.html").read_text())

    def test_finalize_writes_landing_manifest_and_latest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_site(root, landing=True)
            args = ["finalize", "--publish-dir", str(root), "--target", "0.3", "--release", "0.3.0"]
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(dv.main(args), 0)
            self.assertIn('new URL("getting-started/", location.href)', (root / "0.3/index.html").read_text())
            self.assertEqual(dv.latest_version(dv.load_manifest(root)), "0.3")
            self.assertTrue((root / "latest/index.html").is_file())

    def test_write_sitemap_index_preserves_shared_map_and_indexes_versions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sitemap-root.xml").write_text('<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"/>')
            (root / "0.3").mkdir()
            (root / "0.3/sitemap.xml").write_text("<urlset/>")
            (root / "latest").mkdir()
            (root / "latest/sitemap.xml").write_text("<urlset/>")
            dv.write_sitemap_index(root, [{"version": "0.3", "aliases": ["latest"]}])
            parsed = ET.parse(root / "sitemap.xml")
            self.assertEqual(parsed.getroot().tag.rsplit("}", 1)[-1], "sitemapindex")
            self.assertIn("/sitemap-root.xml", (root / "sitemap.xml").read_text())
            self.assertIn("/latest/sitemap.xml", (root / "sitemap.xml").read_text())

    def test_write_sitemap_index_renames_root_urlset_and_ignores_malformed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sitemap.xml").write_text('<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"/>')
            dv.write_sitemap_index(root, [], root_build=True)
            self.assertTrue((root / "sitemap-root.xml").is_file())
            self.assertIn("sitemapindex", (root / "sitemap.xml").read_text())
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sitemap.xml").write_text("<broken")
            dv.write_sitemap_index(root, [], root_build=True)
            self.assertEqual((root / "sitemap.xml").read_text(), "<broken")

    def test_legacy_redirect_protects_real_page_and_replaces_generated_stub(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "latest/guide").mkdir(parents=True)
            (root / "latest/guide/index.html").write_text("latest")
            (root / "guide").mkdir()
            (root / "guide/index.html").write_text("real page")
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                self.assertEqual(dv.write_legacy_redirects(root), 0)
            self.assertIn("not overwriting real page", stderr.getvalue())
            self.assertEqual((root / "guide/index.html").read_text(), "real page")
            (root / "guide/index.html").write_text(
                dv.redirect_page("/superset-kubernetes-operator/latest/guide/", "latest")
                + dv.LEGACY_REDIRECT_MARKER,
                encoding="utf-8",
            )
            self.assertTrue(dv.is_legacy_redirect(root / "guide/index.html"))
            self.assertEqual(dv.write_legacy_redirects(root), 1)

    def test_finalize_refuses_a_version_without_the_landing_page(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_site(root)  # no getting-started/ page: the version root would redirect to a 404
            args = ["finalize", "--publish-dir", str(root), "--target", "0.3", "--release", "0.3.0"]
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                self.assertEqual(dv.main(args), 2)
            self.assertIn("getting-started", stderr.getvalue())
            self.assertFalse((root / dv.MANIFEST).exists())

    def test_load_manifest_rejects_malformed_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / dv.MANIFEST).write_text(
                json.dumps([{"version": "0.3", "title": "0.3", "aliases": []}, None])
            )

            with self.assertRaisesRegex(dv.DocsVersionError, "entry 1"):
                dv.load_manifest(root)

    def test_load_manifest_rejects_invalid_fields_and_duplicate_versions(self):
        invalid_manifests = [
            ([{"version": "0.3", "title": "0.3", "aliases": None}], "aliases"),
            (
                [
                    {"version": "0.3", "title": "0.3", "aliases": ["latest"]},
                    {"version": "0.4", "title": "0.4", "aliases": ["latest"]},
                    {"version": "main", "title": "main", "aliases": []},
                ],
                "only one version",
            ),
            (
                [
                    {"version": "0.3", "title": "0.3", "aliases": [], "release": "0.4.0"},
                    {"version": "main", "title": "main", "aliases": []},
                ],
                "does not belong",
            ),
            (
                [
                    {"version": "0.3", "title": "0.3", "aliases": [], "release": None},
                    {"version": "main", "title": "main", "aliases": []},
                ],
                "invalid 'release'",
            ),
            (
                [
                    {"version": "0.3", "title": "0.3", "aliases": []},
                    {"version": "0.3", "title": "duplicate", "aliases": []},
                ],
                "duplicate version",
            ),
            ([{"version": "0.3", "title": "0.3", "aliases": []}], "main.*entry"),
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for manifest, message in invalid_manifests:
                with self.subTest(message=message):
                    (root / dv.MANIFEST).write_text(json.dumps(manifest))
                    with self.assertRaisesRegex(dv.DocsVersionError, message):
                        dv.load_manifest(root)


class DocumentationLinkPreparationTest(unittest.TestCase):
    """Keeps docs, configs and SHARED_PAGES in sync, and pins the link rewrite rules."""

    @staticmethod
    def project_config(name: str) -> dict:
        with (REPO_ROOT / name).open("rb") as config_file:
            return tomllib.load(config_file)["project"]

    def test_version_search_override_is_configured(self):
        template = (REPO_ROOT / "overrides/main.html").read_text()
        self.assertIn("{% block scripts %}", template)
        self.assertLess(template.index("version-search.js"), template.index("{{ super() }}"))
        for name in ("zensical-unversioned.toml", "zensical-versioned.toml"):
            with self.subTest(config=name):
                project = self.project_config(name)
                self.assertEqual(project["theme"]["custom_dir"], "overrides")
                extra = project.get("extra_javascript", [])
                self.assertFalse(any("version-search" in str(item) for item in extra))

    @classmethod
    def excludes(cls, name: str) -> list[str]:
        patterns = cls.project_config(name)["exclude_docs"].splitlines()
        # fnmatch only agrees with gitignore-style matching for plain paths and simple
        # globs, so fail loudly on anything fancier instead of passing or failing wrongly.
        for pattern in patterns:
            if pattern.startswith(("/", "!", "#")) or pattern.endswith("/"):
                raise AssertionError(f"{name}: exclude_docs pattern {pattern!r} is not supported by these tests")
        return patterns

    @staticmethod
    def matches(page: str, patterns: list[str]) -> bool:
        return any(fnmatch.fnmatchcase(page, pattern) for pattern in patterns)

    @staticmethod
    def doc_pages() -> list[str]:
        docs_dir = REPO_ROOT / "docs"
        return sorted(path.relative_to(docs_dir).as_posix() for path in docs_dir.rglob("*.md"))

    def test_shared_pages_match_zensical_configs(self):
        # Shared pages are the ones the versioned build excludes and the unversioned build keeps.
        # Equality also proves every listed page exists and no root-only page is missing.
        versioned_excludes = self.excludes("zensical-versioned.toml")
        unversioned_excludes = self.excludes("zensical-unversioned.toml")
        root_only = {
            page
            for page in self.doc_pages()
            if self.matches(page, versioned_excludes) and not self.matches(page, unversioned_excludes)
        }
        self.assertEqual(root_only, set(phd.SHARED_PAGES))

    def test_site_path_prefix_matches_site_url(self):
        site_origin, site_path_prefix = phd.site_urls()
        canonical_site_url = f"{site_origin}{site_path_prefix}/"
        for name in ("zensical.toml", "zensical-unversioned.toml", "zensical-versioned.toml"):
            site_url = self.project_config(name).get("site_url")
            if not site_url:
                continue
            expected = (
                f"{site_origin}{site_path_prefix}/latest/"
                if name == "zensical-versioned.toml"
                else canonical_site_url
            )
            with self.subTest(config=name):
                self.assertEqual(site_url, expected)

    def test_theme_preference_scope_is_shared_across_configs(self):
        configs = ("zensical.toml", "zensical-unversioned.toml", "zensical-versioned.toml")
        scopes = {self.project_config(name)["extra"]["scope"] for name in configs}
        _, site_path_prefix = phd.site_urls()
        self.assertEqual(scopes, {f"{site_path_prefix}/"})

    def test_navigation_trees_agree_across_configs(self):
        configs = ("zensical.toml", "zensical-unversioned.toml", "zensical-versioned.toml")

        def navigation_shape(items):
            return tuple(
                (
                    label,
                    navigation_shape(value) if isinstance(value, list) else None,
                )
                for item in items
                for label, value in item.items()
            )

        shapes = {
            name: navigation_shape(self.project_config(name)["nav"])
            for name in configs
        }
        expected = shapes[configs[0]]
        for name in configs[1:]:
            with self.subTest(config=name):
                self.assertEqual(shapes[name], expected)

    def test_unsupported_link_syntax_does_not_cross_sections(self):
        # The rewriter only handles inline markdown links. Reference-style definitions and
        # raw HTML links would silently break if they point into the other section.
        reference = re.compile(r"^\s*\[[^\]]+\]:\s*<?(\S+?)>?(?:\s|$)", re.MULTILINE)
        html_link = re.compile(r"""\b(?:href|src)=["']([^"']+)["']""")
        docs_dir = REPO_ROOT / "docs"

        for page in self.doc_pages():
            text = (docs_dir / page).read_text()
            for target in reference.findall(text) + html_link.findall(text):
                link_path = target.partition("#")[0]
                if not link_path or link_path.startswith("/") or "://" in link_path:
                    continue
                resolved = posixpath.normpath(posixpath.join(posixpath.dirname(page), link_path))
                if not resolved.endswith(".md") or not (docs_dir / resolved).is_file():
                    continue
                with self.subTest(page=page, target=target):
                    self.assertEqual(
                        page in phd.SHARED_PAGES,
                        resolved in phd.SHARED_PAGES,
                        f"{page} links to {resolved} across sections with syntax the rewriter does not handle",
                    )

    def test_shared_links_are_rewritten_under_project_path(self):
        with tempfile.TemporaryDirectory() as directory:
            docs_dir = Path(directory)
            (docs_dir / "reference").mkdir()
            index = docs_dir / "index.md"
            index.write_text("[Shared](reference/security.md#scope)")
            (docs_dir / "reference/security.md").write_text("Shared security page")

            self.assertTrue(phd.rewrite_file(index, docs_dir))
            self.assertEqual(
                index.read_text(),
                "[Shared](/superset-kubernetes-operator/reference/security/#scope)",
            )

    def test_links_inside_fenced_code_blocks_are_not_rewritten(self):
        with tempfile.TemporaryDirectory() as directory:
            docs_dir = Path(directory)
            (docs_dir / "reference").mkdir()
            page = docs_dir / "index.md"
            page.write_text(
                "[Live](reference/security.md)\n\n"
                "```markdown\n[Example](reference/security.md)\n```\n"
            )
            (docs_dir / "reference/security.md").write_text("Shared security page")

            phd.rewrite_file(page, docs_dir)

            self.assertEqual(
                page.read_text(),
                "[Live](/superset-kubernetes-operator/reference/security/)\n\n"
                "```markdown\n[Example](reference/security.md)\n```\n",
            )

    def test_fence_variants_and_unclosed_fence(self):
        source = "[A](x.md)\n~~~md\n[B](x.md)\n~~~~\n[C](x.md)\n````python\n[D](x.md)\n``````\n[E](x.md)\n```code```\n[F](x.md)\n    ```\n[G](x.md)\n"
        rewritten = phd.rewrite_outside_fenced_code(source, lambda match: "](/rewritten)")
        self.assertIn("](/rewritten)", rewritten)
        self.assertIn("[B](x.md)", rewritten)
        self.assertIn("[D](x.md)", rewritten)
        self.assertIn("[F](/rewritten)", rewritten)
        self.assertIn("[G](/rewritten)", rewritten)

    def test_shared_links_to_versioned_pages_use_project_and_version_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            docs_dir = Path(directory)
            (docs_dir / "reference").mkdir()
            (docs_dir / "user-guide").mkdir()
            index = docs_dir / "index.md"
            index.write_text(
                "[Guide home](user-guide/index.md) "
                "[Configuration](user-guide/configuration.md?tab=redis#cache)"
            )
            (docs_dir / "reference/security.md").write_text("Shared security page")
            (docs_dir / "user-guide/index.md").write_text("Guide home")
            (docs_dir / "user-guide/configuration.md").write_text("Versioned page")

            pages = phd.versioned_page_urls(docs_dir, "latest")
            self.assertTrue(phd.rewrite_file(index, docs_dir, versioned_pages=pages))
            self.assertEqual(
                index.read_text(),
                "[Guide home](/superset-kubernetes-operator/latest/user-guide/) "
                "[Configuration](/superset-kubernetes-operator/latest/user-guide/configuration/?tab=redis#cache)",
            )

    def test_versioned_page_keeps_links_to_other_versioned_pages_relative(self):
        with tempfile.TemporaryDirectory() as directory:
            docs_dir = Path(directory)
            (docs_dir / "user-guide").mkdir()
            page = docs_dir / "user-guide/index.md"
            page.write_text("[Configuration](configuration.md)")
            (docs_dir / "user-guide/configuration.md").write_text("Configuration")

            pages = phd.versioned_page_urls(docs_dir, "latest")
            phd.rewrite_file(page, docs_dir, versioned_pages=pages)

            self.assertEqual(page.read_text(), "[Configuration](configuration.md)")


if __name__ == "__main__":
    unittest.main()
