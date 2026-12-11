#!/usr/bin/env python3
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("verify_release", ROOT / "scripts/verify-release.py")
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)
spec = importlib.util.spec_from_file_location("verify_preparation", ROOT / "scripts/verify-preparation.py")
preparation = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preparation)

spec = importlib.util.spec_from_file_location("metadata", ROOT / "scripts/check-release-metadata.py")
metadata = importlib.util.module_from_spec(spec)
spec.loader.exec_module(metadata)
spec = importlib.util.spec_from_file_location("update_pr", ROOT / "scripts/update-release-pr.py")
update_pr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(update_pr)


class StaplerTests(unittest.TestCase):
    def run_stapler(self, failures):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "failures.json").write_text(json.dumps(failures))
            (root / "xcrun").write_text("#!" + os.sys.executable + "\n" + textwrap.dedent(r"""
                import json, pathlib, sys
                root = pathlib.Path(__file__).parent
                with (root / "calls").open("a") as stream:
                    stream.write(" ".join(sys.argv[1:]) + "\n")
                failures = json.loads((root / "failures.json").read_text())
                action = sys.argv[2]
                sequence = failures.get(action, [])
                if sequence:
                    status, message = sequence.pop(0)
                    (root / "failures.json").write_text(json.dumps(failures))
                    print(message)
                    sys.exit(status)
            """))
            (root / "sleep").write_text('#!/bin/sh\nprintf "%s\\n" "$1" >> "$(dirname "$0")/delays"\n')
            for name in ["xcrun", "sleep"]:
                (root / name).chmod(0o700)
            result = subprocess.run(["sh", str(ROOT / "scripts/staple.sh"), "App With Spaces.app"], env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ["PATH"]), capture_output=True, text=True)
            calls = (root / "calls").read_text().splitlines()
            delays = (root / "delays").read_text().splitlines() if (root / "delays").exists() else []
            return result, calls, delays

    def test_success_does_not_retry(self):
        result, calls, delays = self.run_stapler({})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, ["stapler staple App With Spaces.app", "stapler validate App With Spaces.app"])
        self.assertEqual(delays, [])

    def test_connection_loss_retries_both_actions(self):
        network = [68, "Error Domain=NSURLErrorDomain Code=-1005 connection lost"]
        result, calls, delays = self.run_stapler({"staple": [network, network], "validate": [network]})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(delays, ["15", "30", "15"])
        self.assertEqual(len(calls), 5)

    def test_connection_loss_exhausts_budget(self):
        network = [68, "Error Domain=NSURLErrorDomain Code=-1005 connection lost"]
        result, calls, delays = self.run_stapler({"staple": [network] * 4})
        self.assertEqual(result.returncode, 68)
        self.assertEqual(len(calls), 4)
        self.assertEqual(delays, ["15", "30", "45"])
        self.assertNotIn("stapler validate", "\n".join(calls))

    def test_other_errors_fail_immediately(self):
        for action in ["staple", "validate"]:
            for failure in [[68, "ticket invalid"], [65, "NSURLErrorDomain Code=-1005"]]:
                with self.subTest(action=action, failure=failure):
                    result, calls, delays = self.run_stapler({action: [failure]})
                    self.assertEqual(result.returncode, failure[0])
                    self.assertEqual(delays, [])
                    self.assertEqual(len(calls), 1 if action == "staple" else 2)


class ReleaseNotesTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.workflow = (ROOT / ".github/workflows/release.yml").read_text()
        self.notes = self.root / "docs/releases/v1.2.3.md"
        self.notes.parent.mkdir(parents=True)
        self.env = dict(os.environ, PASSLET_TAG="v1.2.3", RUNNER_TEMP=str(self.root), VERIFIED_SHA="a" * 40)

    def test_both_phases_require_nonempty_reviewed_notes(self):
        start = self.workflow.index('          notes="docs/releases/')
        end = self.workflow.index('          sha=$(git rev-parse', start)
        script = textwrap.dedent(self.workflow[start:end])
        for tag in ["v1.2.3", "v1.2.3-prepare"]:
            for contents in [None, "", "User-facing changes\n"]:
                with self.subTest(tag=tag, contents=contents):
                    self.notes.unlink(missing_ok=True)
                    if contents is not None:
                        self.notes.write_text(contents)
                    result = subprocess.run(["bash", "-euc", script], cwd=self.root, env=dict(self.env, PASSLET_TAG=tag), capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, bool(contents))

    def test_notes_are_set_when_creating_the_draft(self):
        self.notes.write_text("Reviewed changes and upgrade instructions.\n")
        binary = self.root / "bin"
        binary.mkdir()
        (binary / "git").write_text('#!/bin/sh\nif [ "$1" = rev-parse ]; then printf "%s\\n" "$VERIFIED_SHA"; fi\n')
        (binary / "gh").write_text("#!/usr/bin/env python3\n" + textwrap.dedent('''
            import json, pathlib, sys
            args = sys.argv[1:]
            event = {"args": args}
            if args[:2] == ["release", "create"]:
                event["notes"] = pathlib.Path(args[args.index("--notes-file") + 1]).read_text()
            with open("events.jsonl", "a") as stream:
                stream.write(json.dumps(event) + "\\n")
        '''))
        for path in binary.iterdir():
            path.chmod(0o700)
        prepared = self.root / "prepared"
        prepared.mkdir()
        (prepared / "fixture.zip").write_text("signed fixture")
        section = self.workflow.split("      - name: Publish the verified release\n", 1)[1]
        script = textwrap.dedent(section.split("        run: |\n", 1)[1].split("\n  documentation:", 1)[0])
        subprocess.run(["bash", "-euc", script], cwd=self.root, env=dict(self.env, PATH=str(binary) + os.pathsep + os.environ["PATH"]), check=True)
        events = [json.loads(line) for line in (self.root / "events.jsonl").read_text().splitlines()]
        self.assertEqual([e["args"][:2] for e in events], [["release", "create"], ["release", "upload"], ["release", "edit"]])
        self.assertEqual(events[0]["notes"], self.notes.read_text())
        self.assertIn("--draft", events[0]["args"])
        self.assertIn("--draft=false", events[-1]["args"])


class RequiredChecksTests(unittest.TestCase):
    def test_required_checks_fail_when_verification_or_full_tests_fail(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        section = workflow.split("  required:\n", 1)[1].split("\n  test:", 1)[0]
        script = textwrap.dedent(section.split("        run: |\n", 1)[1])
        env = dict(os.environ, METADATA_RESULT="success", VERIFIED="false", TEST_RESULT="success", PACKAGE_RESULT="success", INTEGRATION_RESULT="success")
        for verified in ["true", "false"]:
            result = subprocess.run(["bash", "-euc", script], env=dict(env, VERIFIED=verified))
            self.assertEqual(result.returncode, 0)
        for field in ["METADATA_RESULT", "TEST_RESULT", "PACKAGE_RESULT", "INTEGRATION_RESULT"]:
            for value in ["failure", "cancelled", "skipped", ""]:
                with self.subTest(field=field, value=value):
                    result = subprocess.run(["bash", "-euc", script], env=dict(env, **{field: value}))
                    self.assertNotEqual(result.returncode, 0)
        for value in ["failure", "cancelled", "skipped", ""]:
            result = subprocess.run(["bash", "-euc", script], env=dict(env, VERIFIED="true", METADATA_RESULT=value))
            self.assertNotEqual(result.returncode, 0)
        result = subprocess.run(["bash", "-euc", script], env=dict(env, VERIFIED=""))
        self.assertNotEqual(result.returncode, 0)


class PreparationTests(unittest.TestCase):
    def setUp(self):
        self.sha = "a" * 40
        self.pr = {
            "state": "open",
            "base": {"ref": "main", "repo": {"full_name": preparation.REPOSITORY}},
            "head": {"sha": self.sha, "repo": {"full_name": preparation.REPOSITORY}},
        }
        self.run = {"head_sha": self.sha, "path": ".github/workflows/ci.yml", "event": "pull_request", "status": "completed", "conclusion": "success"}

    def test_accepts_exact_pr_head_with_passing_ci(self):
        preparation.verify(self.sha, [self.pr], {"workflow_runs": [self.run]})

    def test_rejects_forks_closed_prs_wrong_bases_and_stale_heads(self):
        for path, value in [
            (("state",), "closed"),
            (("head", "repo"), None),
            (("head", "repo", "full_name"), "someone/passlet"),
            (("head", "sha"), "b" * 40),
            (("base", "ref"), "another-branch"),
            (("base", "repo", "full_name"), "someone/passlet"),
        ]:
            with self.subTest(field=path):
                pr = copy.deepcopy(self.pr)
                target = pr
                for name in path[:-1]:
                    target = target[name]
                target[path[-1]] = value
                with self.assertRaisesRegex(ValueError, "open PR"):
                    preparation.verify(self.sha, [pr], {"workflow_runs": [self.run]})
        with self.assertRaisesRegex(ValueError, "open PR"):
            preparation.verify(self.sha, [], {"workflow_runs": [self.run]})

    def test_metadata_update_rejects_moved_heads_and_foreign_runs(self):
        run = {"head_sha": self.sha, "head_branch": "v1.2.3-prepare", "event": "push", "path": ".github/workflows/release.yml", "repository": {"full_name": preparation.REPOSITORY}, "status": "completed", "conclusion": "success"}
        self.pr["head"]["ref"] = "chore/release"
        self.assertEqual(update_pr.select_pr(run, [self.pr]), ("1.2.3", "chore/release"))
        with self.assertRaises(ValueError):
            update_pr.select_pr(run, [self.pr, self.pr])
        for key, value in [("event", "pull_request"), ("conclusion", "failure"), ("head_branch", "main"), ("repository", {"full_name": "other/repo"})]:
            with self.subTest(field=key), self.assertRaises(ValueError):
                update_pr.select_pr(dict(run, **{key: value}), [self.pr])
        for key, value in [("sha", "b" * 40), ("ref", "main"), ("repo", {"full_name": "other/repo"})]:
            with self.subTest(field=key), self.assertRaises(ValueError):
                update_pr.select_pr(run, [dict(self.pr, head=dict(self.pr["head"], **{key: value}))])

    def test_rejects_missing_failed_pending_or_unrelated_ci(self):
        for field, value in [("head_sha", "b" * 40), ("path", ".github/workflows/other.yml"), ("event", "push"), ("status", "in_progress"), ("conclusion", "failure")]:
            with self.subTest(field=field):
                run = dict(self.run, **{field: value})
                with self.assertRaisesRegex(ValueError, "latest PR CI"):
                    preparation.verify(self.sha, [self.pr], {"workflow_runs": [run, self.run]})
        with self.assertRaisesRegex(ValueError, "latest PR CI"):
            preparation.verify(self.sha, [self.pr], {"workflow_runs": []})


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name) / "repo"
        self.root.mkdir()
        self.artifacts = self.root.parent / "artifacts"
        self.artifacts.mkdir()
        for name in release.METADATA:
            target = self.root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, target)
        shutil.copytree(ROOT / "packaging/homebrew", self.root / "packaging/homebrew")
        (self.root / "app.go").write_text("base source\n")
        self.git("init", "-q")
        self.git("config", "user.email", "fixture@example.com")
        self.git("config", "user.name", "Fixture")
        self.git("config", "core.hooksPath", "/dev/null")
        self.commit()
        self.base = self.git("rev-parse", "HEAD").strip()
        (self.root / "app.go").write_text("reviewed source\n")
        (self.root / "docs").mkdir()
        (self.root / "docs/feature.mdx").write_text('# Feature\n<AddedIn version="unreleased" />\nFeature instructions.\n')
        self.commit()
        source = self.git("rev-parse", "HEAD").strip()
        self.run = {
            "id": 123,
            "head_sha": source,
            "head_branch": "v1.2.3-prepare",
            "event": "push",
            "path": ".github/workflows/release.yml",
            "repository": {"full_name": "ParetoSecurity/passlet"},
            "status": "completed",
            "conclusion": "success",
        }
        sums = ""
        for platform, suffix in release.ASSETS:
            name = f"passlet_1.2.3_{platform}.{suffix}"
            data = name.encode()
            (self.artifacts / name).write_bytes(data)
            sums += f"{hashlib.sha256(data).hexdigest()}  {name}\n"
        (self.artifacts / "passlet_1.2.3_SHA256SUMS").write_text(sums)
        release.package.generate("1.2.3", self.artifacts, self.root, 123, source, source=self.root)
        self.commit()

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True, stderr=subprocess.PIPE)

    def commit(self):
        self.git("add", ".")
        self.git("-c", "commit.gpgsign=false", "commit", "-qm", "fixture")

    def verify(self):
        release.verify("1.2.3", self.artifacts, self.run, self.root)

    def test_release_converts_labels_without_editing_examples(self):
        self.assertIn('version="1.2.3"', (self.root / "docs/feature.mdx").read_text())
        text = '<AddedIn version="unreleased" />\n```mdx\n<AddedIn version="unreleased" />\n```\n'
        updated = release.package.docs_release.released_text(text, "1.2.3")
        self.assertEqual(updated.count('version="1.2.3"'), 1)
        self.assertEqual(updated.count('version="unreleased"'), 1)
        self.assertEqual(release.package.docs_release.released_text(updated, "1.2.3"), updated)
        with self.assertRaises(ValueError):
            release.package.docs_release.released_text(text, "unreleased")
        self.verify()

    def test_rejects_arbitrary_doc_edits_after_preparation(self):
        path = self.root / "docs/feature.mdx"
        path.write_text(path.read_text() + "Unreviewed instructions.\n")
        self.commit()
        with self.assertRaisesRegex(ValueError, "documentation differs"):
            self.verify()

    def test_rejects_unconverted_labels(self):
        path = self.root / "docs/feature.mdx"
        path.write_text(path.read_text().replace("1.2.3", "unreleased"))
        self.commit()
        with self.assertRaisesRegex(ValueError, "documentation differs"):
            self.verify()

    def test_metadata_fast_path_requires_unchanged_source(self):
        self.assertEqual(metadata.candidate(self.root), ("1.2.3", 123))
        (self.root / "app.go").write_text("changed product code\n")
        self.commit()
        self.assertIsNone(metadata.candidate(self.root))

    def test_metadata_fast_path_does_not_accept_arbitrary_doc_changes(self):
        (self.root / "docs/feature.mdx").write_text("changed documentation\n")
        self.commit()
        self.assertIsNone(metadata.candidate(self.root))

    def test_final_tag_matches_prepared_assets_and_both_plugins(self):
        self.verify()

    def test_accepts_squashed_source_and_metadata_without_ancestry(self):
        self.git("reset", "--soft", self.base)
        self.commit()
        result = subprocess.run(["git", "merge-base", "--is-ancestor", self.run["head_sha"], "HEAD"], cwd=self.root)
        self.assertEqual(result.returncode, 1)
        self.verify()

    def test_rejects_unprepared_changes_in_squash(self):
        self.git("reset", "--soft", self.base)
        (self.root / "app.go").write_text("unprepared squash resolution\n")
        self.commit()
        with self.assertRaisesRegex(ValueError, "Source changed"):
            self.verify()

    def test_rejects_wrong_or_unsuccessful_workflow(self):
        for key, value in {
            "id": 456,
            "head_sha": "0" * 40,
            "head_branch": "v9.9.9-prepare",
            "event": "pull_request",
            "path": ".github/workflows/ci.yml",
            "repository": {"full_name": "someone/else"},
            "status": "in_progress",
            "conclusion": "failure",
        }.items():
            with self.subTest(field=key):
                run = dict(self.run, **{key: value})
                with self.assertRaisesRegex(ValueError, "successful preparation"):
                    release.verify("1.2.3", self.artifacts, run, self.root)

    def test_rejects_source_changes_since_preparation(self):
        (self.root / "app.go").write_text("unprepared source\n")
        self.commit()
        with self.assertRaisesRegex(ValueError, "Source changed"):
            self.verify()

    def test_rejects_previous_release_metadata_or_plugin_versions(self):
        for name in sorted(release.METADATA):
            with self.subTest(file=name):
                target = self.root / name
                original = target.read_bytes()
                target.write_bytes(original.replace(b"1.2.3", b"1.2.2"))
                with self.assertRaisesRegex(ValueError, "Tagged metadata"):
                    self.verify()
                target.write_bytes(original)

    def test_rejects_missing_provenance(self):
        path = self.root / "packaging/release.json"
        manifest = json.loads(path.read_text())
        del manifest["preparation"]
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "preparation run"):
            self.verify()

    def test_rejects_plugin_changes_beyond_version(self):
        for name in ["plugins/passlet-dev/plugin.json", "plugins/passlet-dev/.claude-plugin/plugin.json"]:
            with self.subTest(manifest=name):
                path = self.root / name
                original = path.read_bytes()
                manifest = json.loads(original)
                manifest["description"] = "unprepared plugin change"
                path.write_text(json.dumps(manifest, indent=2) + "\n")
                with self.assertRaisesRegex(ValueError, "beyond its version"):
                    self.verify()
                path.write_bytes(original)

    def test_rejects_corrupted_missing_and_extra_assets(self):
        archive = self.artifacts / "passlet_1.2.3_linux_amd64.tar.gz"
        original = archive.read_bytes()
        archive.write_bytes(b"corrupted")
        with self.assertRaisesRegex(ValueError, "checksums"):
            self.verify()
        archive.unlink()
        with self.assertRaisesRegex(ValueError, "exactly"):
            self.verify()
        archive.write_bytes(original)
        (self.artifacts / "unexpected").write_text("extra")
        with self.assertRaisesRegex(ValueError, "exactly"):
            self.verify()

    def test_publishes_archives_and_linux_packages(self):
        self.assertEqual(release.ASSETS, [
            ("macos", "zip"),
            ("linux_amd64", "tar.gz"), ("linux_amd64", "deb"), ("linux_amd64", "rpm"),
            ("linux_arm64", "tar.gz"), ("linux_arm64", "deb"), ("linux_arm64", "rpm"),
        ])

    def test_rejects_consistently_replaced_archives_and_checksums(self):
        sums = self.artifacts / "passlet_1.2.3_SHA256SUMS"
        original_sums = sums.read_text()
        for platform, suffix in release.ASSETS:
            with self.subTest(asset=f"{platform}.{suffix}"):
                archive = self.artifacts / f"passlet_1.2.3_{platform}.{suffix}"
                original = archive.read_bytes()
                archive.write_bytes(b"different signed build")
                sums.write_text(original_sums.replace(hashlib.sha256(original).hexdigest(), hashlib.sha256(b"different signed build").hexdigest()))
                try:
                    with self.assertRaisesRegex(ValueError, "Tagged metadata"):
                        self.verify()
                finally:
                    archive.write_bytes(original)
                    sums.write_text(original_sums)


if __name__ == "__main__":
    unittest.main()
