# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""OpenAgenticFramework#698: the documentation-only decision that lets a docs pull request skip
the expensive jobs.

Two halves. The rules in scripts/ci_docs_only.py, including the ways of not knowing, which must
all answer `false`; and the gate in test.yml and image.yml, read as indented TEXT rather than as
YAML, because this repository's suites may use the standard library alone.

A gated job SKIPPING on a confident documentation-only verdict is the whole point; what must
never happen is a skip caused by **uncertainty**. The gate closes three uncertainty paths and each
one has its own check below:

* `!cancelled() &&` first, so a `changes` job that crashed still runs the gated job. Without it
  the default is `success()`, and a failed `changes` would SKIP the gated job -- `db-tests` is a
  required check and **GitHub counts a skipped required check as passing**, so that fault merges
  an untested change;
* `!= 'true'`, so an empty or missing output runs the job rather than skipping it;
* `github.event_name != 'pull_request'`, so a push to main is never gated.

Three more faults of the same family:

* a gated job that no longer reads the answer at all, so the saving disappears;
* the classifier run from the pull request's own checkout, so a pull request can edit the rules
  that decide whether its own tests run;
* a cheap job that starts reading the answer, which buys nothing and loses a check;
* this file running only inside a GATED job. Markdown in a new top-level directory classifies
  light -- that is rule 1, not a defect -- and the `TrackedMarkdown` inventory below is what makes
  such a path loud. A guard that runs only in a gated job is silent on exactly the pull request
  that adds one, because the gate skips that job. `test_an_ungated_job_runs_this_suite` asserts
  that an ungated job runs this file; measured, the ungated and required `test` job collects all
  of it.

There is no `heavy` runner label here to derive the gated set from, as glue derives it, so the sets
below are declared -- and `test_every_job_is_classified` is what keeps a declared list honest: a
new job in either workflow belongs to one of the three sets or the suite goes red and says so.
"""

import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "ci_docs_only.py"
WORKFLOWS = ROOT / ".github" / "workflows"
sys.path.insert(0, str(ROOT / "scripts"))
import ci_docs_only as cdo  # noqa: E402

GATE = "(github.event_name != 'pull_request' || needs.changes.outputs.docs_only != 'true')"

# The expensive jobs that read the decision, and the cheap ones that must not. Worked out from
# this repository's own workflows and the measurement on #698 (11 jobs, 11 minutes for one pull
# request head, `db-tests` the longest at about 6 minutes):
#
#   test.yml   `db-tests`  a Postgres service, the pinned oaf-api image, bootstrap, migrate and
#                          the whole suite. Gated at STEP level: it is a required check, and
#                          tests/test_ci_draft_gate.py refuses a required job any job-level `if:`
#                          because a skipped required check counts as passing. So it decides for
#                          itself, always runs and always reports, and its steps are what skip.
#              `test`      ruff, mypy, oaf-lint and the suite without tests/db or tests/contract.
#                          Cheap and REQUIRED, so it stays ungated: a markdown change still gets
#                          lint, types and the unit suite.
#   image.yml  `image`     a Docker build, a negative control build and a digest smoke test.
#                          Gated.
#
# ci.yml (`validate`) and licences.yml (`licences`) are cheap and are not touched: `validate` is
# the job that markdown-lints `**/*.md`, so it must keep running on exactly the changes this gate
# makes light. gates.yml and kernel-contract.yml do not run on a pull request at all.
GATED = {"image.yml": ("image",)}
STEP_GATED = {"test.yml": "db-tests"}
UNGATED = {"test.yml": ("test",), "image.yml": ()}
# The jobs each workflow holds. `changes` exists only where a job reads it.
ALL_JOBS = {"image.yml": {"changes", "image"}, "test.yml": {"test", "db-tests"}}

# The first job-level gated job, which is the one a plant below lands on.
FIRST_GATED = "image"

# A step gate: the pull-request-only clause first, so only a pull request can ever skip.
PR_ONLY = "github.event_name != 'pull_request' ||"
STEP_GATE = "${{ " + PR_ONLY + " steps.decide.outputs.docs_only != 'true' }}"
# The one step of the step-gated job that is not gated on the decision, and the whole condition it
# carries: the draft rule alone. It removes a directory that does not exist on a documentation
# change, and it must still run after a failure.
CLEANUP_STEP = "remove the secrets directory"
CLEANUP_IF = (
    "if: ${{ (always()) && !(github.event_name == 'pull_request' && "
    "github.event.pull_request.draft) }}"
)
FROM_BASE = 'git show "$BASE:scripts/ci_docs_only.py" > "$cls"'
RUN_BASE = 'python3 -I "$cls"'

# The file holding this suite, and the workflow whose ungated job has to run it. The inventory
# case below guards "a markdown path nobody has classified yet", and on the very pull request that
# adds one the classifier answers LIGHT -- so if this file ran only inside a gated job, that job
# would skip and the guard would never execute. A check disabled by precisely the condition it
# exists to detect is the fault family this repository keeps paying for, so the property is
# asserted rather than assumed: see `test_an_ungated_job_runs_this_suite`.
GUARD_SUITE = "tests/test_ci_docs_only.py"
GUARD_WORKFLOW = "test.yml"

_JOB = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$")
_KEY4 = re.compile(r"^    ([A-Za-z0-9_-]+):\s*(.*)$")


def job_blocks(text: str) -> dict[str, list[str]]:
    """Each job's lines, keyed by job id, read from under the top-level `jobs:`."""
    lines = text.splitlines()
    try:
        start = lines.index("jobs:")
    except ValueError:  # pragma: no cover - a workflow with no jobs: is not a quiet case
        raise AssertionError("no top-level `jobs:` in the workflow") from None
    out: dict[str, list[str]] = {}
    current = None
    for line in lines[start + 1 :]:
        if line and not line.startswith((" ", "\t", "#")):
            break  # a top-level key after `jobs:`; the jobs mapping has ended
        found = _JOB.match(line)
        if found:
            current = found.group(1)
            out[current] = []
            continue
        if current is not None:
            out[current].append(line)
    return out


def _key(block: list[str], name: str) -> str | None:
    for line in block:
        found = _KEY4.match(line)
        if found and found.group(1) == name:
            return found.group(2).strip()
    return None


def gate_problems(text: str, gated: tuple[str, ...], ungated: tuple[str, ...]) -> list[str]:
    """What is wrong with how one workflow reads the decision; empty when nothing is."""
    problems = []
    blocks = job_blocks(text)
    if gated and "changes" not in blocks:
        problems.append("no `changes` job")
    for name in gated:
        if name not in blocks:
            problems.append(f"no `{name}` job")
            continue
        block = blocks[name]
        needs = (_key(block, "needs") or "").replace("[", " ").replace("]", " ")
        if "changes" not in needs.replace(",", " ").split():
            problems.append(f"{name} does not need `changes`")
        cond = _key(block, "if") or ""
        if not cond.startswith("${{ !cancelled() && "):
            problems.append(
                f"{name}: `if:` does not start with !cancelled(), so a failed `changes` skips it"
            )
        if GATE not in cond:
            problems.append(f"{name}: `if:` does not carry the documentation-only gate")
        # The two remaining uncertainty paths, named separately from the whole-gate check above so
        # a failure says WHICH way a gated job could be skipped by something other than a verdict.
        if "needs.changes.outputs.docs_only != 'true'" not in cond:
            problems.append(
                f"{name}: does not compare the output with != 'true', so an empty or missing "
                "output could skip it"
            )
        # The clause is looked for BESIDE the docs_only comparison, not anywhere in the condition:
        # a job that also carries the draft gate holds the same words in that clause.
        if "github.event_name != 'pull_request' || needs.changes.outputs.docs_only" not in cond:
            problems.append(f"{name}: does not exempt a push to main from the gate")
    if "changes" in blocks:
        body = "\n".join(line for line in blocks["changes"] if not line.lstrip().startswith("#"))
        if (
            'git show "$BASE:scripts/ci_docs_only.py" > "$cls"' not in body
            or 'python3 -I "$cls"' not in body
        ):
            problems.append("`changes` does not run the classifier from the base revision")
        if 'scripts/ci_docs_only.py "$BASE"' in body or "python3 -I scripts/" in body:
            problems.append("`changes` runs the pull request's own copy of the classifier")
    for name in ungated:
        if name in blocks and "needs.changes" in "\n".join(blocks[name]):
            problems.append(f"cheap job {name} reads the decision")
    return problems


def _steps(block: list[str]) -> list[str]:
    """The job's steps, each as one chunk of text, comment-only lines dropped."""
    text = "\n".join(line for line in block if not line.lstrip().startswith("#"))
    found = re.search(r"^    steps:\n", text, re.M)
    if not found:
        return []
    parts = re.split(r"(?m)^(?=      - )", text[found.end() :])
    return [p for p in parts if p.lstrip().startswith("- ")]


def step_gate_problems(text: str, job: str) -> list[str]:
    """What is wrong with how a REQUIRED job decides for itself; empty when nothing is.

    Read as text. The job must always run (no job-level `if:`, no `needs:`), contain a `decide`
    step, take the classifier from the base revision, and gate EVERY later step on the answer with
    the pull-request-only clause first -- bar the one named cleanup step, which carries only the
    draft rule. Both ways a gate can be wrong are named apart: no gate at all runs the expensive
    work on documentation; a gate without the clause skips it on a documentation-only push to
    main, the one ref that must always be fully tested.
    """
    out: list[str] = []
    blocks = job_blocks(text)
    if job not in blocks:
        return [f"no `{job}` job"]
    block = blocks[job]
    if _key(block, "if") is not None:
        out.append(f"{job}: required, must have no job-level if")
    if _key(block, "needs") is not None:
        out.append(f"{job}: required, must not depend on a job that can fail or skip")
    steps = _steps(block)
    found = [i for i, s in enumerate(steps) if "id: decide" in s]
    if not found:
        return out + [f"{job}: no step decides whether the change is documentation-only"]
    at = found[0]
    if FROM_BASE not in steps[at] or RUN_BASE not in steps[at]:
        out.append(f"{job}: decide step does not run the classifier from the base revision")
    if 'scripts/ci_docs_only.py "$BASE"' in steps[at] or "python3 -I scripts/" in steps[at]:
        out.append(f"{job}: decide step runs the pull request's own copy of the classifier")
    for step in steps[at + 1 :]:
        title = step.strip().splitlines()[0].removeprefix("- ").strip()
        if f"name: {CLEANUP_STEP}" in step:
            if CLEANUP_IF not in step:
                out.append(f"{job}: step {CLEANUP_STEP!r} lost its draft-only condition")
        elif STEP_GATE in step:
            continue
        elif "steps.decide.outputs.docs_only" in step and PR_ONLY not in step:
            out.append(
                f"{job}: step {title!r} is gated without the pull-request-only clause, so a "
                "push to main can skip it"
            )
        else:
            out.append(f"{job}: step {title!r} runs on a documentation-only change")
    return out


def tracked_markdown() -> list[str]:
    """Every markdown file git tracks here, so the rules cannot go stale against the tree."""
    r = subprocess.run(
        ["git", "ls-files", "-z", "*.md", "*.MD", "*.markdown"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    return [p for p in r.stdout.split("\0") if p]


def inventory_guard_problems(text: str, ungated: tuple[str, ...]) -> list[str]:
    """Why this suite could fail to run in an ungated job; empty when nothing could.

    Read as text, like everything else here. Two blind spots, stated rather than papered over:
    an `--ignore` whose value is a shell variable cannot be resolved from the text (this
    repository has such lines, and flagging them would make the guard red on a legitimate
    workflow, which is how a guard gets deleted), and nothing here proves GitHub honours any of
    it. What it does catch is the realistic regression: this file excluded by name, or the job
    that runs it no longer being ungated.
    """
    problems = []
    blocks = job_blocks(text)
    runs = []
    for name in ungated:
        for line in blocks.get(name, []):
            cmd = line.strip()
            if "pytest" in cmd and "--collect-only" not in cmd:
                runs.append((name, cmd.replace('"', " ").replace("'", " ")))
    if not runs:
        problems.append(
            f"no ungated job in {GUARD_WORKFLOW} runs pytest, so {GUARD_SUITE} would run only "
            "in a job the gate can skip -- the one condition the inventory exists to detect"
        )
    for name, cmd in runs:
        tokens = cmd.split()
        for token in tokens:
            if not token.startswith("--ignore="):
                continue
            path = token[len("--ignore=") :].rstrip("/")
            if not path or path.startswith("$"):
                continue
            if GUARD_SUITE == path or GUARD_SUITE.startswith(path + "/"):
                problems.append(f"ungated job {name} excludes {GUARD_SUITE} (--ignore={path})")
        selected = [t for t in tokens if not t.startswith("-") and (t.endswith(".py") or "/" in t)]
        if selected and not any(
            GUARD_SUITE == s or GUARD_SUITE.startswith(s.rstrip("/") + "/") for s in selected
        ):
            problems.append(
                f"ungated job {name} selects {selected} only, which does not include {GUARD_SUITE}"
            )
    return problems


class TrackedMarkdown(unittest.TestCase):
    r"""The classifier against the real tree, not against paths this file made up.

    A markdown file is not always documentation. In oaf-api two of them are shipped runtime assets
    loaded with `importlib.resources` and asserted by a test inside `db-tests`, so a change to one
    MUST run that suite. Nothing of that shape exists here today -- `git ls-files src | grep -v
    '\.py$'` is empty and no module uses `importlib.resources` -- and `src/` is in HEAVY_MD_DIRS
    anyway, so the first such file arrives heavy. These assertions are what keeps that true.
    """

    def test_the_inventory_is_not_empty(self):
        # The positive control. Without it every assertion below passes on an empty list, which is
        # exactly what a `git ls-files` that failed to match would hand them.
        self.assertGreaterEqual(len(tracked_markdown()), 10, tracked_markdown())

    def test_every_tracked_markdown_file_sits_where_the_rules_expect(self):
        # At the repository root, under docs/, allowlisted by exact path, or under a
        # code-adjacent directory. Anything else is a place nobody has decided about: say so
        # rather than classify it by accident.
        strays = [
            p
            for p in tracked_markdown()
            if "/" in p
            and p not in cdo.LIGHT_PATHS
            and not p.startswith("docs/")
            and not p.startswith(cdo.HEAVY_MD_DIRS)
        ]
        self.assertEqual(
            strays,
            [],
            "markdown in a directory the classifier has no rule for: decide whether a gated job "
            "reads it, then add it to HEAVY_DOCS or its directory to HEAVY_MD_DIRS",
        )

    def test_an_ungated_job_runs_this_suite(self):
        """The inventory is only a guard if the gate cannot skip the job that runs it.

        A new top-level directory's markdown classifies LIGHT -- `prompts/system.md` is light by
        extension, and that is the ticket's rule 1, not a defect. The inventory above is what
        makes such a path loud. But a guard that runs only inside a gated job is silent on exactly
        the pull request that adds one, because the gate skips that job. So: an ungated job must
        run this file, and this asserts it rather than trusting it.
        """
        text = (WORKFLOWS / GUARD_WORKFLOW).read_text()
        self.assertEqual(inventory_guard_problems(text, UNGATED[GUARD_WORKFLOW]), [])
        self.assertTrue((ROOT / GUARD_SUITE).is_file(), GUARD_SUITE)

    def test_it_reports_this_suite_excluded_from_the_ungated_job(self):
        # The planted fault for the assertion above: the one line that would silence the inventory
        # without touching the inventory.
        text = (WORKFLOWS / GUARD_WORKFLOW).read_text()
        planted = text.replace("uv run pytest -q", f"uv run pytest -q --ignore={GUARD_SUITE}", 1)
        self.assertNotEqual(planted, text)
        self.assertEqual(
            inventory_guard_problems(planted, UNGATED[GUARD_WORKFLOW]),
            [f"ungated job test excludes {GUARD_SUITE} (--ignore={GUARD_SUITE})"],
        )

    def test_it_reports_the_suite_running_only_in_a_gated_job(self):
        # And the other way it goes silent: the job that runs it stops being ungated.
        text = (WORKFLOWS / GUARD_WORKFLOW).read_text()
        self.assertEqual(
            inventory_guard_problems(text, ()),
            [
                f"no ungated job in {GUARD_WORKFLOW} runs pytest, so {GUARD_SUITE} would run "
                "only in a job the gate can skip -- the one condition the inventory exists to "
                "detect"
            ],
        )

    def test_the_template_allowlist_matches_the_tree(self):
        """LIGHT_PATHS is exactly the markdown git tracks under `.github/` -- both directions.

        A FOURTH file appearing there is heavy by default, which is the safe direction, and this
        goes red so somebody decides about it instead of it sitting unclassified. A template that
        was deleted leaves a stale entry, and that goes red too.
        """
        tracked = {p for p in tracked_markdown() if p.startswith(".github/")}
        self.assertEqual(
            set(cdo.LIGHT_PATHS),
            tracked,
            "the prose-template allowlist and the markdown tracked under .github/ disagree: a new "
            "file there is HEAVY until someone checks whether a workflow or script reads it",
        )

    def test_no_markdown_shipped_with_the_source_reads_as_light(self):
        self.assertEqual([p for p in tracked_markdown() if p.startswith("src/")], [])
        self.assertFalse(cdo.classify("src/pkg/prompts/en.md")[0])

    def test_every_tracked_markdown_file_is_light_today(self):
        # True because no gated job here reads one. It is an inventory, not a rule: the moment a
        # markdown file arrives that a gated job does read, this goes red and the fix is to name
        # that path in HEAVY_DOCS -- which is exactly the prompt we want at that moment.
        heavy = sorted(p for p in tracked_markdown() if not cdo.classify(p)[0])
        self.assertEqual(heavy, [], "a tracked markdown file now classifies heavy")
        light = {p for p in tracked_markdown() if cdo.classify(p)[0]}
        self.assertTrue(
            light >= {"README.md", "docs/SPEC.md", ".github/pull_request_template.md"},
            light,
        )


class Classify(unittest.TestCase):
    def test_plain_documentation_is_light(self):
        for p in (
            "README.md",
            "CONTRIBUTING.md",
            "SECURITY.md",
            "docs/SPEC.md",
            "docs/development.md",
            "docs/how-it-works.md",
            "docs/index.md",
            "docs/platform.md",
            "docs/diagram.svg",
            "docs/img/flow.png",
        ):
            self.assertTrue(cdo.classify(p)[0], p)

    def test_this_repository_has_no_heavy_documentation_path(self):
        # Not an empty assertion by accident: nothing in scripts/, tests/, ci/ or src/ opens a
        # markdown file, so the list is empty on purpose and this records that it is.
        self.assertEqual(cdo.HEAVY_DOCS, ())

    def test_githubs_own_templates_are_light(self):
        # The three markdown files under .github/ are GitHub's prose templates and nothing in
        # .github/, scripts/, tests/, src/ or ci/ reads them, so a pull request that edits only
        # one of them must NOT pay for db-tests and the image build -- this gate's commonest case.
        for p in (
            ".github/pull_request_template.md",
            ".github/ISSUE_TEMPLATE/bug_report.md",
            ".github/ISSUE_TEMPLATE/feature_request.md",
        ):
            self.assertTrue(cdo.classify(p)[0], p)
        self.assertTrue(cdo.decide([".github/pull_request_template.md"])[0])

    def test_anything_else_under_github_is_heavy(self):
        """The allowlist is three paths, not a directory, and not a prefix.

        An earlier version exempted `.github/` wholesale. That made every FUTURE markdown file
        there light too, so an operational fixture dropped in later -- something a workflow or a
        script reads -- would have read as documentation and skipped the gated jobs. These are the
        near misses that an exact-path allowlist catches and a prefix one would not.
        """
        for p in (
            ".github/ISSUE_TEMPLATE/bug_report_v2.md",
            ".github/ISSUE_TEMPLATE/config.md",
            ".github/pull_request_template_old.md",
            ".github/PULL_REQUEST_TEMPLATE.md",  # a different path: git is case-sensitive
            ".github/release-notes.md",
            ".github/workflows/notes.md",
            # These three are the ones that actually DISTINGUISH equality from prefix, and they
            # are here because a mutation sweep found the first version of this test passing with
            # `path in LIGHT_PATHS` mutated to `path.startswith(LIGHT_PATHS)`. None of the six
            # above is a prefix extension of an allowlisted path, so none of them could tell the
            # two apart -- the test passed for a reason other than its name. `.mdx` is the
            # sharpest of the three: it is not markdown at all, so under prefix matching it would
            # be served LIGHT by the allowlist before the extension rule ever ran.
            ".github/pull_request_template.md.bak",
            ".github/pull_request_template.mdx",
            ".github/ISSUE_TEMPLATE/bug_report.md.old",
        ):
            self.assertFalse(cdo.classify(p)[0], p)
        self.assertFalse(cdo.decide([".github/release-notes.md"])[0])

    def test_markdown_where_it_may_be_a_fixture_or_template_is_heavy(self):
        for p in (
            "scripts/notes.md",
            "src/oaf_orchestrator/README.md",
            "tests/fixtures/a.md",
            "ci/oaf-api-image.md",
        ):
            self.assertFalse(cdo.classify(p)[0], p)

    def test_everything_else_is_heavy(self):
        for p in (
            ".github/workflows/test.yml",
            "pyproject.toml",
            "uv.lock",
            "Dockerfile",
            "ci/oaf-api-image",
            "scripts/db_setup.sh",
            "src/oaf_orchestrator/app.py",
            "tests/conftest.py",
            "README.MD",
            "docs.md.bak",
            "docsx/a.md.txt",
            # by extension: only .md anywhere, and .svg/.png under docs/, are light
            "docs/_config.yml",  # the one non-markdown file under docs/ today
            "docs/a.txt",
            "docs/a.json",
            "docs/a.py",
            "docs/a.sh",
            "docs/Makefile",
            "docs/a.SVG",
            "docs/a.PNG",
            "docs/a.jpg",
            "logo.svg",
            "assets/a.png",
        ):
            self.assertFalse(cdo.classify(p)[0], p)

    def test_a_prefix_is_a_directory_not_a_string_prefix(self):
        # `ci-notes.md` is not under `ci/`; `tests-plan.md` is not under `tests/`.
        self.assertTrue(cdo.classify("ci-notes.md")[0])
        self.assertTrue(cdo.classify("tests-plan.md")[0])


class Decide(unittest.TestCase):
    DOCS = ["docs/SPEC.md", "README.md"]

    def test_all_light_is_docs_only(self):
        self.assertTrue(cdo.decide(self.DOCS)[0])

    def test_one_heavy_path_makes_the_change_heavy(self):
        self.assertFalse(cdo.decide(self.DOCS + ["src/oaf_orchestrator/app.py"])[0])

    def test_the_jekyll_config_under_docs_makes_the_change_heavy(self):
        self.assertFalse(cdo.decide(self.DOCS + ["docs/_config.yml"])[0])

    def test_no_paths_is_not_docs_only(self):
        self.assertFalse(cdo.decide([])[0])


class Script(unittest.TestCase):
    """The script end to end against a throwaway repository."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name)
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env.update(
            GIT_AUTHOR_NAME="t",
            GIT_AUTHOR_EMAIL="t@example.com",
            GIT_COMMITTER_NAME="t",
            GIT_COMMITTER_EMAIL="t@example.com",
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_CONFIG_NOSYSTEM="1",
        )
        env.pop("GITHUB_OUTPUT", None)
        self.env = env
        self.git("init", "-q", "-b", "main")
        self.commit({"pyproject.toml": "x\n", "docs/SPEC.md": "a\n"})
        self.base = self.git("rev-parse", "HEAD")

    def tearDown(self):
        self.tmp.cleanup()

    def git(self, *args):
        return subprocess.run(
            ["git", *args], cwd=self.repo, env=self.env, check=True, capture_output=True, text=True
        ).stdout.strip()

    def commit(self, files):
        for name, text in files.items():
            (self.repo / name).parent.mkdir(parents=True, exist_ok=True)
            (self.repo / name).write_text(text)
            self.git("add", name)
        self.git("commit", "-q", "-m", "c")
        return self.git("rev-parse", "HEAD")

    def run_script(self, *args, output=None):
        env = dict(self.env)
        if output:
            env["GITHUB_OUTPUT"] = output
        r = subprocess.run(
            [sys.executable, "-I", str(SCRIPT), *args],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
        )
        self.assertEqual(r.returncode, 0, r.stderr)
        return r.stdout.splitlines()[-1]

    def test_a_docs_only_range_is_true_and_reaches_github_output(self):
        head = self.commit({"docs/SPEC.md": "b\n", "README.md": "c\n"})
        out = Path(self.tmp.name) / "out"
        self.assertEqual(self.run_script(self.base, head, output=str(out)), "docs_only=true")
        self.assertEqual(out.read_text(), "docs_only=true\n")

    def test_a_range_touching_the_source_is_false(self):
        head = self.commit({"docs/SPEC.md": "b\n", "src/oaf_orchestrator/app.py": "y\n"})
        self.assertEqual(self.run_script(self.base, head), "docs_only=false")

    def test_a_rename_out_of_a_heavy_path_is_false(self):
        self.git("mv", "pyproject.toml", "docs/pyproject.md")
        self.git("commit", "-q", "-m", "mv")
        self.assertEqual(
            self.run_script(self.base, self.git("rev-parse", "HEAD")), "docs_only=false"
        )

    def test_the_base_is_the_merge_base_not_the_base_tip(self):
        # main moves on with a heavy change after the branch is cut; the branch itself is docs only.
        self.git("checkout", "-q", "-b", "topic")
        head = self.commit({"docs/platform.md": "c\n"})
        self.git("checkout", "-q", "main")
        tip = self.commit({"pyproject.toml": "moved\n"})
        self.assertEqual(self.run_script(tip, head), "docs_only=true")

    def test_every_way_of_not_knowing_is_false(self):
        head = self.commit({"docs/SPEC.md": "b\n"})
        out = Path(self.tmp.name) / "out"
        cases = [
            (),  # no arguments (a dispatch passes two empty ones)
            ("", ""),  # dispatch
            ("0" * 40, head),  # a new branch's push
            ("f" * 40, head),  # a base git does not have
            (self.base, "not-a-sha"),  # a malformed head
            (head, head),  # an empty range
        ]
        for args in cases:
            self.assertEqual(self.run_script(*args, output=str(out)), "docs_only=false", args)
        self.assertEqual(out.read_text(), "docs_only=false\n" * len(cases))


class Gate(unittest.TestCase):
    """Every gated job reads the answer, and reads it so a failed `changes` still runs it."""

    def text(self, wf):
        return (WORKFLOWS / wf).read_text()

    def problems(self, wf, text=None):
        text = text if text is not None else self.text(wf)
        out = gate_problems(text, GATED.get(wf, ()), UNGATED[wf])
        if wf in STEP_GATED:
            out += step_gate_problems(text, STEP_GATED[wf])
        return out

    def plant(self, wf, old, new, count=1):
        """Plant one mutation and PROVE it landed: the text must differ, by exactly `count`
        replacements, or the result below would be about a mutation that did not happen."""
        text = self.text(wf)
        self.assertEqual(text.count(old) >= count, True, f"{old!r} not found in {wf}")
        planted = text.replace(old, new, count)
        self.assertNotEqual(planted, text, f"could not plant in {wf}: {old!r}")
        return self.problems(wf, planted)

    def test_every_workflow_has_no_problem(self):
        for wf in ALL_JOBS:
            self.assertEqual(self.problems(wf), [], wf)
        self.assertIn(
            "docs_only: ${{ steps.decide.outputs.docs_only }}",
            "\n".join(job_blocks(self.text("image.yml"))["changes"]),
        )

    def test_every_job_is_classified(self):
        # A new job in either workflow is either gated, named cheap, or this goes red.
        for wf, expected in ALL_JOBS.items():
            self.assertEqual(
                set(job_blocks(self.text(wf))),
                expected,
                f"{wf}: a job here is in neither GATED, STEP_GATED nor UNGATED",
            )

    def test_the_step_gated_job_is_one_the_draft_guard_calls_required(self):
        # STEP_GATED exists because a required job may have no job-level `if:`. If this set and
        # tests/test_ci_draft_gate.py's REQUIRED drifted apart the reason for the shape would go.
        draft = (Path(__file__).parent / "test_ci_draft_gate.py").read_text()
        for job in STEP_GATED.values():
            self.assertIn(f'"{job}"', draft.split("REQUIRED =")[1].split("\n")[0])

    # ---- job-level gate (image.yml) -------------------------------------------------------

    def test_it_reports_a_gated_job_that_dropped_cancelled(self):
        got = self.plant("image.yml", "    if: ${{ !cancelled() && (github", "    if: ${{ (github")
        self.assertEqual(
            got,
            [
                f"{FIRST_GATED}: `if:` does not start with !cancelled(), so a failed "
                "`changes` skips it"
            ],
        )

    def test_it_reports_a_gated_job_that_dropped_the_gate(self):
        # The gate replaced by a condition that is not it, so the `!cancelled()` prefix survives
        # and this reports the missing gate alone.
        got = self.plant("image.yml", GATE, "github.event_name != 'schedule'")
        self.assertEqual(
            got,
            [
                "image: `if:` does not carry the documentation-only gate",
                "image: does not compare the output with != 'true', so an empty or missing "
                "output could skip it",
                "image: does not exempt a push to main from the gate",
            ],
        )

    def test_it_reports_a_gated_job_that_does_not_need_changes(self):
        got = self.plant("image.yml", "    needs: changes\n", "")
        self.assertEqual(got, [f"{FIRST_GATED} does not need `changes`"])

    def test_it_reports_the_classifier_run_from_the_checkout(self):
        got = self.plant(
            "image.yml",
            'python3 -I "$cls" "$BASE" "$HEAD"',
            'python3 -I scripts/ci_docs_only.py "$BASE" "$HEAD"',
        )
        self.assertEqual(
            got,
            [
                "`changes` does not run the classifier from the base revision",
                "`changes` runs the pull request's own copy of the classifier",
            ],
        )

    def test_it_reports_a_cheap_job_that_reads_the_decision(self):
        got = self.plant(
            "test.yml",
            "  test:\n    name: test\n",
            "  test:\n    name: test\n"
            f"    needs: changes\n    if: ${{{{ !cancelled() && {GATE} }}}}\n",
        )
        self.assertIn("cheap job test reads the decision", got)

    def test_it_reports_a_gate_that_could_skip_on_an_empty_output(self):
        got = self.plant(
            "image.yml",
            "needs.changes.outputs.docs_only != 'true'",
            "needs.changes.outputs.docs_only == 'false'",
        )
        self.assertEqual(
            got,
            [
                f"{FIRST_GATED}: `if:` does not carry the documentation-only gate",
                f"{FIRST_GATED}: does not compare the output with != 'true', so an empty or "
                "missing output could skip it",
            ],
        )

    def test_it_reports_a_gate_that_would_apply_to_a_push_to_main(self):
        got = self.plant("image.yml", "(github.event_name != 'pull_request' || needs", "(needs")
        self.assertEqual(
            got,
            [
                f"{FIRST_GATED}: `if:` does not carry the documentation-only gate",
                f"{FIRST_GATED}: does not exempt a push to main from the gate",
            ],
        )

    def test_it_reports_a_missing_decision_job(self):
        got = self.plant("image.yml", "\n  changes:\n", "\n  decide-later:\n")
        self.assertIn("no `changes` job", got)

    # ---- step-level gate (test.yml, db-tests) ---------------------------------------------

    def test_it_reports_a_step_that_dropped_its_gate(self):
        # The gate removed from one step: that step now runs on a documentation-only change.
        got = self.plant(
            "test.yml",
            "      - if: " + STEP_GATE + "\n        run: uv sync --frozen\n",
            "      - run: uv sync --frozen\n",
        )
        self.assertEqual(
            got, ["db-tests: step 'run: uv sync --frozen' runs on a documentation-only change"]
        )

    def test_it_reports_a_step_gated_without_the_pull_request_only_clause(self):
        # EVERY step loses the clause: a documentation-only push to main would skip them all.
        text = self.text("test.yml")
        n = text.count(STEP_GATE)
        self.assertGreaterEqual(n, 7)
        got = self.plant(
            "test.yml", STEP_GATE, "${{ steps.decide.outputs.docs_only != 'true' }}", n
        )
        self.assertEqual(len(got), n)
        for line in got:
            self.assertIn(
                "without the pull-request-only clause, so a push to main can skip it", line
            )

    def test_it_reports_the_classifier_run_from_the_checkout_in_the_step(self):
        got = self.plant(
            "test.yml",
            'python3 -I "$cls" "$BASE" "$HEAD"',
            'python3 -I scripts/ci_docs_only.py "$BASE" "$HEAD"',
        )
        self.assertEqual(
            got,
            [
                "db-tests: decide step does not run the classifier from the base revision",
                "db-tests: decide step runs the pull request's own copy of the classifier",
            ],
        )

    def test_it_reports_a_job_level_condition_on_the_required_job(self):
        got = self.plant(
            "test.yml", "    name: db-tests\n", "    name: db-tests\n    if: ${{ true }}\n"
        )
        self.assertEqual(got, ["db-tests: required, must have no job-level if"])

    def test_it_reports_the_required_job_made_to_depend_on_another(self):
        got = self.plant(
            "test.yml", "    name: db-tests\n", "    name: db-tests\n    needs: test\n"
        )
        self.assertEqual(
            got, ["db-tests: required, must not depend on a job that can fail or skip"]
        )

    def test_it_reports_the_decision_step_removed(self):
        got = self.plant("test.yml", "        id: decide\n", "")
        self.assertEqual(
            got, ["db-tests: no step decides whether the change is documentation-only"]
        )

    def test_it_reports_the_cleanup_step_losing_its_draft_condition(self):
        got = self.plant("test.yml", CLEANUP_IF, "if: ${{ always() }}")
        self.assertEqual(got, [f"db-tests: step {CLEANUP_STEP!r} lost its draft-only condition"])

    def test_the_step_gated_job_has_every_expensive_step_behind_the_gate(self):
        # The count is derived from the file and checked against a literal, so a gate removed
        # from the whole job cannot reduce both sides together.
        self.assertEqual(self.text("test.yml").count(STEP_GATE), 7)


if __name__ == "__main__":
    unittest.main()
