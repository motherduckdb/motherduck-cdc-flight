"""The deploy file in MotherDuck: each --apply saves the deploy file's exact text (and its CA
files) as a revision in cdc_deploy.deploy_files (deploy_store), the plan compares the file with
the latest revision (D0–D5, outside the digest), the raw text is scanned for credentials,
comments included (S1), and `cdc-flight-deploy file` prints or writes a revision back
(deploy_file, R0–R3). Local DuckDB stands in for MotherDuck: an in-memory database attached as
cdc_deploy."""

import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_deploy_flights as t  # noqa: E402
from test_pg_ca_file import cert, pem  # noqa: E402

from cdc_flight.deploy import deploy_file, deploy_store  # noqa: E402
from cdc_flight.deploy import deploy_flights as df  # noqa: E402

ENABLED = {"enabled = false": "enabled = true"}
# Assembled, so this file itself holds no credential shape.
ASSIGNMENT = "pass" + "word = hunter2"
JWT = "eyJ" + "a" * 10 + "." + "b" * 10 + ".c"


@pytest.fixture(scope="module")
def roots():
    return pem(cert("Deploy File Root")[0]), pem(cert("Other Root")[0])


def con():
    import duckdb

    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS cdc_deploy")
    return c


def with_ca(tmp_path, ca_text, name="shop.toml", path="ca/provider.pem"):
    (tmp_path / Path(path).parent).mkdir(parents=True, exist_ok=True)
    (tmp_path / path).write_text(ca_text)
    return t.source_file(tmp_path, name=name, **{f'pg_ca = "{t.CA}"': f'pg_ca_file = "{path}"'})


def summary(out):
    return json.loads(out.splitlines()[-1])


# --- the owner-facing texts (approved by the user on 2026-12-10) ---------------------------


def test_the_owner_facing_texts():
    assert df.CREDENTIAL_LINE.format(n=3) == (
        "line 3 looks like a credential (comments too): a copy of the deploy file is saved in "
        "the MotherDuck table cdc_deploy.deploy_files, so the file must hold secret names only, "
        "never values"
    )
    assert df.DEPLOY_FILE_NO_DATABASE == (
        "deploy file: the MotherDuck database cdc_deploy doesn't exist, so this --apply won't "
        "save a copy of the deploy file. Create the database first (docs/setup-manual.md, step 7)."
    )
    assert df.DEPLOY_FILE_FIRST.format(source="shop") == (
        "deploy file: this --apply saves the deploy file as revision 1 of source shop's deploy "
        "file, in the table cdc_deploy.deploy_files."
    )
    when = dict(source="shop", n=2, date="D", user="U")
    assert df.DEPLOY_FILE_SAME.format(**when) == (
        "deploy file: identical to revision 2 of source shop's deploy file (saved in the table "
        "cdc_deploy.deploy_files by the --apply of D, by U); this --apply saves no new revision."
    )
    assert df.DEPLOY_FILE_DIFFERS.format(lines="4 lines", next=3, **when) == (
        "deploy file: differs in 4 lines from revision 2 of source shop's deploy file (saved in "
        "the table cdc_deploy.deploy_files by the --apply of D, by U); this --apply saves it as "
        "revision 3."
    )
    assert df.LIVE_SCHEDULE_CHANGED.format(name="cdc-shop-ingest", live="A", n=2, applied="B") == (
        "the ingest Flight cdc-shop-ingest runs on schedule A, but revision 2 of the deploy file "
        "set B: the schedule was changed outside the deploy file (for example in the MotherDuck "
        "UI). This --apply sets it back to B; to keep A, set [ingest] schedule in the deploy "
        "file."
    )
    assert df.DEPLOY_FILE_CA_DIFFERS.format(path="ca/x.pem", next=3, **when) == (
        "deploy file: the same lines as revision 2 of source shop's deploy file, but the CA "
        "certificate file ca/x.pem it names has changed (saved in the table "
        "cdc_deploy.deploy_files by the --apply of D, by U); this --apply saves it as revision 3."
    )
    assert df.DEPLOY_FILE_UNREADABLE.format(error="IOException") == (
        "deploy file: couldn't read the table cdc_deploy.deploy_files (IOException), so this "
        "plan can't compare the deploy file with its saved revisions."
    )
    assert deploy_file.NO_DATABASE == (
        "the MotherDuck database cdc_deploy doesn't exist, so no deploy file has been saved yet "
        "(docs/setup-manual.md, step 7)"
    )
    assert deploy_file.NO_FILE.format(source="shop") == (
        "the table cdc_deploy.deploy_files has no saved deploy file for source shop: the "
        "source's next --apply saves one"
    )
    assert deploy_file.NO_REVISION.format(source="shop", n=5, latest=2) == (
        "source shop has no saved deploy file revision 5 in cdc_deploy.deploy_files; the latest "
        "is revision 2"
    )
    assert deploy_file.EXISTS.format(path="out/shop.toml") == (
        "--out: the file out/shop.toml already exists, and --out never overwrites; choose an "
        "empty folder"
    )
    assert deploy_file.OUTSIDE.format(path="../ca.pem", dir="out") == (
        "--out: the CA file path ../ca.pem in the saved deploy file points outside the folder "
        "out; print the deploy file without --out, or change the path to one inside the deploy "
        "file's folder and --apply again"
    )


# --- the raw-text scan (S1) ----------------------------------------------------------------


@pytest.mark.parametrize("comment", [f"# {ASSIGNMENT}", f"# token {JWT}", "# " + "x" * 64,
                                     "# postgresql://cdc@db.example.com/shop"])  # fmt: skip
def test_a_credential_in_a_comment_is_refused_by_line(tmp_path, comment):
    path = t.source_file(tmp_path)
    text = path.read_text()
    path.write_text(text + comment + "\n")
    with pytest.raises(df.SourceError) as exc:
        df.load_source(path)
    assert str(exc.value) == df.CREDENTIAL_LINE.format(n=len(text.splitlines()) + 1)


def test_rulers_host_keys_and_flight_names_pass_the_scan(tmp_path):
    from test_ssh_deploy import SECTION, ssh_source

    ruler = "# " + "-" * 80 + "\n"
    path = ssh_source(tmp_path, ruler + SECTION + ruler)
    long_name = "cdc-" + "a" * 70  # a Flight name may be 64+ name characters
    path.write_text(path.read_text() + f'\n[flights.compact]\nname = "{long_name}"\n')
    src = df.load_source(path)
    assert src.flights["compact"].name == long_name and src.ssh is not None
    # The same host key outside its key is still a token-length run: exempt everywhere (it's
    # public), so only a different run is refused.
    path.write_text(path.read_text() + "# " + "Q" * 70 + "\n")
    with pytest.raises(df.SourceError, match="looks like a credential"):
        df.load_source(path)


@pytest.mark.parametrize("name", ["e", "J", "a", "cdc-x"])
def test_a_short_exempt_name_never_hides_a_token(name):
    """Exempt values are removed only where quoted: a Flight named "e" can't erase the letters
    of a JWT in a comment."""
    with pytest.raises(df.SourceError, match="looks like a credential"):
        df.scan_text(f"# token {JWT}\n", [name])
    df.scan_text(f'name = "{name}"\n', [name])


def test_the_example_and_the_plan_of_a_clean_file_pass(tmp_path, capsys):
    df.load_source(t.source_file(tmp_path))
    assert t.run(t.FakeMD(), t.source_file(tmp_path), capsys=capsys)[0] == 0


# --- loading from text (in process) --------------------------------------------------------


def test_load_source_text_with_stored_ca_files_equals_the_file_on_disk(tmp_path, roots):
    path = with_ca(tmp_path, roots[0])
    on_disk = df.load_source(path)
    assert on_disk.text == path.read_text()
    assert list(on_disk.ca_files) == ["ca/provider.pem"]
    assert on_disk.ca_files["ca/provider.pem"] == on_disk.pg_ca_file
    again = df.load_source_text(on_disk.text, dict(on_disk.ca_files))
    assert again == on_disk and again.ca_files == on_disk.ca_files
    with pytest.raises(df.SourceError, match="pg_ca_file: No such file"):
        df.load_source_text(on_disk.text, {})


def test_a_refused_apply_still_prints_its_plan_first(tmp_path, capsys):
    """A stale --expect refuses, but only after the recomputed plan and its digest are shown."""
    md, path = t.FakeMD(), t.source_file(tmp_path)
    with pytest.raises(SystemExit, match="plan differs"):
        df.main([str(path), "--apply", "--expect", "stale"], md=md, version=t.VERSION)
    out = capsys.readouterr().out
    assert "cdc-shop-preflight" in out and re.search(r"^plan digest: \w+$", out, re.M)
    assert md.calls.count("flights") >= 1 and not any(
        isinstance(c, tuple) and c[0] == "create" for c in md.calls
    )


def test_run_prints_nothing_and_main_prints_its_report(tmp_path, capsys):
    md, path = t.FakeMD(), t.source_file(tmp_path)
    report = df.run(md, df.load_source(path), t.VERSION)
    assert capsys.readouterr().out == "" and report.code == 0
    assert report.summary["result"] == "plan" and report.lines[-1].startswith("plan digest: ")
    code, out = t.run(md, path, capsys=capsys)
    assert out == "\n".join(report.lines) + "\n" + json.dumps(report.summary) + "\n"


# --- the store (cdc_deploy.deploy_files) ---------------------------------------------------


def test_the_store_saves_revisions_dedups_and_reads_them_back():
    c = con()
    store = deploy_store.Store(c)
    args = ("my-org", "a = 1\n", {}, "d1", t.SHA, t.VERSION, "owner")
    assert store.store("shop", *args) == "written:revision 1"
    assert store.store("shop", *args) == "unchanged:revision 1"
    assert store.store("other", *args) == "written:revision 1"
    assert store.store("shop", "my-org", "a = 2\n", {}, "d2", t.SHA, "0.0.2", "owner") == (
        "written:revision 2"
    )
    # A changed CA file alone is a new revision: the text names the path, not the PEM.
    assert store.store("shop", "my-org", "a = 2\n", {"ca.pem": "P"}, "d3", t.SHA, "0.0.2",
                       "owner") == "written:revision 3"  # fmt: skip
    first, last = store.revision("shop", 1), store.latest("shop")
    assert (first.toml, first.plan_digest, first.package_version) == ("a = 1\n", "d1", t.VERSION)
    assert first.toml_sha256 == deploy_store.sha256("a = 1\n")
    assert (last.revision, last.ca_files, last.applied_by) == (3, {"ca.pem": "P"}, "owner")
    assert re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\S*", last.applied_at)
    assert store.revision("shop", 9) is None and store.latest("nobody") is None
    columns = [r[0] for r in c.execute("DESCRIBE cdc_deploy.main.deploy_files").fetchall()]
    ddl = deploy_store.DEPLOY_FILES["deploy_files"].split(",PRIMARY KEY")[0]
    assert columns == [x.split(" ", 1)[0] for x in ddl.split(",")]


def test_a_store_without_the_table_reads_none_and_creates_it_on_write():
    store = deploy_store.Store(con())
    assert store.attach() and store.latest("shop") is None and store.revision("shop", 1) is None


def test_the_store_lists_every_source_with_a_saved_revision():
    store = deploy_store.Store(con())
    assert store.sources() == {}  # no table yet
    for source, toml in (("shop", "a = 1\n"), ("billing", "a = 1\n"), ("shop", "a = 2\n")):
        store.store(source, "o", toml, {}, "d", t.SHA, t.VERSION, "u")
    assert store.sources() == {"billing": 1, "shop": 2}


def test_a_concurrent_revision_fails_on_the_key_and_leaves_nothing():
    import duckdb

    c = con()
    store = deploy_store.Store(c)
    store.store("shop", "o", "a = 1\n", {}, "d", t.SHA, t.VERSION, "u")

    class Racing:
        """Another apply's revision 2 lands between our read and our INSERT."""

        def __init__(self, con):
            self.con = con

        def execute(self, sql, params=()):
            if sql.startswith("INSERT INTO"):
                self.con.execute("INSERT INTO cdc_deploy.main.deploy_files (source_id, revision) "
                                 "VALUES ('shop', 2)")  # fmt: skip
            return self.con.execute(sql, params)

    with pytest.raises(duckdb.ConstraintException):
        deploy_store.Store(Racing(c)).store("shop", "o", "a = 2\n", {}, "d", t.SHA, "v", "u")
    rows = c.execute("SELECT revision FROM cdc_deploy.main.deploy_files").fetchall()
    assert rows == [(1,)]


def test_md_reports_a_missing_database(monkeypatch):
    monkeypatch.setattr(deploy_store.Store, "attach", lambda self: False)
    md = df.MD(con())
    assert md.deploy_file("shop") == ("no_database", None)
    assert deploy_store.Store(md.con).store("shop", "o", "a", {}, "d", "p", "v", "u") == (
        "skipped:no_database"
    )


# --- the plan's deploy-file lines (outside the digest) -------------------------------------


def plan(md, path, capsys, *args):
    code, out = t.run(md, path, *args, capsys=capsys)
    return code, out, summary(out)


def test_the_plan_lines_follow_the_saved_revisions_and_never_the_digest(tmp_path, capsys):
    md, path = t.FakeMD(), t.source_file(tmp_path)
    md.files = None
    _, out, s0 = plan(md, path, capsys)
    assert df.DEPLOY_FILE_NO_DATABASE in out and s0["deploy_file_drift"] == "no_database"
    md.files = OSError("lost")
    _, out, s5 = plan(md, path, capsys)
    assert df.DEPLOY_FILE_UNREADABLE.format(error="OSError") in out
    assert s5["deploy_file_drift"] == "unreadable:OSError"
    md.files = {}
    _, out, s1 = plan(md, path, capsys)
    assert df.DEPLOY_FILE_FIRST.format(source="shop") in out and s1["deploy_file_drift"] == "first"
    code, out = t.run(md, path, "--apply", capsys=capsys)
    assert code == 0 and summary(out)["deploy_file"] == "written:revision 1"
    _, out, s2 = plan(md, path, capsys)
    assert (
        "deploy file: identical to revision 1 of source shop's deploy file (saved in the "
        "table cdc_deploy.deploy_files by the --apply of 2026-12-10 12:00:00+00, by owner)" in out
    )
    assert s2["deploy_file_drift"] == "same:revision 1"
    # The file's state changes no digest: the same Flights plan the same.
    assert len({s["digest"] for s in (s0, s5, s1)}) == 1
    md.files = None
    assert plan(md, path, capsys)[2]["digest"] == s2["digest"]


def test_a_changed_file_shows_its_diff_in_the_plan_only(tmp_path, capsys):
    md, path = t.FakeMD(), t.source_file(tmp_path)
    assert t.run(md, path, "--apply", capsys=capsys)[0] == 0
    path.write_text(path.read_text().replace("[logs]", "# a note\n[logs]", 1) + "# end\n")
    _, out, s = plan(md, path, capsys)
    assert re.search(r"deploy file: differs in 2 lines from revision 1 .* saves it as "
                     r"revision 2\.$", out, re.M)  # fmt: skip
    assert "  --- revision 1" in out and "  +++ this file" in out and "  +# a note" in out
    assert s["deploy_file_drift"] == "differs:revision 1"
    quiet = df.run(md, df.load_source(path), t.VERSION, diff=False)
    assert quiet.lines[-2].startswith("  deploy file: differs in 2 lines")  # the line, no diff
    assert not any(line.startswith("  +") or line.startswith("  ---") for line in quiet.lines)
    code, out = t.run(md, path, "--apply", capsys=capsys)
    assert code == 0 and "+# a note" not in out  # no diff when applying
    assert summary(out)["deploy_file"] == "written:revision 2"
    assert md.files["shop"][-1].plan_digest == s["digest"]


def test_a_final_newline_alone_is_a_changed_line(tmp_path, capsys):
    """The plan says "same" exactly when the apply saves no revision: by sha256 (and the CA
    files), so a changed final newline or line ending is one changed line."""
    md, path = t.FakeMD(), t.source_file(tmp_path)
    assert t.run(md, path, "--apply", capsys=capsys)[0] == 0
    path.write_text(path.read_text().rstrip("\n"))
    _, out, s = plan(md, path, capsys)
    assert "deploy file: differs in 1 line from revision 1" in out
    assert s["deploy_file_drift"] == "differs:revision 1"
    code, out = t.run(md, path, "--apply", capsys=capsys)
    assert summary(out)["deploy_file"] == "written:revision 2"


def test_a_changed_ca_file_is_named(tmp_path, capsys, roots):
    md, path = t.FakeMD(), with_ca(tmp_path, roots[0])
    assert t.run(md, path, "--apply", capsys=capsys)[0] == 0
    (tmp_path / "ca/provider.pem").write_text(roots[1])
    _, out, s = plan(md, path, capsys)
    assert (
        df.DEPLOY_FILE_CA_DIFFERS.format(
            n=1,
            source="shop",
            path="ca/provider.pem",
            date="2026-12-10 12:00:00+00",
            user="owner",
            next=2,
        )
        in out
    )
    assert "  CA file ca/provider.pem: changed" in out and s["deploy_file_drift"] == (
        "differs:revision 1"
    )


def test_a_schedule_changed_outside_the_file_is_named_and_set_back(tmp_path, capsys):
    md, path = t.FakeMD(), t.source_file(tmp_path, **ENABLED)
    assert t.run(md, path, "--apply", capsys=capsys)[0] == 0
    ingest = md.by_name("cdc-shop-ingest")
    md.flights_[ingest]["summary"]["schedule_cron"] = "*/7 * * * *"  # changed in the UI
    _, out, _ = plan(md, path, capsys)
    assert (
        df.LIVE_SCHEDULE_CHANGED.format(
            name="cdc-shop-ingest", live="*/7 * * * *", n=1, applied="*/3 * * * *"
        )
        in out
    )
    assert t.run(md, path, "--apply", capsys=capsys)[0] == 0
    assert md.flights_[ingest]["summary"]["schedule_cron"] == "*/3 * * * *"  # set back
    assert "runs on schedule" not in plan(md, path, capsys)[1]


# --- the apply: the file first, then the registry ------------------------------------------


def test_the_apply_saves_the_file_before_the_registry(tmp_path, capsys):
    md, path = t.FakeMD(), t.source_file(tmp_path)
    code, out = t.run(md, path, "--apply", capsys=capsys)
    s = summary(out)
    assert code == 0 and (s["deploy_file"], s["registry"]) == ("written:revision 1", "written")
    assert md.order == ["deploy_file", "register"]
    saved = md.files["shop"][0]
    assert saved.toml == path.read_text() and saved.plan_digest == s["digest"]
    code, out = t.run(md, path, "--apply", capsys=capsys)
    assert summary(out)["deploy_file"] == "unchanged:revision 1" and len(md.files["shop"]) == 1


def test_a_failed_save_skips_the_registry_by_type_only(tmp_path, capsys):
    md = t.FakeMD()
    md.files = RuntimeError("secret detail")
    code, out = t.run(md, t.source_file(tmp_path), "--apply", capsys=capsys)
    s = summary(out)
    assert code == 1 and s["result"] == "deploy_file_failed"
    assert s["deploy_file"] == "failed:RuntimeError" and "secret detail" not in out
    assert s["registry"] == "skipped:deploy_file_failed" and md.registered == []
    assert s["releases"] == "skipped:deploy_file_failed" and md.recorded == []


def test_a_failed_registry_names_why_releases_were_skipped(tmp_path, capsys):
    md = t.FakeMD()
    md.registry = RuntimeError("x")
    s = summary(t.run(md, t.source_file(tmp_path), "--apply", capsys=capsys)[1])
    assert s["result"] == "registry_failed" and s["releases"] == "skipped:registry_failed"


def test_a_one_line_edit_is_one_changed_line(tmp_path, capsys):
    md, path = t.FakeMD(), t.source_file(tmp_path)
    assert t.run(md, path, "--apply", capsys=capsys)[0] == 0
    path.write_text(path.read_text().replace("days = 7 ", "days = 8 ", 1))
    _, out, _ = plan(md, path, capsys)
    assert "deploy file: differs in 1 line from revision 1" in out
    path.write_text(path.read_text() + "# one\n# two\n")
    _, out, _ = plan(md, path, capsys)
    assert "deploy file: differs in 3 lines from revision 1" in out


def test_a_missing_cdc_deploy_still_registers(tmp_path, capsys):
    md = t.FakeMD()
    md.files = None
    code, out = t.run(md, t.source_file(tmp_path), "--apply", capsys=capsys)
    s = summary(out)
    assert code == 0 and s["deploy_file"] == "skipped:no_database" and s["registry"] == "written"


def test_a_failed_read_back_saves_nothing(tmp_path, capsys, monkeypatch):
    md = t.FakeMD()
    monkeypatch.setattr(df, "read_back", lambda md, src, version: (False, []))
    code, out = t.run(md, t.source_file(tmp_path), "--apply", capsys=capsys)
    s = summary(out)
    assert code == 1 and s["deploy_file"] == "skipped:read_back_failed"
    assert s["registry"] == "skipped:read_back_failed" and md.files == {}


def test_md_saves_through_the_store(tmp_path):
    c = con()
    md = df.MD(c)
    src = df.load_source(t.source_file(tmp_path))
    assert md.store_deploy_file(src, "dg", t.VERSION, "owner") == "written:revision 1"
    status, saved = md.deploy_file("shop")
    assert status == "ok" and saved.toml == src.text and saved.org == "my-org"


# --- cdc-flight-deploy file ----------------------------------------------------------------


def export(c, *args, capsys):
    code = deploy_file.main(list(args), con=c)
    return code, capsys.readouterr().out


def test_export_prints_the_latest_or_a_revision_unchanged(capsys):
    c = con()
    store = deploy_store.Store(c)
    store.store("shop", "o", "a = 1\n# kept\n", {}, "d", t.SHA, "v", "u")
    store.store("shop", "o", "a = 2\n", {}, "d", t.SHA, "v", "u")
    assert export(c, "shop", capsys=capsys) == (0, "a = 2\n")
    assert export(c, "shop", "--revision", "1", capsys=capsys) == (0, "a = 1\n# kept\n")
    with pytest.raises(SystemExit) as exc:
        export(c, "shop", "--revision", "3", capsys=capsys)
    assert str(exc.value.code) == deploy_file.NO_REVISION.format(source="shop", n=3, latest=2)
    with pytest.raises(SystemExit) as exc:
        export(c, "nobody", capsys=capsys)
    assert str(exc.value.code) == deploy_file.NO_FILE.format(source="nobody")
    with pytest.raises(SystemExit) as exc:
        export(c, "nobody", "--revision", "1", capsys=capsys)
    assert str(exc.value.code) == deploy_file.NO_FILE.format(source="nobody")


def test_export_without_the_database(monkeypatch, capsys):
    monkeypatch.setattr(deploy_store.Store, "attach", lambda self: False)
    with pytest.raises(SystemExit) as exc:
        export(con(), "shop", capsys=capsys)
    assert str(exc.value.code) == deploy_file.NO_DATABASE


def test_export_out_round_trips_to_the_same_plan(tmp_path, capsys, roots):
    """Saved by an apply, written back with --out: the same text, the same CA file, the same
    plan digest."""
    c = con()
    path = with_ca(tmp_path / "src", roots[0])
    src = df.load_source(path)
    df.MD(c).store_deploy_file(src, "dg", t.VERSION, "owner")
    out = tmp_path / "exported"
    code, printed = export(c, "shop", "--out", str(out), capsys=capsys)
    line = json.loads(printed)
    assert code == 0 and (line["source"], line["revision"]) == ("shop", 1)
    assert line["written"] == [str(out / "shop.toml"), str(out / "ca/provider.pem")]
    assert (out / "shop.toml").read_text() == path.read_text()
    again = df.load_source(out / "shop.toml")
    assert again == src and again.ca_files == src.ca_files
    md = t.FakeMD()
    digests = [summary(t.run(md, p, capsys=capsys)[1])["digest"] for p in (path, out / "shop.toml")]
    assert digests[0] == digests[1]
    # A second export into the same folder overwrites nothing.
    with pytest.raises(SystemExit) as exc:
        export(c, "shop", "--out", str(out), capsys=capsys)
    assert str(exc.value.code) == deploy_file.EXISTS.format(path=out / "shop.toml")


@pytest.mark.parametrize("rel", ["../ca.pem", "/etc/ca.pem", "a/../../ca.pem"])
def test_export_out_refuses_a_ca_path_outside_the_folder_before_writing(tmp_path, capsys, rel):
    c = con()
    deploy_store.Store(c).store("shop", "o", "a = 1\n", {rel: "P"}, "d", t.SHA, "v", "u")
    out = tmp_path / "exported"
    with pytest.raises(SystemExit) as exc:
        export(c, "shop", "--out", str(out), capsys=capsys)
    assert str(exc.value.code) == deploy_file.OUTSIDE.format(path=rel, dir=out)
    assert not out.exists()


@pytest.mark.parametrize("rel", ["shop.toml", "./shop.toml"])
def test_export_out_never_writes_a_ca_file_in_place_of_the_deploy_file(tmp_path, capsys, rel):
    c = con()
    deploy_store.Store(c).store("shop", "o", "a = 1\n", {rel: "P"}, "d", t.SHA, "v", "u")
    out = tmp_path / "exported"
    with pytest.raises(SystemExit) as exc:
        export(c, "shop", "--out", str(out), capsys=capsys)
    assert str(exc.value.code) == deploy_file.SELF.format(path=rel, dir=out)
    assert deploy_file.SELF.format(path="shop.toml", dir="out") == (
        "--out: the CA file path shop.toml in the saved deploy file is the deploy file's own "
        "path in the folder out; print the deploy file without --out, or rename the CA file and "
        "--apply again"
    )
    assert not out.exists()
