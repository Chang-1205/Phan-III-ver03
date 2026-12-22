from modules.dashboard_status import data_freshness, symbol_count_problem, symbol_coverage

NOW = 1_800_000_000_000


def test_freshness_levels():
    assert data_freshness(None, NOW, 60, True)[0] == "none"
    assert data_freshness(NOW - 100_000, NOW, 60, True)[0] == "fresh"
    assert data_freshness(NOW - 600_000, NOW, 60, True)[0] == "stale"     # đang nhận giao dịch mà dữ liệu cũ
    assert data_freshness(NOW - 600_000, NOW, 60, False)[0] == "idle"     # ngoài giờ giao dịch: bình thường


def test_missing_symbols_are_named_not_silently_dropped():
    cov = symbol_coverage(["AAPL", "MSFT", "XYZ"], ["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"])
    assert cov["missing"] == ["NVDA", "TSLA", "AMZN"] and cov["unexpected"] == ["XYZ"]


def test_symbol_count_problem_message():
    assert symbol_count_problem(["AAPL"], 5) and "đúng 5" in symbol_count_problem(["AAPL"], 5)
    assert symbol_count_problem(["A", "B", "C", "D", "E"], 5) is None
    assert symbol_count_problem(["A"], 0) is None


def test_evidence_bundle_collects_same_run_artifacts(tmp_path, monkeypatch):
    import pandas as pd
    from modules import e2e_report as e2e
    from modules.data_pipeline import config as acfg

    monkeypatch.setattr(acfg, "DATA_DIR", tmp_path / "stock")
    acfg.DATA_DIR.mkdir()
    (acfg.DATA_DIR / "producer_status.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(acfg, "FLINK_CHECKPOINT_DIR", tmp_path / "ck")
    (tmp_path / "ck" / "job" / "chk-1").mkdir(parents=True)
    (tmp_path / "ck" / "job" / "chk-1" / "_metadata").write_text("x")
    agg = pd.DataFrame([{"symbol": "AAPL", "timestamp": "2026-12-19T14:31:00Z", "window_end_ms": 1, "trade_count": 3,
                         "volume": 9, "run_count": 2}])
    d = {"agg": agg, "news": pd.DataFrame(), "pipeline": {"provenance": {"raw_run_ids": ["r1"]}, "symbols": {"observed": ["AAPL"]}}}
    out = e2e.make_evidence_bundle(d, "# báo cáo", tmp_path / "bundle")
    assert (out / "report" / "e2e_report.md").read_text(encoding="utf-8") == "# báo cáo"
    assert (out / "status" / "producer_status.json").exists()
    assert "chk-1/_metadata" in (out / "status" / "flink_checkpoint_tree.txt").read_text(encoding="utf-8")
    assert "restart_windows" in (out / "sqlite" / "agg_prices_summary.csv").read_text(encoding="utf-8")
    assert (out / "screenshots" / "CHECKLIST.md").exists() and (out / "MANIFEST.json").exists()


def test_package_zip_excludes_secrets_runtime_and_test_state(tmp_path):
    import importlib.util, pathlib, zipfile

    spec = importlib.util.spec_from_file_location("package_zip", pathlib.Path(__file__).parents[1] / "scripts" / "package_zip.py")
    pz = importlib.util.module_from_spec(spec); spec.loader.exec_module(pz)
    keep = ["README.md", ".env.example", "modules/a.py", "data/README.md", "data/stock/.gitkeep", "data/news/gold_mini.csv",
            "data/archive/demo_replay/pipeline_replay.db", "pages/3_Luồng_dữ_liệu_giá.py", "jars/.gitkeep"]
    drop = [".env", ".git/config", "modules/__pycache__/a.pyc", "data/stock/producer_status.json", "data/stock/pipeline.db",
            "data/stock/pipeline.db-wal", "data/stock/raw_trades.csv", "data/news/source_log.jsonl", "data/news/worker_status.json",
            "data/stock/flink_checkpoints/j/chk-1/_metadata", "data/evidence/x/MANIFEST.json", "data/e2e_report.md",
            "jars/flink-sql-connector-kafka.jar", "jars/flink-sql-connector-kafka.version", ".venv/lib/x.py", "dist/old.zip",
            "data/news/dead_letter.jsonl", "data/stock/invalid_records.jsonl", ".pytest_cache/v/x"]
    for rel in keep + drop:
        f = tmp_path / "src" / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("x", encoding="utf-8")
    assert [r for r in keep if pz.is_excluded(r)] == [] and [r for r in drop if not pz.is_excluded(r)] == []
    out = tmp_path / "o.zip"
    pz.build(out, tmp_path / "src")
    with zipfile.ZipFile(out) as z:
        names = {n.split("/", 1)[1] for n in z.namelist()}
    assert names == set(keep) and pz.verify(out) == []
    dirty = tmp_path / "dirty.zip"
    with zipfile.ZipFile(dirty, "w") as z:
        z.writestr("Phan-III/data/stock/producer_status.json", "{}")
        z.writestr("Phan-III/.env", "KEY=1")
    assert len(pz.verify(dirty)) == 2


def test_dashboard_chart_frames_and_metrics():
    import pandas as pd
    from modules.dashboard_charts import accuracy_frame, headline_metrics, latency_throughput

    assert latency_throughput(pd.DataFrame()).empty and latency_throughput(pd.DataFrame({"x": [1]})).empty
    ohlc = pd.DataFrame({"symbol": ["AAPL", "MSFT", "AAPL"], "timestamp": pd.to_datetime(["2026-12-19T14:31:00Z"] * 2 + ["2026-12-19T14:32:00Z"]),
                         "written_ms": [10_000, 12_000, 70_000], "last_event_ms": [8_000, 8_000, 66_000],
                         "last_ingest_ms": [8_500, 8_500, 66_500], "trade_count": [3, 4, 5]})
    g = latency_throughput(ohlc)
    assert list(g["trades"]) == [7, 5] and list(g["windows"]) == [2, 1]
    assert g.iloc[0]["latency_sql_s"] == 3.0 and g.iloc[0]["latency_sql_max_s"] == 4.0 and g.iloc[0]["latency_flink_s"] == 2.5
    legacy = ohlc.assign(written_ms=0)
    assert latency_throughput(legacy).empty                           # dòng cũ thiếu mốc thời gian bị bỏ qua

    rep = {"correctness": {"windows_compared": 10, "all_match": 9, "match_rate": {"open": 1.0, "close": 0.9}},
           "continuity": {"coverage": 0.995}, "latency": {"exchange_to_csv": {"p95": 2.5}},
           "late_data": {"reconciliation": {"dropped_rate": 0.001}}}
    hm = headline_metrics(rep)
    assert hm["all_fields_match_pct"] == 90.0 and hm["coverage_pct"] == 99.5 and hm["p95_latency_s"] == 2.5 and hm["late_drop_pct"] == 0.1
    assert list(accuracy_frame(rep)["ty_le_khop_%"]) == [100.0, 90.0]
    assert headline_metrics({})["windows_compared"] == 0 and accuracy_frame({}).empty


# ------------------------------------------------------------------ bằng chứng bàn giao, ghi log, đóng băng phiên bản
def _script(name):
    import importlib.util, pathlib
    spec = importlib.util.spec_from_file_location(name, pathlib.Path(__file__).parents[1] / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod


def test_run_and_log_records_exit_code_and_environment(tmp_path):
    import sys
    rl = _script("run_and_log")
    assert rl.run("demo_ok", [sys.executable, "-c", "print('xin chào')"], out_dir=tmp_path) == 0
    text = (tmp_path / "demo_ok_ket_qua.txt").read_text(encoding="utf-8")
    assert "xin chào" in text and "Mã thoát: 0" in text and "Lệnh:" in text and "Python:" in text
    assert rl.exit_code_of(text) == 0
    assert rl.run("demo_fail", [sys.executable, "-c", "import sys; print('lỗi'); sys.exit(3)"], out_dir=tmp_path) == 3
    assert rl.exit_code_of((tmp_path / "demo_fail_ket_qua.txt").read_text(encoding="utf-8")) == 3


def test_handover_check_accepts_only_real_passing_evidence(tmp_path):
    import json
    hc = _script("handover_check")
    kt = tmp_path / "docs" / "kiem_thu"
    kt.mkdir(parents=True)
    rows = {r[0]: r for r in hc.collect(tmp_path)}                      # thư mục rỗng: mọi mục phải THIẾU
    assert all(r[1] == hc.MISSING for r in rows.values())
    (kt / "drill_redpanda_ket_qua.txt").write_text("Thời điểm: 2026-12-20T01:00:00Z\nĐẠT\n\nMã thoát: 0\n", encoding="utf-8")
    (kt / "verify_redpanda_ket_qua.txt").write_text("LỖI\n\nMã thoát: 1\n", encoding="utf-8")
    (kt / "pytest_ket_qua.txt").write_text("== 103 passed, 3 skipped ==\n\nMã thoát: 0\n", encoding="utf-8")
    (kt / "verify_finbert_ket_qua.txt").write_text("không do script tạo\n", encoding="utf-8")
    st = {r[0]: r[1] for r in hc.collect(tmp_path)}
    label = dict(hc.LOGS)
    assert st[label["drill_redpanda"]] == hc.OK and st[label["verify_redpanda"]] == hc.FAIL and st[label["pytest"]] == hc.OK
    assert st[label["verify_finbert"]] == hc.FAIL and st[label["setup_flink_check"]] == hc.MISSING
    (kt / "pytest_ket_qua.txt").write_text("== 1 failed, 5 passed ==\n\nMã thoát: 0\n", encoding="utf-8")
    assert hc.log_status(tmp_path, "pytest")[0] == hc.FAIL
    # FinBERT ghim, tập vàng
    (tmp_path / "requirements-finbert.txt").write_text("# c\ntransformers\ntorch\n", encoding="utf-8")
    assert hc.finbert_pinned(tmp_path)[0] == hc.MISSING
    (tmp_path / "requirements-finbert.txt").write_text("transformers==4.50.0\ntorch==2.6.0\n", encoding="utf-8")
    assert hc.finbert_pinned(tmp_path) == (hc.OK, "torch==2.6.0, transformers==4.50.0")
    news = tmp_path / "data" / "news"
    news.mkdir(parents=True)
    (news / "gold_labeled.csv").write_text("x", encoding="utf-8")
    (news / "gold_labeled.meta.json").write_text(json.dumps({"n": 90, "label_counts": {"positive": 40, "negative": 40, "neutral": 5},
                                                              "cohen_kappa": 0.71, "initial_agreement": 0.8, "skipped_by_either": 3}), encoding="utf-8")
    status, detail = hc.gold_status(tmp_path)
    assert status == hc.FAIL and "90 mẫu" in detail and "neutral chỉ 5" in detail
    (news / "gold_labeled.meta.json").write_text(json.dumps({"n": 150, "label_counts": {"positive": 60, "negative": 50, "neutral": 40},
                                                              "cohen_kappa": 0.71, "initial_agreement": 0.8, "skipped_by_either": 3}), encoding="utf-8")
    assert hc.gold_status(tmp_path)[0] == hc.OK
    # gói bằng chứng
    b = tmp_path / "data" / "evidence" / "20261220T010000Z"
    (b / "report").mkdir(parents=True)
    (b / "screenshots").mkdir()
    (b / "report" / "e2e_report.md").write_text("| Tiêu chí | Kết quả | Số liệu |\n| A | ✅ ĐẠT | x |\n| B | ⚠️ CHƯA CÓ DỮ LIỆU | y |\n", encoding="utf-8")
    rows = {r[0]: r for r in hc.e2e_status(hc.latest_bundle(tmp_path, None))}
    assert rows["Mọi tiêu chí trong e2e_report đạt"][1] == hc.FAIL and rows["Ảnh minh họa chụp từ chính lần chạy này"][1] == hc.MISSING
    assert "# Kiểm tra bằng chứng bàn giao" in hc.render(hc.collect(tmp_path))


def test_freeze_lock_closure_includes_indirect_dependencies_and_respects_markers(tmp_path):
    from importlib.metadata import PackageNotFoundError
    fl = _script("freeze_lock")
    (tmp_path / "requirements.txt").write_text("# c\npandas\nstreamlit>=1.50\napache-flink>=2.3,<2.4\n-r other.txt\n", encoding="utf-8")
    (tmp_path / "requirements-finbert.txt").write_text("transformers\ntorch\n", encoding="utf-8")
    direct = fl.direct_packages(tmp_path)
    assert direct == ["pandas", "streamlit", "apache-flink", "transformers", "torch"]

    class D:
        def __init__(self, version, requires=()):
            self.version, self.requires = version, list(requires)

    graph = {
        "pandas": D("2.2.3", ["numpy>=1.26", "python-dateutil>=2.8", "tzdata>=2022", "pyarrow>=10; extra == 'parquet'"]),
        "numpy": D("2.1.3"), "python-dateutil": D("2.9.0", ["six>=1.5"]), "six": D("1.16.0"), "tzdata": D("2026.6"),
        "streamlit": D("1.68.0", ["pandas>=1.4", "Pillow>=7", 'colorama; sys_platform == "nonexistent-os"']),
        "Pillow": D("11.0.0"), "apache-flink": D("2.3.1", ["py4j==0.10.9.7", "apache_beam>=2.54"]),
        "py4j": D("0.10.9.7"), "apache-beam": D("2.61.0"), "transformers": D("4.50.0", ["tokenizers>=0.21", "huggingface-hub"]),
    }

    def get_dist(name):
        key = name if name in graph else next((k for k in graph if fl.canon(k) == fl.canon(name)), None)
        if key is None:
            raise PackageNotFoundError(name)
        return graph[key]

    versions, miss_d, miss_i = fl.closure(direct, get_dist)
    assert versions["six"] == "1.16.0" and versions["py4j"] == "0.10.9.7" and versions["apache-beam"] == "2.61.0"   # gián tiếp được khóa
    assert "pyarrow" not in versions and "colorama" not in versions                                                   # extra / marker sai: không kéo vào
    assert miss_d == ["torch"] and set(miss_i) == {"tokenizers", "huggingface-hub"}
    text = fl.render_lock(versions, miss_d, miss_i, direct)
    first = text.splitlines()[0]
    assert "closure=full" in first and "freeze_lock.py" in first
    assert "six==1.16.0  # gián tiếp" in text and "pandas==2.2.3\n" in text and "# chưa cài (gói trực tiếp, không ghim): torch" in text
    assert "không đảm bảo tái lập bit-for-bit" in text


def test_freeze_lock_runtime_facts_and_drift_check(tmp_path, monkeypatch):
    import json
    fl = _script("freeze_lock")
    (tmp_path / "docker-compose.yml").write_text("services:\n  redpanda-0:\n    image: docker.redpanda.com/redpandadata/redpanda:v26.1.9\n"
                                                 "  console:\n    image: docker.redpanda.com/redpandadata/console:v3.8.0\n", encoding="utf-8")
    (tmp_path / "jars").mkdir()
    (tmp_path / "jars" / "flink-sql-connector-kafka.jar").write_bytes(b"jar-bytes")
    (tmp_path / "jars" / "flink-sql-connector-kafka.version").write_text("5.1.0-2.3\n")
    assert fl.docker_images(tmp_path) == {"redpanda-0": "docker.redpanda.com/redpandadata/redpanda:v26.1.9",
                                          "console": "docker.redpanda.com/redpandadata/console:v3.8.0"}
    ci = fl.connector_info(tmp_path)
    import hashlib
    assert ci == {"version": "5.1.0-2.3", "sha256": hashlib.sha256(b"jar-bytes").hexdigest(), "size_bytes": 9}

    class D:
        def __init__(self, v): self.version, self.requires = v, []

    facts = fl.runtime_facts(tmp_path, get_dist=lambda n: D({"apache-flink": "2.3.1", "torch": "2.6.0", "transformers": "4.50.0"}.get(n, "1.0")),
                             java=lambda: "openjdk version \"21\"", revision=lambda m: "abc123")
    assert facts["java"] == 'openjdk version "21"' and facts["packages"]["apache-flink"] == "2.3.1"
    assert facts["finbert"] == {"model": facts["finbert"]["model"], "revision": "abc123", "torch": "2.6.0", "transformers": "4.50.0"}
    assert "không đảm bảo tái lập" in facts["lock_scope"]

    (tmp_path / "requirements.txt").write_text("pandas\n", encoding="utf-8")
    (tmp_path / "requirements-finbert.txt").write_text("", encoding="utf-8")
    (tmp_path / "requirements.lock.txt").write_text("# Lock closure=full\npandas==2.2.3\nnumpy==2.1.3\n", encoding="utf-8")
    (tmp_path / "environment_lock.json").write_text(json.dumps({"python": "0.0.0", "java": "x", "flink_connector": {"sha256": "deadbeef"}}), encoding="utf-8")

    class P:
        version, requires = "2.2.3", ["numpy>=1"]

    class N:
        version, requires = "9.9.9", []

    problems = fl.check(tmp_path, get_dist=lambda n: P() if n.lower() == "pandas" else N(), java=lambda: "y")
    text = " | ".join(problems)
    assert "numpy: lock 2.1.3 ≠ đang cài 9.9.9" in text and "Python: ghi nhận 0.0.0" in text and "Java: ghi nhận x" in text and "SHA-256" in text
    assert fl.check(tmp_path / "none") == ["chưa có requirements.lock.txt (chạy `python scripts/freeze_lock.py`)"]


def test_handover_lock_status_requires_full_closure_and_runtime_record(tmp_path):
    import json
    hc = _script("handover_check")
    assert hc.lock_status(tmp_path)[0] == hc.MISSING
    (tmp_path / "requirements.lock.txt").write_text("# Lock cũ chỉ gói trực tiếp\\npandas==2.2.3\\n", encoding="utf-8")
    (tmp_path / "environment_lock.json").write_text("{}", encoding="utf-8")
    assert hc.lock_status(tmp_path)[0] == hc.FAIL                     # lock hiện hành chỉ khóa gói trực tiếp: không chấp nhận
    (tmp_path / "requirements.lock.txt").write_text("# Lock closure=full: ... sinh bởi scripts/freeze_lock.py\\npandas==2.2.3\\n", encoding="utf-8")
    status, detail = hc.lock_status(tmp_path)
    assert status == hc.MISSING and "Java" in detail and "FinBERT revision" in detail and "JAR connector (SHA-256)" in detail
    full = {"python": "3.12.3", "java": "openjdk 21", "packages": {"apache-flink": "2.3.1"},
            "flink_connector": {"version": "5.1.0-2.3", "sha256": "ab"}, "finbert": {"revision": "r1", "torch": "2.6.0", "transformers": "4.50.0"}}
    (tmp_path / "environment_lock.json").write_text(json.dumps(full), encoding="utf-8")
    status, detail = hc.lock_status(tmp_path)
    assert status == hc.OK and "connector 5.1.0-2.3" in detail


def test_handover_bundle_consistency_checks_ack_store_and_lock_hash(tmp_path):
    import hashlib, json
    hc = _script("handover_check")
    b = tmp_path / "data" / "evidence" / "20261220T010000Z"
    (b / "status").mkdir(parents=True)
    assert hc.bundle_consistency(tmp_path, None) == []
    rows = {r[0]: r for r in hc.bundle_consistency(tmp_path, b)}
    assert rows["Kho xác nhận Producer không lỗi trong lần chạy Live"][1] == hc.MISSING
    (b / "status" / "producer_status.json").write_text(json.dumps({"ack_store": {"state": "degraded", "flush_failures": 3, "dropped": 0}}), encoding="utf-8")
    assert {r[0]: r for r in hc.bundle_consistency(tmp_path, b)}["Kho xác nhận Producer không lỗi trong lần chạy Live"][1] == hc.FAIL
    (b / "status" / "producer_status.json").write_text(json.dumps({"ack_store": {"state": "ok", "flush_failures": 0, "dropped": 0}}), encoding="utf-8")
    (tmp_path / "requirements.lock.txt").write_text("# Lock closure=full\nx==1\n", encoding="utf-8")
    h = hashlib.sha256((tmp_path / "requirements.lock.txt").read_bytes()).hexdigest()
    (b / "MANIFEST.json").write_text(json.dumps({"lock_sha256": {"requirements.lock.txt": h}}), encoding="utf-8")
    rows = {r[0]: r for r in hc.bundle_consistency(tmp_path, b)}
    assert rows["Kho xác nhận Producer không lỗi trong lần chạy Live"][1] == hc.OK and rows["Lockfile hiện hành trùng lockfile trong gói bằng chứng"][1] == hc.OK
    (tmp_path / "requirements.lock.txt").write_text("# Lock closure=full\nx==2\n", encoding="utf-8")        # môi trường đã đổi sau lần chạy Live
    assert {r[0]: r for r in hc.bundle_consistency(tmp_path, b)}["Lockfile hiện hành trùng lockfile trong gói bằng chứng"][1] == hc.FAIL
