from scripts.aggregate_formal_collector_packages import aggregate


def test_smoke_and_missing_packages_never_enter_formal_aggregation(tmp_path):
    report = aggregate(tmp_path)
    assert report["registered_domains"] == 33
    assert report["counts"]["MISSING"] == 33
    assert report["all_pass"] is False
