"""All generators -> staging -> validate -> release every batch in order -> validate again."""

import os

from wb_gen import api_payloads, azure_sql, csv_feeds, reviews, web_events
from wb_gen.feed import write_output
from wb_gen.release import NOT_RELEASABLE, release_batch
from wb_gen.validate import validate_run

GENERATORS = [
    csv_feeds.generate_payments,
    csv_feeds.generate_destinations,
    reviews.generate_reviews,
    web_events.generate_clickstream,
    web_events.generate_page_views,
    api_payloads.generate_hosts,
    api_payloads.generate_properties,
    api_payloads.generate_support_logs,
    azure_sql.generate_azure_sql,
]


def test_generate_validate_release(universe, cfg):
    outputs = [g(universe, cfg) for g in GENERATORS]
    assert len({o.feed for o in outputs}) == len(outputs)
    for out in outputs:
        write_output(out, cfg)
    failed = [f for f in validate_run(cfg) if f["status"] != "OK"]
    assert failed == []

    for out in outputs:
        if out.feed in NOT_RELEASABLE:
            continue
        for b in out.manifest["batches"]:
            release_batch(cfg, out.feed, int(b["batch"].split("_")[1]))
    failed = [f for f in validate_run(cfg) if f["status"] != "OK"]
    assert failed == []
    assert not os.path.exists(f"{cfg.inbox_dir}/azure_sql")


def test_defect_ids_unique_across_run(universe, cfg):
    ids = [
        d["defect_id"]
        for g in GENERATORS
        for b in g(universe, cfg).manifest["batches"]
        for d in b["defects"]
    ]
    assert len(ids) == len(set(ids))
