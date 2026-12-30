import json

import pytest

from tuning import data, page, report_job, skew_job
from tuning.session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def folder(spark, tmp_path_factory):
    path = tmp_path_factory.mktemp("data")
    data.generate(spark, path, orders=20_000, customers=500)
    return path


@pytest.mark.parametrize("job", [report_job, skew_job])
def test_every_version_gives_the_same_answer(spark, folder, job):
    answers = [version(spark, folder).collect() for version in job.VERSIONS]
    assert answers[0]
    assert all(answer == answers[0] for answer in answers)


def test_report_covers_only_the_last_seven_days(spark, folder):
    rows = report_job.v3_broadcast_join(spark, folder).collect()
    days = sorted({row.order_date.isoformat() for row in rows})
    assert len(days) == 7
    assert days[0] == report_job.SINCE
    assert all(row.revenue > 0 for row in rows)


def test_skewed_job_counts_every_order(spark, folder):
    rows = skew_job.s0_skewed(spark, folder).collect()
    assert sum(row.orders for row in rows) == 20_000


def test_one_customer_really_dominates(spark, folder):
    orders = spark.read.parquet(str(folder / "orders_parquet"))
    share = orders.filter(f"customer_id = {data.BIG_CUSTOMER}").count() / 20_000
    assert 0.35 < share < 0.45


def test_page_is_up_to_date():
    results = json.loads(page.RESULTS.read_text(encoding="utf-8"))
    assert page.PAGE.read_text(encoding="utf-8") == page.render(results)
