from datetime import date, datetime

from src.gold.build_listing_check import build_dup_links, build_price_history, model_projection
from src.gold.verify_listing_check import same_rows


def main():
    from src.common.spark_session import build_spark_session

    spark = build_spark_session("ListingCheckFixtures")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    try:
        rows = [
            ("g1", "guland", "20261110", date(2026, 11, 10), datetime(2026, 11, 10), None, "h1", 100.0, "100"),
            ("g1", "guland", "20261117", date(2026, 11, 17), datetime(2026, 11, 17), None, "h2", 90.0, "90"),
            ("g1", "guland", "20261120", date(2026, 11, 20), datetime(2026, 11, 20), None, "h2", 90.0, "90"),
            ("g2", "guland", "20261120", date(2026, 11, 20), datetime(2026, 11, 20), None, "h3", None, "Thỏa thuận"),
            ("h1", "mogi", "historical_backfill_v1", None, datetime(2025, 11, 1), None, "h4", 120.0, "120"),
        ]
        schema = ("source_id string, source string, batch_id string, snapshot_date date, scraped_at timestamp, "
                  "bronze_ingested_at timestamp, record_hash string, price double, price_str string")
        obs = spark.createDataFrame(rows, schema)
        history = spark.createDataFrame([
            ("g1", "20261110", 1), ("g1", "20261117", 2), ("g2", "20261120", 1), ("h1", "historical_backfill_v1", 1),
        ], "source_id string, batch_id string, version_number int")
        ids = spark.createDataFrame([("g1",), ("g2",), ("h1",)], "source_id string")
        calendar = spark.createDataFrame([("guland", batch, index) for index, batch in enumerate(
            ("20261110", "20261113", "20261117", "20261120"), 1)], "source string, batch_id string, batch_index int")
        timeline = build_price_history(obs, history, ids, calendar).cache()
        observed = {(r.source_id, r.batch_id): r for r in timeline.collect()}
        gap_row = observed[("g1", "20261117")]
        assert (gap_row.missed_batches_between, gap_row.price_change, gap_row.direction) == (1, -10, "DECREASE")
        repeat = observed[("g1", "20261120")]
        assert repeat.version_number == 2 and not repeat.is_version_start and repeat.missed_batches_between == 0
        assert observed[("g2", "20261120")].price is None and observed[("g2", "20261120")].direction is None
        assert observed[("h1", "historical_backfill_v1")].history_scope == "HISTORICAL_ONLY"
        assert observed[("h1", "historical_backfill_v1")].missed_batches_between is None
        assert same_rows(timeline, build_price_history(spark.createDataFrame(rows[::-1], schema), history, ids, calendar))
        timeline.unpersist()

        fact = spark.createDataFrame([("g1", "d1", "https://example.org/g1", 90.0, 40.0),
                                      ("h1", "d1", "https://example.org/h1", 120.0, 40.0),
                                      ("g2", "d1", None, None, 40.0)],
                                     "source_id string, dup_group_id string, ad_url string, price double, area double")
        latest = spark.createDataFrame([("g1", "guland", "h2"), ("h1", "mogi", "h4"), ("g2", "guland", "h3")],
                                       "source_id string, source string, source_record_hash string")
        links = {(r.source_id, r.peer_source_id): r for r in build_dup_links(fact, latest).collect()}
        assert len(links) == 4 and ("g1", "g2") not in links
        assert links[("g1", "h1")].peer_price_difference == 30 and links[("g1", "h1")].has_price_discrepancy is True
        assert links[("g2", "h1")].has_price_discrepancy is None

        legacy = spark.createDataFrame([("g1", 30.0)], "source_id string, predicted_price_per_m2 double")
        projected = model_projection(legacy).first()
        assert projected.model_predicted_price_per_m2 == 30 and projected.model_interval_lower_per_m2 is None
        assert projected.model_shap_top3 is None
        enriched = spark.createDataFrame([("g1", 30.0, 20.0, 40.0, 25.0, [("area", 5.0)])],
            "source_id string, predicted_price_per_m2 double, interval_lower_per_m2 double, "
            "interval_upper_per_m2 double, shap_base_value double, shap_contributions array<struct<feature:string,contribution:double>>")
        projected = model_projection(enriched).first()
        assert projected.model_interval_lower_per_m2 == 20.0 and projected.model_interval_upper_per_m2 == 40.0
        assert [r.feature for r in projected.model_shap_top3] == ["area"]
        print("Listing check Spark fixtures PASS (gaps, chronology, deterministic ordering, duplicate links, optional model fields)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
