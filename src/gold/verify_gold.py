"""Verify Gold Iceberg tables directly and emit machine-readable evidence."""
from __future__ import annotations
import json, sys
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F

PROJECT_ROOT=Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path: sys.path.insert(0,str(PROJECT_ROOT))
from src.common.spark_session import build_spark_session,ensure_gold_namespace,ensure_silver_namespace,table_location
from src.common.table_fingerprints import GRAINS
from src.gold.build_bq_evidence import GENUINE_CUT
from src.gold.commute_road import ROAD_CELL_TOLERANCE_KM, ring_sql
from src.gold.gold_rules import COMMUTE_TOLERANCE_KM,MAX_DISTANCE_DIFF_KM,MAX_FLAG_SHARE_GAP,MIN_PEER_GROUP_SIZE,MIN_SUBSTITUTION_SIMILARITY,UNKNOWN_KEY,load_bands

DIMENSIONS={"dim_source":"source_key","dim_date":"date_key","dim_location":"location_key","dim_property_category":"property_category_key","dim_price_band":"band_key","dim_area_band":"band_key","dim_unit_price_band":"band_key","dim_room_band":"band_key","dim_dq_status":"dq_status_key"}
BAND_TABLES={"price":"dim_price_band","area":"dim_area_band","unit_price":"dim_unit_price_band","room":"dim_room_band"}
BQ_GRAINS={"agg_peer_group_benchmark":["peer_group_id"],"fact_listing_price_assessment":["source_id"],"agg_budget_tradeoff":["price_band_key","location_key","property_category_key"],"fact_budget_pareto":["source_id"],"agg_area_substitution":["origin_location_key","alternative_location_key","property_category_key","area_band_key"],"agg_dq_kpi":["source_key"],"fact_listing_price_change":["source_id","version_number"],"agg_market_overview":["province_name","property_category_key"]}
BAND_VALUES={"price_band_key":("price","dim_price_band"),"area_band_key":("area","dim_area_band"),"unit_price_band_key":("price_per_m2","dim_unit_price_band"),"room_band_key":("rooms","dim_room_band")}
FLAGS=["title_has_legal","title_has_furnished","title_has_frontage","title_has_elevator","title_has_car_access"]
BQ_GRAINS["fact_listing_lifecycle"]=["source_id"]
BQ_GRAINS["fact_listing_price_model"]=["source_id"]
BQ_GRAINS["agg_price_model_coefficient"]=["property_category_key","factor","level"]
BQ_GRAINS["agg_commute_district"]=["destination_id","location_key","property_category_key","area_band_key"]
BQ_GRAINS["fact_listing_commute"]=["source_id","destination_id"]
BQ_GRAINS["agg_commute_substitution"]=["destination_id","origin_location_key","alternative_location_key","property_category_key","area_band_key"]
BQ_GRAINS["dim_amenity"]=["amenity_id"]
BQ_GRAINS["fact_listing_amenity"]=["source_id"]
BQ_GRAINS["agg_amenity_premium"]=["location_key","property_category_key","area_band_key","amenity_kind"]
BQ_GRAINS.update({name.removeprefix("gold."): grain for name, grain in GRAINS.items() if name.startswith("gold.ev_")})
BQ_GRAINS["dim_land_price_hcm_2026"]=GRAINS["gold.dim_land_price_hcm_2026"]
BQ_GRAINS["fact_listing_check"]=GRAINS["gold.fact_listing_check"]
BQ_GRAINS["fact_listing_snapshot"]=GRAINS["gold.fact_listing_snapshot"]
BQ_GRAINS["fact_reprice_score"]=GRAINS["gold.fact_reprice_score"]
BQ_FKS={"date_key":"dim_date","location_key":"dim_location","origin_location_key":"dim_location","alternative_location_key":"dim_location","property_category_key":"dim_property_category","area_band_key":"dim_area_band","room_band_key":"dim_room_band","price_band_key":"dim_price_band","source_key":"dim_source"}
FACT_FKS={"source_key":"dim_source","date_key":"dim_date","posted_date_key":"dim_date","location_key":"dim_location","property_category_key":"dim_property_category","price_band_key":"dim_price_band","area_band_key":"dim_area_band","unit_price_band_key":"dim_unit_price_band","room_band_key":"dim_room_band","dq_status_key":"dim_dq_status"}

def main() -> None:
    spark=build_spark_session("VerifyGold"); silver=ensure_silver_namespace(spark); gold=ensure_gold_namespace(spark); checks={}; metrics={}
    dims={name:spark.table(f"{gold}.{name}") for name in DIMENSIONS}; fact=spark.table(f"{gold}.fact_listing")
    counts={name:df.count() for name,df in dims.items()}; counts["fact_listing"]=fact.count()
    for name,key in DIMENSIONS.items():
        df=dims[name]; unknown=df.filter(F.col(key)==UNKNOWN_KEY).count(); duplicate=counts[name]-df.select(key).distinct().count(); null_keys=df.filter(F.col(key).isNull()).count()
        checks[f"{name}_one_unknown_row"]=unknown==1; checks[f"{name}_key_unique"]=duplicate==0 and null_keys==0
    for dimension,table in BAND_TABLES.items():
        rows=sorted((r["lower_bound"],r["upper_bound"]) for r in dims[table].filter(F.col("band_key")!=UNKNOWN_KEY).collect())
        contiguous=bool(rows) and all(a[1] is not None and a[1]==b[0] for a,b in zip(rows,rows[1:])) and rows[-1][1] is None
        checks[f"{table}_contiguous"]=contiguous and len(rows)==len(load_bands()[dimension])
    checks["fact_grain_unique"]=counts["fact_listing"]==fact.select("source_id").distinct().count()
    for column,dim in FACT_FKS.items():
        key=DIMENSIONS[dim]; nulls=fact.filter(F.col(column).isNull()).count()
        orphans=fact.join(dims[dim].select(F.col(key).alias(column)),column,"left_anti").count()
        metrics[f"{column}_unknown"]=fact.filter(F.col(column)==UNKNOWN_KEY).count(); metrics[f"{column}_orphans"]=orphans
        checks[f"fact_fk_{column}"]=nulls==0 and orphans==0
    current=spark.table(f"{silver}.silver_listings_current_27"); feature=spark.table(f"{silver}.listing_feature")
    expected=current.select("source_id","is_rent").join(feature.select("source_id","dq_status"),"source_id").filter((F.col("is_rent")==False)&(F.col("dq_status")!="REJECT")).count()
    metrics["fact_expected_rows"]=expected; checks["fact_row_count_matches_silver"]=counts["fact_listing"]==expected
    expected_ids=current.select("source_id","is_rent").join(feature.select("source_id","dq_status"),"source_id").filter((F.col("is_rent")==False)&(F.col("dq_status")!="REJECT")).select("source_id")
    metrics["fact_ids_missing"]=expected_ids.join(fact.select("source_id"),"source_id","left_anti").count()
    metrics["fact_ids_unexpected"]=fact.select("source_id").join(expected_ids,"source_id","left_anti").count()
    checks["fact_source_id_set_matches_silver"]=metrics["fact_ids_missing"]==0 and metrics["fact_ids_unexpected"]==0
    for key,(value,table) in BAND_VALUES.items():
        bands=dims[table].select(F.col("band_key").alias(key),"lower_bound","upper_bound")
        joined=fact.select("source_id",key,F.col(value).cast("double").alias("v")).join(bands,key,"left")
        known=(F.col("v").isNotNull())&(F.col("v")>0)
        wrong=joined.filter(
            ((F.col(key)!=UNKNOWN_KEY)&~(known&(F.col("v")>=F.col("lower_bound"))&(F.col("upper_bound").isNull()|(F.col("v")<F.col("upper_bound")))))
            |((F.col(key)==UNKNOWN_KEY)&known)
        ).count()
        metrics[f"fact_{key}_misassigned"]=wrong; checks[f"fact_{key}_matches_value"]=wrong==0
    metrics["location_conflict_rows"]=fact.filter("is_location_conflict").count()
    checks["location_conflict_has_unknown_location"]=fact.filter("is_location_conflict AND (location_key<>-1 OR distance_to_center_km IS NOT NULL)").count()==0
    groups=fact.filter("is_cross_source_dup_suspect").groupBy("dup_group_id","dup_group_status").agg(F.sum(F.col("is_dup_representative").cast("int")).alias("reps"),F.count("*").alias("n"),F.countDistinct("source_key").alias("sources"))
    checks["dup_resolved_one_representative"]=groups.filter("dup_group_status='RESOLVED' AND reps<>1").count()==0
    checks["dup_resolved_one_listing_per_source"]=groups.filter("dup_group_status='RESOLVED' AND sources<>n").count()==0
    checks["dup_ambiguous_not_collapsed"]=groups.filter("dup_group_status='AMBIGUOUS' AND reps<>n").count()==0
    checks["dup_ambiguous_really_ambiguous"]=groups.filter("dup_group_status='AMBIGUOUS' AND sources=n").count()==0
    metrics["dup_ambiguous_groups"]=groups.filter("dup_group_status='AMBIGUOUS'").count()
    checks["dup_groups_have_two_members"]=groups.filter("n<2").count()==0
    checks["non_suspect_is_representative"]=fact.filter("NOT is_cross_source_dup_suspect AND NOT is_dup_representative").count()==0
    metrics["dup_suspect_rows"]=fact.filter("is_cross_source_dup_suspect").count(); metrics["representative_rows"]=fact.filter("is_dup_representative").count()
    bq={name:spark.table(f"{gold}.{name}") for name in BQ_GRAINS}
    for name,df in bq.items():
        counts[name]=df.count(); checks[f"{name}_grain_unique"]=counts[name]==df.select(*BQ_GRAINS[name]).distinct().count()
        orphans=0
        for column,dim in BQ_FKS.items():
            if column in df.columns:
                orphans+=df.filter(F.col(column).isNotNull()).join(dims[dim].select(F.col(DIMENSIONS[dim]).alias(column)),column,"left_anti").count()
        checks[f"{name}_fk_valid"]=orphans==0
    reps=fact.filter("is_dup_representative"); metrics["representative_rows"]=reps.count()
    peer=bq["agg_peer_group_benchmark"]; assess=bq["fact_listing_price_assessment"]
    checks["benchmark_min_group_size"]=peer.filter(F.col("n_listings")<MIN_PEER_GROUP_SIZE).count()==0
    recomputed=reps.filter((F.col("location_key")!=UNKNOWN_KEY)&(F.col("property_category_key")!=UNKNOWN_KEY)&(F.col("price_per_m2")>0)).groupBy("location_key","property_category_key").count()
    published=peer.filter("benchmark_level='LOC_CAT'").select("location_key","property_category_key",F.col("n_listings").alias("count"))
    checks["benchmark_counts_match_fact"]=published.exceptAll(recomputed).count()==0
    checks["assessment_covers_representatives"]=counts["fact_listing_price_assessment"]==metrics["representative_rows"]
    checks["price_ratio_positive"]=assess.filter(F.col("price_ratio").isNotNull()&(F.col("price_ratio")<=0)).count()==0
    checks["assessment_position_consistent"]=assess.filter((F.col("price_position")=="khong_du_du_lieu")!=F.col("peer_group_id").isNull()).count()==0
    expected_position=(F.when(F.col("peer_group_id").isNull(),"khong_du_du_lieu")
        .when(F.col("price_per_m2")<F.col("peer_p25_price_per_m2"),"duoi_p25")
        .when(F.col("price_per_m2")>F.col("peer_p75_price_per_m2"),"tren_p75").otherwise("p25_p75"))
    metrics["assessment_position_mismatch"]=assess.filter(F.col("price_position")!=expected_position).count()
    checks["assessment_position_recomputed"]=metrics["assessment_position_mismatch"]==0
    peer_join=assess.filter("peer_group_id IS NOT NULL").join(peer.select("peer_group_id",F.col("p25_price_per_m2").alias("g25"),F.col("p75_price_per_m2").alias("g75"),F.col("n_listings").alias("gn")),"peer_group_id","left")
    checks["assessment_peer_values_match_benchmark"]=peer_join.filter("g25 IS NULL OR g25<>peer_p25_price_per_m2 OR g75<>peer_p75_price_per_m2 OR gn<>peer_n").count()==0
    priced=reps.filter(F.col("price_band_key")!=UNKNOWN_KEY)
    checks["budget_tradeoff_sum_matches"]=bq["agg_budget_tradeoff"].agg(F.sum("n_listings")).first()[0]==priced.count()
    pareto=bq["fact_budget_pareto"]
    checks["pareto_covers_priced_listings"]=counts["fact_budget_pareto"]==priced.filter((F.col("price")>0)&(F.col("area")>0)).count()
    keys=["price_band_key","location_key","property_category_key"]
    pts=pareto.join(fact.select("source_id","price","area","rooms",*FLAGS),"source_id")
    a=pts.select(*keys,*[F.col(c).alias(f"a_{c}") for c in ["source_id","price","area","rooms",*FLAGS]])
    b=pts.select(*keys,*[F.col(c).alias(f"b_{c}") for c in ["source_id","price","area","rooms",*FLAGS]])
    rooms_ge=(F.col("b_rooms").isNull()&F.col("a_rooms").isNull())|(F.col("b_rooms")>=F.col("a_rooms"))
    flags_ge=[F.col(f"b_{f}").cast("int")>=F.col(f"a_{f}").cast("int") for f in FLAGS]
    strictly=(F.col("b_price")<F.col("a_price"))|(F.col("b_area")>F.col("a_area"))|(F.col("b_rooms")>F.col("a_rooms"))|(F.greatest(*[F.col(f"b_{f}").cast("int")-F.col(f"a_{f}").cast("int") for f in FLAGS])>0)
    dominated_by=a.join(b,keys).filter((F.col("a_source_id")!=F.col("b_source_id"))&(F.col("b_price")<=F.col("a_price"))&(F.col("b_area")>=F.col("a_area"))&F.coalesce(rooms_ge,F.lit(False)))
    for cond in flags_ge: dominated_by=dominated_by.filter(cond)
    dominated_ids=dominated_by.filter(strictly).select(F.col("a_source_id").alias("source_id")).distinct()
    labelled=pareto.select("source_id","is_pareto_efficient").join(dominated_ids.withColumn("dominated",F.lit(True)),"source_id","left").fillna(False,subset=["dominated"])
    metrics["pareto_label_mismatch"]=labelled.filter(F.col("is_pareto_efficient")==F.col("dominated")).count()
    checks["pareto_labels_recomputed"]=metrics["pareto_label_mismatch"]==0
    checks["pareto_every_group_has_frontier"]=pareto.groupBy("price_band_key","location_key","property_category_key").agg(F.max(F.col("is_pareto_efficient").cast("int")).alias("m")).filter("m<>1").count()==0
    sub=bq["agg_area_substitution"]; districts=dims["dim_location"].select("location_key","province_name")
    checks["substitution_cheaper_at_target_area"]=sub.filter(F.col("estimated_cost_alternative_at_target_area")>=F.col("estimated_cost_origin_at_target_area")).count()==0
    checks["substitution_distance_cap"]=sub.filter(F.col("distance_diff_km").isNull()|(F.col("distance_diff_km")>MAX_DISTANCE_DIFF_KM+1e-3)).count()==0
    checks["substitution_similarity_and_flag_cap"]=sub.filter((F.col("feature_similarity")<MIN_SUBSTITUTION_SIMILARITY)|(F.col("max_flag_share_gap")>MAX_FLAG_SHARE_GAP)).count()==0
    origin_groups=peer.filter("benchmark_level='LOC_CAT_AREA'").select(F.col("location_key").alias("origin_location_key"),"property_category_key","area_band_key",F.col("median_area").alias("m_area"))
    checks["substitution_target_area_is_origin_median"]=sub.join(origin_groups,["origin_location_key","property_category_key","area_band_key"],"left").filter("m_area IS NULL OR m_area<>target_area").count()==0
    same_province=sub.join(districts.withColumnRenamed("location_key","origin_location_key").withColumnRenamed("province_name","p1"),"origin_location_key").join(districts.withColumnRenamed("location_key","alternative_location_key").withColumnRenamed("province_name","p2"),"alternative_location_key")
    checks["substitution_same_province"]=same_province.filter("p1<>p2").count()==0
    csub=bq["agg_commute_substitution"]; cdist=bq["agg_commute_district"]
    checks["commute_substitution_within_tolerance"]=csub.filter(F.col("alternative_commute_km")>F.col("origin_commute_km")+COMMUTE_TOLERANCE_KM+1e-6).count()==0
    checks["commute_substitution_cheaper_and_similar"]=csub.filter((F.col("estimated_cost_alternative_at_target_area")>=F.col("estimated_cost_origin_at_target_area"))|(F.col("feature_similarity")<MIN_SUBSTITUTION_SIMILARITY)|(F.col("max_flag_share_gap")>MAX_FLAG_SHARE_GAP)).count()==0
    checks["commute_substitution_target_area_is_origin_median"]=csub.join(origin_groups,["origin_location_key","property_category_key","area_band_key"],"left").filter("m_area IS NULL OR m_area<>target_area").count()==0
    seg=["destination_id","property_category_key","area_band_key"]
    beaten=cdist.alias("a").join(cdist.alias("b"),[F.col(f"a.{c}")==F.col(f"b.{c}") for c in seg]).filter("b.location_key<>a.location_key AND b.commute_km<=a.commute_km AND b.estimated_cost_at_target_area<=a.estimated_cost_at_target_area AND (b.commute_km<a.commute_km OR b.estimated_cost_at_target_area<a.estimated_cost_at_target_area)").select(*[F.col(f"a.{c}") for c in seg],F.col("a.location_key")).distinct()
    metrics["commute_efficient_label_mismatch"]=cdist.filter("is_commute_efficient").select(*seg,"location_key").intersect(beaten).count()+cdist.filter("NOT is_commute_efficient").select(*seg,"location_key").exceptAll(beaten).count()
    checks["commute_efficient_labels_recomputed"]=metrics["commute_efficient_label_mismatch"]==0
    checks["commute_every_segment_has_efficient_district"]=cdist.groupBy(*seg).agg(F.max(F.col("is_commute_efficient").cast("int")).alias("m")).filter("m<>1").count()==0
    croad=bq["fact_listing_commute"]
    metrics["commute_road_pairs"]=croad.count()
    metrics["commute_road_shorter_than_straight"]=croad.filter(F.col("road_km")<F.col("straight_km")-ROAD_CELL_TOLERANCE_KM).count()
    checks["commute_road_not_shorter_than_straight"]=metrics["commute_road_pairs"]>0 and metrics["commute_road_shorter_than_straight"]<=0.01*metrics["commute_road_pairs"]
    checks["commute_road_rings_match_distance"]=croad.filter(F.expr(f"NOT ({ring_sql('road_km')} <=> ring)")).count()==0
    rdist=cdist.filter("road_km IS NOT NULL")
    road_beaten=rdist.alias("a").join(rdist.alias("b"),[F.col(f"a.{c}")==F.col(f"b.{c}") for c in seg]).filter("b.location_key<>a.location_key AND b.road_km<=a.road_km AND b.estimated_cost_at_target_area<=a.estimated_cost_at_target_area AND (b.road_km<a.road_km OR b.estimated_cost_at_target_area<a.estimated_cost_at_target_area)").select(*[F.col(f"a.{c}") for c in seg],F.col("a.location_key")).distinct()
    metrics["commute_road_frontier_mismatch"]=rdist.filter("is_road_frontier").select(*seg,"location_key").intersect(road_beaten).count()+rdist.filter("NOT is_road_frontier").select(*seg,"location_key").exceptAll(road_beaten).count()
    checks["commute_road_frontier_recomputed"]=metrics["commute_road_frontier_mismatch"]==0 and cdist.filter("road_km IS NULL AND is_road_frontier IS NOT NULL").count()==0
    ev={name:spark.table(f"{gold}.{name}") for name in ("ev_budget_pairs","ev_reprice","ev_calibration","ev_flag_check")}
    pairs=ev["ev_budget_pairs"]
    checks["evidence_pairs_constraints"]=pairs.count()>0 and pairs.filter("NOT (gia_b_ty <= 0.9*gia_a_ty + 1e-9 AND dt_b BETWEEN 1.2*dt_a AND 2*dt_a AND phong_b >= phong_a)").count()==0
    checks["evidence_reprice_one_row_per_listing"]=ev["ev_reprice"].count()==ev["ev_reprice"].select("source_id").distinct().count()>0
    checks["evidence_calibration_test_deciles"]=ev["ev_calibration"].filter("nhom_gia_uoc_tinh NOT RLIKE '^D(0[1-9]|10)$'").count()==0
    checks["evidence_flag_groups_min_size"]=ev["ev_flag_check"].filter("n_co < 5 OR n_khong < 5").count()==0
    cut_dates=bq["fact_listing_price_change"].alias("c").filter(F.expr(GENUINE_CUT)).select("source_id",F.date_format("changed_at","yyyy-MM-dd").alias("ngay_ha_gia"))
    examples=spark.table(f"{gold}.ev_reprice_examples")
    metrics["evidence_examples_without_cut_date"]=examples.select("source_id","ngay_ha_gia").exceptAll(cut_dates.distinct()).count()
    checks["evidence_examples_cut_date"]=examples.count()>0 and metrics["evidence_examples_without_cut_date"]==0
    kpi=bq["agg_dq_kpi"].agg(*[F.sum(c).alias(c) for c in ("bronze_rows","reject_rows","observation_rows","current_rows","fact_rows","representative_rows")]).first()
    quarantine=spark.table(f"{silver}.listing_dq_quarantine").count(); observation=spark.table(f"{silver}.listing_observation").count()
    checks["dq_kpi_matches_silver_and_gold"]=(kpi["reject_rows"]==quarantine and kpi["observation_rows"]==observation and kpi["current_rows"]==current.count() and kpi["fact_rows"]==counts["fact_listing"] and kpi["representative_rows"]==metrics["representative_rows"] and kpi["bronze_rows"]-kpi["reject_rows"]>=kpi["observation_rows"])
    checks["price_change_nonzero"]=bq["fact_listing_price_change"].filter((F.col("price_change")==0)|(F.col("previous_price")<=0)).count()==0
    checks["market_overview_sum_matches"]=bq["agg_market_overview"].agg(F.sum("n_listings")).first()[0]==metrics["representative_rows"]
    locations={name:spark.sql(f"DESCRIBE TABLE EXTENDED {gold}.{name}").filter("col_name='Location'").first()["data_type"].rstrip("/") for name in [*DIMENSIONS,"fact_listing",*BQ_GRAINS]}
    checks["tables_in_gold_bucket"]=all(loc==table_location(f"{gold}.{name}") for name,loc in locations.items())
    from src.gold.verify_listing_lifecycle import verify_lifecycle
    lifecycle_checks,lifecycle_metrics=verify_lifecycle(spark,silver,gold)
    checks.update(lifecycle_checks); metrics.update(lifecycle_metrics)
    from src.gold.verify_price_model import verify_price_model
    model_checks,model_metrics=verify_price_model(spark,gold)
    checks.update(model_checks); metrics.update(model_metrics)
    from src.gold.verify_amenities import verify_amenities
    amenity_checks,amenity_metrics=verify_amenities(spark,silver,gold)
    from src.gold.verify_listing_check import verify_listing_check
    listing_check_checks,listing_check_metrics=verify_listing_check(spark,silver,gold)
    checks.update(listing_check_checks); metrics.update(listing_check_metrics)
    checks.update(amenity_checks); metrics.update(amenity_metrics)
    from src.gold.verify_reprice import verify_reprice
    reprice_checks,reprice_metrics=verify_reprice(spark,silver,gold)
    checks.update(reprice_checks); metrics.update(reprice_metrics)
    failures=[name for name,passed in checks.items() if not passed]
    summary={"generated_at":datetime.now(timezone.utc).isoformat(),"namespace":gold,"table_counts":counts,"checks":checks,"metrics":metrics,"table_locations":locations,"status":"PASS" if not failures else "FAIL","failures":failures}
    for out in (PROJECT_ROOT/"outputs/validation",PROJECT_ROOT/"docs/validation"):
        out.mkdir(parents=True,exist_ok=True); (out/"gold_verification.json").write_text(json.dumps(summary,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    print(json.dumps(summary,ensure_ascii=False,indent=2)); spark.stop()
    if failures: raise RuntimeError("Gold verification failed: "+", ".join(failures))

if __name__=="__main__": main()
