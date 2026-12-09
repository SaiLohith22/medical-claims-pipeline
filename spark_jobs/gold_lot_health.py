"""
Step 6b: GOLD lot health - which factory lots are defective?

A single hot reading is noise. A lot where many DIFFERENT pumps overheat is a defect.
Rule (agreed with the "quality team"):
  DEFECTIVE  if >= 20% of the lot's pumps have overheated
  WATCH      if >= 5%
  OK         otherwise

Run: python spark_jobs/gold_lot_health.py
"""
from pyspark.sql import functions as F
from common import get_spark, LAKE

OUT = f"{LAKE}/gold/lot_health"


def main():
    spark = get_spark("gold-lot-health")
    spark.read.format("delta").load(f"{LAKE}/silver/telemetry").createOrReplaceTempView("telemetry")
    spark.read.format("delta").load(f"{LAKE}/silver/dim_lot").createOrReplaceTempView("dim_lot")

    lot_health = spark.sql("""
        WITH per_lot AS (
            SELECT lot_id,
                   COUNT(DISTINCT device_id)                                   AS pumps_reporting,
                   COUNT(DISTINCT CASE WHEN is_overheat THEN device_id END)    AS pumps_overheating,
                   SUM(CASE WHEN is_overheat THEN 1 ELSE 0 END)                AS overheat_readings,
                   ROUND(AVG(dose_accuracy_pct), 1)                            AS avg_dose_accuracy_pct,
                   ROUND(MAX(battery_temp_c), 1)                               AS max_temp_c,
                   MIN(CASE WHEN is_overheat THEN event_time END)              AS first_overheat_at,
                   COUNT(*)                                                    AS readings
            FROM telemetry
            GROUP BY lot_id
        )
        SELECT p.lot_id, l.battery_supplier, l.factory_line, l.build_date, l.units_built,
               p.pumps_reporting, p.pumps_overheating, p.overheat_readings, p.readings,
               ROUND(100.0 * p.pumps_overheating / p.pumps_reporting, 1)   AS pct_pumps_overheating,
               p.avg_dose_accuracy_pct, p.max_temp_c, p.first_overheat_at,
               CASE WHEN p.pumps_overheating >= 0.20 * p.pumps_reporting THEN 'DEFECTIVE'
                    WHEN p.pumps_overheating >= 0.05 * p.pumps_reporting THEN 'WATCH'
                    ELSE 'OK' END                                           AS lot_status,
               current_timestamp()                                          AS _gold_at
        FROM per_lot p
        JOIN dim_lot l USING (lot_id)
        ORDER BY pct_pumps_overheating DESC
    """)

    lot_health.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(OUT)
    lot_health.select("lot_id", "battery_supplier", "pumps_reporting", "pumps_overheating",
                      "pct_pumps_overheating", "avg_dose_accuracy_pct", "lot_status").show()
    print(f"Wrote {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()