# Databricks notebook source
# DBTITLE 1,catalog widget
dbutils.widgets.text("catalog","sarathi")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# DBTITLE 1,overview
# MAGIC %md
# MAGIC ## Task 3 — Driver history (gold)
# MAGIC
# MAGIC Build a **driver dimension** from the driver master (`bronze.drivers`) and the two change files (`bronze.driver_changes`):
# MAGIC
# MAGIC * **home hub, vehicle and employment type keep full history** — a change to any of them opens a new **version**, valid from the change's effective date until the next version starts (SCD Type 2)
# MAGIC * a change of **phone number overwrites the phone on every version** of that driver and creates no new version (SCD Type 1)
# MAGIC * a change that alters **none** of these attributes creates nothing
# MAGIC * changes are applied in **effective-date order**; a change dated **earlier than the start of the driver's current version** is not applied and is recorded with its reason
# MAGIC * a driver **not yet in the dimension is added**
# MAGIC * applying a change file a **second time changes nothing** (idempotent)
# MAGIC * every event that carries a driver is **linked to the version of that driver valid at the event time**
# MAGIC
# MAGIC **Outputs:** `gold.drivers` (the dimension) plus `gold.event_driver_versions` (event → version link) and `gold.driver_hub_credit` (deliveries credited to each hub for drivers who changed hub). Operational tables — `operation.driver_change_log` + `operation.driver_change_runs` (audit and run log) — live in the **operation** schema, like `ingestion_log`.

# COMMAND ----------

# DBTITLE 1,Step 1 - sources
# MAGIC %md
# MAGIC ### Step 1 — sources and the gold schema

# COMMAND ----------

# DBTITLE 1,Step 1 - load sources
# the gold schema holds the driver dimension and its logs
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")

print(f"bronze.drivers        : {spark.sql(f'SELECT COUNT(*) FROM {catalog}.bronze.drivers').first()[0]} rows")
print("bronze.driver_changes :")
spark.sql(f"""
SELECT source_file, COUNT(*) AS rows
FROM {catalog}.bronze.driver_changes
GROUP BY source_file
ORDER BY source_file
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Step 2 - clean
# MAGIC %md
# MAGIC ### Step 2 — clean and standardise

# COMMAND ----------

# DBTITLE 1,Step 2 - cleaned views
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW drivers_clean AS
SELECT trim(driver_id)                        AS driver_id,
       trim(driver_name)                      AS driver_name,
       trim(phone)                            AS phone,
       trim(licence_no)                       AS licence_no,
       upper(trim(home_hub))                  AS home_hub,
       upper(trim(vehicle_id))                 AS vehicle_id,
       initcap(lower(trim(employment_type)))  AS employment_type,
       to_date(joined_on, 'yyyy-MM-dd')       AS joined_on
FROM {catalog}.bronze.drivers
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW changes_clean AS
SELECT source_file,
       trim(driver_id)                        AS driver_id,
       to_date(effective_date, 'yyyy-MM-dd')  AS effective_date,
       trim(driver_name)                      AS driver_name,
       trim(phone)                            AS phone,
       trim(licence_no)                       AS licence_no,
       upper(trim(home_hub))                  AS home_hub,
       upper(trim(vehicle_id))                 AS vehicle_id,
       initcap(lower(trim(employment_type)))  AS employment_type,
       to_date(joined_on, 'yyyy-MM-dd')       AS joined_on
FROM {catalog}.bronze.driver_changes
""")

# proof: standardisation lost nothing and every key column parsed
spark.sql("""
SELECT (SELECT COUNT(*) FROM drivers_clean)                       AS master_rows,
       (SELECT COUNT(DISTINCT employment_type) FROM drivers_clean)  AS employment_types,
       (SELECT COUNT(DISTINCT home_hub) FROM drivers_clean)        AS hubs,
       (SELECT COUNT(*) FROM changes_clean)                       AS change_rows,
       (SELECT SUM(CASE WHEN driver_id IS NULL OR effective_date IS NULL
                         OR joined_on IS NULL THEN 1 ELSE 0 END)
        FROM changes_clean)                                       AS rows_with_null_keys
""").show()

# COMMAND ----------

# DBTITLE 1,Step 3 - apply engine
# MAGIC %md
# MAGIC ### Step 3 — the apply engine

# COMMAND ----------

# DBTITLE 1,Step 3 - apply change files
# current state of every driver: attributes of the current version
# + the master data, whose phone is overwritten whenever it changes
driver_state, driver_master = {}, {}
version_rows, applied_lines, change_log, run_log = [], set(), [], []

# ---- seed the dimension from the driver master ----------------------
for r in spark.sql("SELECT * FROM drivers_clean").collect():
    driver_state[r["driver_id"]] = {
        "home_hub": r["home_hub"], "vehicle_id": r["vehicle_id"],
        "employment_type": r["employment_type"], "version_start": r["joined_on"]}
    driver_master[r["driver_id"]] = {
        "driver_name": r["driver_name"], "licence_no": r["licence_no"],
        "joined_on": r["joined_on"], "phone": r["phone"]}
    version_rows.append({"driver_id": r["driver_id"], "home_hub": r["home_hub"],
                         "vehicle_id": r["vehicle_id"],
                         "employment_type": r["employment_type"],
                         "effective_from": r["joined_on"]})

OUTCOME_KEY = {"DUPLICATE": "duplicates", "DRIVER_ADDED": "drivers_added",
               "VERSION_CREATED": "versions_created", "PHONE_UPDATED": "phone_updates",
               "NO_EFFECT": "no_effect", "REJECTED": "rejected"}

def apply_change_file(source_file, application):
    """Apply one change file, in effective-date order, and log everything."""
    counts = {"rows": 0, "duplicates": 0, "drivers_added": 0, "versions_created": 0,
              "phone_updates": 0, "no_effect": 0, "rejected": 0}
    versions_before = len(version_rows)
    rows = spark.sql(f"""
        SELECT * FROM changes_clean
        WHERE source_file = '{source_file}'
        ORDER BY effective_date, driver_id""").collect()
    for r in rows:
        counts["rows"] += 1
        # the full line identifies an applied change (idempotency)
        line = (source_file, r["driver_id"], r["effective_date"], r["driver_name"],
                r["phone"], r["licence_no"], r["home_hub"], r["vehicle_id"],
                r["employment_type"], r["joined_on"])
        state = driver_state.get(r["driver_id"])

        if line in applied_lines:
            outcome, reason = "DUPLICATE", "identical line already applied before"

        elif state is None:                        # driver not yet in the dimension
            outcome, reason = "DRIVER_ADDED", "driver not yet in the dimension"
            driver_state[r["driver_id"]] = {
                "home_hub": r["home_hub"], "vehicle_id": r["vehicle_id"],
                "employment_type": r["employment_type"], "version_start": r["joined_on"]}
            driver_master[r["driver_id"]] = {
                "driver_name": r["driver_name"], "licence_no": r["licence_no"],
                "joined_on": r["joined_on"], "phone": r["phone"]}
            version_rows.append({"driver_id": r["driver_id"], "home_hub": r["home_hub"],
                                 "vehicle_id": r["vehicle_id"],
                                 "employment_type": r["employment_type"],
                                 "effective_from": r["joined_on"]})

        elif r["effective_date"] < state["version_start"]:
            outcome = "REJECTED"
            reason = (f"effective date {r['effective_date']} earlier than the start of "
                      f"the current version ({state['version_start']})")

        elif (r["home_hub"], r["vehicle_id"], r["employment_type"]) != \
             (state["home_hub"], state["vehicle_id"], state["employment_type"]):
            outcome, reason = "VERSION_CREATED", "home hub / vehicle / employment type changed"
            version_rows.append({"driver_id": r["driver_id"], "home_hub": r["home_hub"],
                                 "vehicle_id": r["vehicle_id"],
                                 "employment_type": r["employment_type"],
                                 "effective_from": r["effective_date"]})
            state.update(home_hub=r["home_hub"], vehicle_id=r["vehicle_id"],
                         employment_type=r["employment_type"], version_start=r["effective_date"])
            if r["phone"] != driver_master[r["driver_id"]]["phone"]:
                driver_master[r["driver_id"]]["phone"] = r["phone"]   # overwritten everywhere

        elif r["phone"] != driver_master[r["driver_id"]]["phone"]:
            outcome, reason = "PHONE_UPDATED", "only the phone changed - overwritten on every version"
            driver_master[r["driver_id"]]["phone"] = r["phone"]

        else:
            outcome, reason = "NO_EFFECT", "no tracked attribute changed"

        applied_lines.add(line)
        counts[OUTCOME_KEY[outcome]] += 1
        change_log.append((source_file, application, r["driver_id"],
                           r["effective_date"], outcome, reason))
    run_log.append({"source_file": source_file, "application": application,
                    "versions_before": versions_before, "versions_after": len(version_rows),
                    **counts})

FILE_15 = "driver_changes_2026-11-15.csv"
FILE_29 = "driver_changes_2026-11-29.csv"

apply_change_file(FILE_15, "first run")
apply_change_file(FILE_29, "first run")
apply_change_file(FILE_15, "REPEATED run")       # must change nothing

print(f"drivers in dimension : {len(driver_master)}")
print(f"total versions       : {len(version_rows)}\n")
for r in run_log:
    print(f"{r['source_file']} ({r['application']}): rows={r['rows']} duplicates={r['duplicates']} "
          f"drivers_added={r['drivers_added']} versions_created={r['versions_created']} "
          f"phone_updates={r['phone_updates']} no_effect={r['no_effect']} rejected={r['rejected']} "
          f"| versions {r['versions_before']} -> {r['versions_after']}")

# COMMAND ----------

# DBTITLE 1,Step 4 - dimension
# MAGIC %md
# MAGIC ### Step 4 — the driver dimension

# COMMAND ----------

# DBTITLE 1,Step 4 - write gold.drivers
# attach master data + final (overwritten) phone to every version
rows_out = []
for v in version_rows:
    m = driver_master[v["driver_id"]]
    rows_out.append((v["driver_id"], m["driver_name"], m["licence_no"], m["phone"],
                     v["home_hub"], v["vehicle_id"], v["employment_type"],
                     m["joined_on"], v["effective_from"]))

spark.createDataFrame(rows_out,
    "driver_id string, driver_name string, licence_no string, phone string, "
    "home_hub string, vehicle_id string, employment_type string, "
    "joined_on date, effective_from date").createOrReplaceTempView("driver_versions")

# a version ends when the next one starts; the last one is current
drivers_final = spark.sql("""
SELECT driver_id, driver_name, licence_no, phone, home_hub, vehicle_id,
       employment_type, joined_on, effective_from,
       lead(effective_from) OVER (PARTITION BY driver_id ORDER BY effective_from) AS effective_to,
       lead(effective_from) OVER (PARTITION BY driver_id ORDER BY effective_from) IS NULL AS is_current
FROM driver_versions
""")
drivers_final.write.mode("overwrite").saveAsTable(f"{catalog}.gold.drivers")

print("dimension totals:")
spark.sql(f"""
SELECT COUNT(*) AS total_rows,
       COUNT(DISTINCT driver_id) AS drivers,
       SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows
FROM {catalog}.gold.drivers""").show()

print("versions of the drivers that changed:")
spark.sql(f"""
SELECT driver_id, home_hub, vehicle_id, employment_type,
       effective_from, effective_to, is_current
FROM {catalog}.gold.drivers
WHERE driver_id IN (SELECT driver_id FROM {catalog}.gold.drivers
                    GROUP BY driver_id HAVING COUNT(*) > 1)
ORDER BY driver_id, effective_from""").show(20, truncate=False)

# COMMAND ----------

# DBTITLE 1,Step 5 - logs
# MAGIC %md
# MAGIC ### Step 5 — the logs

# COMMAND ----------

# DBTITLE 1,Step 5 - write logs
# the change log: every processed line with outcome + reason
spark.createDataFrame(change_log,
    "source_file string, application string, driver_id string, "
    "effective_date date, outcome string, reason string") \
   .write.mode("overwrite").saveAsTable(f"{catalog}.operation.driver_change_log")

# the run log: one row per change-file application
runs_out = [(r["source_file"], r["application"], r["rows"], r["duplicates"],
             r["drivers_added"], r["versions_created"], r["phone_updates"],
             r["no_effect"], r["rejected"], r["versions_before"], r["versions_after"])
            for r in run_log]
spark.createDataFrame(runs_out,
    "source_file string, application string, rows int, duplicates int, drivers_added int, "
    "versions_created int, phone_updates int, no_effect int, rejected int, "
    "versions_before int, versions_after int") \
   .write.mode("overwrite").saveAsTable(f"{catalog}.operation.driver_change_runs")

print("run log:")
spark.sql(f"""
SELECT source_file, application, rows, duplicates, drivers_added,
       versions_created, phone_updates, no_effect, rejected,
       versions_before, versions_after
FROM {catalog}.operation.driver_change_runs
ORDER BY source_file, application""").show(truncate=False)

print("rejected and no-effect changes, with their reasons:")
spark.sql(f"""
SELECT source_file, driver_id, effective_date, outcome, reason
FROM {catalog}.operation.driver_change_log
WHERE outcome IN ('REJECTED', 'NO_EFFECT', 'DUPLICATE')
  AND application = 'first run'
ORDER BY source_file, driver_id""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Step 6 - event linkage
# MAGIC %md
# MAGIC ### Step 6 — link events to driver versions
# MAGIC
# MAGIC Every event in `silver.tracking_events` that carries a driver is linked to the **version valid at the event time** (`event_time >= effective_from` and before `effective_to`). The view `gold.event_driver_versions` keeps this link.

# COMMAND ----------

# DBTITLE 1,Step 6 - link events to versions
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.gold.event_driver_versions AS
SELECT e.event_id, e.driver_id, e.event_type, e.event_time,
       d.driver_name, d.home_hub, d.vehicle_id, d.employment_type,
       d.effective_from, d.effective_to
FROM {catalog}.silver.tracking_events e
LEFT JOIN {catalog}.gold.drivers d
       ON e.driver_id = d.driver_id
      AND e.event_time >= d.effective_from
      AND (e.event_time <  d.effective_to OR d.effective_to IS NULL)
WHERE e.driver_id IS NOT NULL
""")

# proof: every driver-carrying event linked to exactly one version
spark.sql(f"""
SELECT COUNT(*) AS driver_events,
       COUNT(home_hub) AS linked_to_a_version,
       COUNT(*) - COUNT(home_hub) AS unlinked
FROM {catalog}.gold.event_driver_versions""").show()

# COMMAND ----------

# DBTITLE 1,Step 7 - hub credit
# MAGIC %md
# MAGIC ### Step 7 — deliveries credited to each hub
# MAGIC
# MAGIC For every driver who **changed hub** (more than one distinct home hub across versions), count the `DELIVERED` events credited to each hub: a delivery is credited to the driver's **home hub at the time of the delivery**, taken from the linked version. The view is `gold.driver_hub_credit`.

# COMMAND ----------

# DBTITLE 1,Step 7 - hub credit report
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.gold.driver_hub_credit AS
WITH hub_changers AS (
    SELECT driver_id
    FROM {catalog}.gold.drivers
    GROUP BY driver_id
    HAVING COUNT(DISTINCT home_hub) > 1
)
SELECT l.driver_id, d.driver_name, l.home_hub, COUNT(*) AS deliveries
FROM {catalog}.gold.event_driver_versions l
JOIN hub_changers c USING (driver_id)
JOIN {catalog}.gold.drivers d
     ON d.driver_id = l.driver_id AND d.effective_from = l.effective_from
WHERE l.event_type = 'DELIVERED'
GROUP BY l.driver_id, d.driver_name, l.home_hub
ORDER BY l.driver_id, l.home_hub
""")

spark.sql(f"SELECT * FROM {catalog}.gold.driver_hub_credit").show(20, truncate=False)

# COMMAND ----------

# DBTITLE 1,Step 8 - results
# MAGIC %md
# MAGIC ### Step 8 — results at a glance
# MAGIC
# MAGIC The three things the task asks to show: dimension total and current rows, the run log per change file (and for the repeated run), and the deliveries credited to each hub for every driver who changed hub.

# COMMAND ----------

# DBTITLE 1,Step 8 - summary
print("=== driver dimension: total and current rows ===")
spark.sql(f"""
SELECT COUNT(*) AS total_rows,
       SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows
FROM {catalog}.gold.drivers""").show()

print("=== run log per change file (incl. the repeated run) ===")
spark.sql(f"""
SELECT source_file, application, rows, duplicates, drivers_added,
       versions_created, phone_updates, no_effect, rejected,
       versions_before, versions_after
FROM {catalog}.operation.driver_change_runs
ORDER BY source_file, application""").show(truncate=False)

print("=== deliveries credited to each hub (drivers who changed hub) ===")
spark.sql(f"SELECT * FROM {catalog}.gold.driver_hub_credit").show(20, truncate=False)
