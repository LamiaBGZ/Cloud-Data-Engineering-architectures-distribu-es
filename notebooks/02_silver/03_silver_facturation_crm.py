# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver — Lot 3 : Référentiels Clients/Sites/Compteurs, Tarifs, Facturation, Paiements & CRM
# MAGIC **Propriétaire :** Arthur  
# MAGIC **Sources :** `workspace.bronze.{customers, sites, meters, tariffs, factures, paiements, crm_tickets}`  
# MAGIC **Cibles :**
# MAGIC - `workspace.silver.customers`
# MAGIC - `workspace.silver.sites`
# MAGIC - `workspace.silver.meters`
# MAGIC - `workspace.silver.tariffs`
# MAGIC - `workspace.silver.factures` (+ `quarantine_factures_rejets` si rejets)
# MAGIC - `workspace.silver.paiements` (+ `quarantine_paiements_orphelins` / `quarantine_paiements_rejets`)
# MAGIC - `workspace.silver.crm_tickets` (+ `quarantine_crm_tickets_rejets` si rejets)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")

def parse_date_multi(col_expr):
    c = F.trim(col_expr)
    return F.coalesce(
        F.try_to_date(c, F.lit("yyyy-MM-dd")),
        F.try_to_date(c, F.lit("dd/MM/yyyy")),
        F.try_to_date(F.substring(c, 1, 10), F.lit("yyyy-MM-dd")),
        F.try_to_date(F.substring(c, 1, 10), F.lit("dd/MM/yyyy"))
    )

def parse_ts_multi(col_expr):
    c = F.trim(col_expr)
    return F.coalesce(
        F.try_to_timestamp(c),
        F.try_to_timestamp(c, F.lit("dd/MM/yyyy HH:mm:ss")),
        F.try_to_timestamp(c, F.lit("dd/MM/yyyy HH:mm")),
        F.try_to_timestamp(c, F.lit("dd/MM/yyyy"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Référentiels Clients (`customers`), Sites (`sites`), Compteurs (`meters`) et Tarifs (`tariffs`)

# COMMAND ----------

# 1.1 Customers
df_customers_raw = spark.table("workspace.bronze.customers")
w_cust = Window.partitionBy("customer_id").orderBy(F.col("snapshot_date").desc(), F.col("ingestion_timestamp").desc())

df_customers_silver = (
    df_customers_raw
    .filter(F.col("customer_id").isNotNull())
    .withColumn("rn", F.row_number().over(w_cust))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .select(
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.upper(F.trim(F.col("customer_type"))).alias("customer_type"),
        F.initcap(F.trim(F.col("first_name"))).alias("first_name"),
        F.upper(F.trim(F.col("last_name"))).alias("last_name"),
        F.trim(F.col("company_name")).alias("company_name"),
        F.lower(F.trim(F.col("email"))).alias("email"),
        F.regexp_replace(F.trim(F.col("phone")), r"\s+", "").alias("phone"),
        parse_date_multi(F.col("birth_date")).alias("birth_date"),
        F.upper(F.regexp_replace(F.trim(F.col("iban")), r"\s+", "")).alias("iban"),
        parse_ts_multi(F.col("created_at")).alias("created_at"),
        parse_ts_multi(F.col("updated_at")).alias("updated_at"),
        F.upper(F.trim(F.col("status"))).alias("status"),
        "snapshot_date",
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# 1.2 Sites (padding code postal 5 chiffres pour départements 01-09)
df_sites_raw = spark.table("workspace.bronze.sites")
w_site = Window.partitionBy("site_id").orderBy(F.col("snapshot_date").desc(), F.col("ingestion_timestamp").desc())

df_sites_silver = (
    df_sites_raw
    .filter(F.col("site_id").isNotNull())
    .withColumn("rn", F.row_number().over(w_site))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("cp_clean", F.regexp_replace(F.trim(F.col("postal_code")), r"\s+", ""))
    .select(
        F.trim(F.col("site_id")).alias("site_id"),
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.trim(F.col("address")).alias("address"),
        F.when(F.col("cp_clean").rlike(r"^\d{1,5}$"), F.lpad(F.col("cp_clean"), 5, "0"))
         .otherwise(F.col("cp_clean")).alias("postal_code"),
        F.substring(
            F.when(F.col("cp_clean").rlike(r"^\d{1,5}$"), F.lpad(F.col("cp_clean"), 5, "0"))
             .otherwise(F.col("cp_clean")), 1, 2
        ).alias("departement_code"),
        F.upper(F.trim(F.col("city"))).alias("city"),
        F.trim(F.col("region_label")).alias("region_label"),
        F.upper(F.trim(F.col("housing_type"))).alias("housing_type"),
        F.col("surface_m2").cast("double").alias("surface_m2"),
        F.upper(F.trim(F.col("heating_type"))).alias("heating_type"),
        "snapshot_date",
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# 1.3 Meters (harmonisation PRM sur 14 chiffres identique à silver.telemetrie)
df_meters_raw = spark.table("workspace.bronze.meters")
w_meter = Window.partitionBy("meter_id_norm").orderBy(F.col("snapshot_date").desc(), F.col("ingestion_timestamp").desc())

df_meters_silver = (
    df_meters_raw
    .filter(F.col("meter_id").isNotNull())
    .withColumn("meter_id_raw", F.trim(F.col("meter_id")))
    .withColumn(
        "meter_id_norm",
        F.when(F.col("meter_id_raw").rlike(r"^\d{1,13}$"), F.lpad(F.col("meter_id_raw"), 14, "0"))
         .otherwise(F.col("meter_id_raw"))
    )
    .withColumn("rn", F.row_number().over(w_meter))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .select(
        F.col("meter_id_norm").alias("meter_id"),
        F.col("meter_id_raw"),
        F.trim(F.col("site_id")).alias("site_id"),
        F.trim(F.col("model")).alias("model"),
        F.trim(F.col("firmware_version")).alias("firmware_version"),
        parse_date_multi(F.col("install_date")).alias("install_date"),
        parse_date_multi(F.col("removal_date")).alias("removal_date"),
        F.upper(F.trim(F.col("status"))).alias("status"),
        "snapshot_date",
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# 1.4 Tariffs
df_tariffs_raw = spark.table("workspace.bronze.tariffs")
w_tariff = Window.partitionBy("tariff_code", "tariff_option", "valid_from").orderBy(
    F.col("snapshot_date").desc(), F.col("ingestion_timestamp").desc()
)

df_tariffs_silver = (
    df_tariffs_raw
    .filter(F.col("tariff_code").isNotNull())
    .withColumn("rn", F.row_number().over(w_tariff))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .select(
        F.upper(F.trim(F.col("tariff_code"))).alias("tariff_code"),
        F.upper(F.trim(F.col("tariff_option"))).alias("tariff_option"),
        F.trim(F.col("label")).alias("label"),
        F.regexp_replace(F.trim(F.col("price_base")), ",", ".").cast("double").alias("price_base"),
        F.regexp_replace(F.trim(F.col("price_hp")), ",", ".").cast("double").alias("price_hp"),
        F.regexp_replace(F.trim(F.col("price_hc")), ",", ".").cast("double").alias("price_hc"),
        F.regexp_replace(F.trim(F.col("price_kva_month")), ",", ".").cast("double").alias("price_kva_month"),
        parse_date_multi(F.col("valid_from")).alias("valid_from"),
        parse_date_multi(F.col("valid_to")).alias("valid_to"),
        "snapshot_date",
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Facturation (`factures`)

# COMMAND ----------

df_factures_raw = spark.table("workspace.bronze.factures")

df_factures_rejets = (
    df_factures_raw
    .filter((F.col("parse_status") != "OK") | F.col("invoice_id").isNull())
    .withColumn("quarantine_reason", F.coalesce(F.col("parse_error"), F.lit("INVOICE_ID_MANQUANT")))
    .withColumn("silver_processed_at", F.current_timestamp())
)

w_fac = Window.partitionBy("invoice_id").orderBy(F.col("ingestion_timestamp").desc(), F.col("source_row").desc())

df_factures_silver = (
    df_factures_raw
    .filter((F.col("parse_status") == "OK") & F.col("invoice_id").isNotNull())
    .withColumn("rn", F.row_number().over(w_fac))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .select(
        F.upper(F.trim(F.col("invoice_id"))).alias("invoice_id"),
        F.trim(F.col("contract_id")).alias("contract_id"),
        F.trim(F.col("customer")).alias("customer_id"),
        F.trim(F.col("period")).alias("period"),
        F.upper(F.trim(F.col("tariff_option"))).alias("tariff_option"),
        F.col("lines").alias("lines_json"),
        F.regexp_replace(F.trim(F.col("total_ht")), ",", ".").cast("double").alias("total_ht"),
        F.regexp_replace(F.trim(F.col("vat")), ",", ".").cast("double").alias("vat"),
        F.regexp_replace(F.trim(F.col("total_ttc")), ",", ".").cast("double").alias("total_ttc"),
        F.upper(F.trim(F.col("currency"))).alias("currency"),
        parse_date_multi(F.col("issued_at")).alias("issued_at"),
        parse_date_multi(F.col("due_date")).alias("due_date"),
        "source_file",
        "source_row",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Paiements bancaires & Rapprochement formel (Anomalie Q-08)

# COMMAND ----------

df_paiements_raw = spark.table("workspace.bronze.paiements")

# 3.1 Rejets techniques éventuels au parsing CSV
df_paiements_rejets = (
    df_paiements_raw
    .filter((F.col("parse_status") != "OK") | F.col("reference").isNull())
    .withColumn("quarantine_reason", F.coalesce(F.col("parse_error"), F.lit("REFERENCE_PAIEMENT_MANQUANTE")))
    .withColumn("silver_processed_at", F.current_timestamp())
)

# 3.2 Nettoyage, typage montant (virgule -> point) et extraction preuve formelle FAC-YYYY-NNNNNN
w_pay = Window.partitionBy("reference").orderBy(F.col("ingestion_timestamp").desc(), F.col("source_row").desc())

df_pay_clean = (
    df_paiements_raw
    .filter((F.col("parse_status") == "OK") & F.col("reference").isNotNull())
    .withColumn("rn", F.row_number().over(w_pay))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("facture_col_clean", F.upper(F.trim(F.col("facture"))))
    .withColumn("facture_from_libelle", F.regexp_extract(F.upper(F.col("libelle")), r"(FAC-\d{4}-\d{6})", 1))
    .withColumn("client_from_libelle", F.regexp_extract(F.upper(F.col("libelle")), r"CLIENT\s+([A-Z0-9-]+)", 1))
    .withColumn(
        "invoice_id_candidate",
        F.when(F.col("facture_col_clean").isNotNull() & (F.col("facture_col_clean") != ""), F.col("facture_col_clean"))
         .when(F.col("facture_from_libelle") != "", F.col("facture_from_libelle"))
         .otherwise(F.lit(None).cast("string"))
    )
    .withColumn(
        "invoice_match_source",
        F.when(F.col("facture_col_clean").isNotNull() & (F.col("facture_col_clean") != ""), F.lit("DIRECT"))
         .when(F.col("facture_from_libelle") != "", F.lit("EXTRACTED_LIBELLE"))
         .otherwise(F.lit("UNMATCHED"))
    )
)

# 3.3 Vérification d'intégrité référentielle contre workspace.silver.factures
df_ref_factures = df_factures_silver.select(
    F.col("invoice_id").alias("ref_invoice_id"),
    F.col("customer_id").alias("ref_customer_id"),
    F.col("total_ttc").alias("ref_total_ttc")
)

df_pay_joined = (
    df_pay_clean
    .join(df_ref_factures, df_pay_clean["invoice_id_candidate"] == df_ref_factures["ref_invoice_id"], "left")
    .select(
        F.upper(F.trim(F.col("reference"))).alias("payment_reference"),
        F.col("ref_invoice_id").alias("invoice_id"),
        F.col("invoice_id_candidate"),
        F.col("invoice_match_source"),
        F.col("ref_customer_id").alias("customer_id"),
        parse_date_multi(F.col("date_operation")).alias("operation_date"),
        F.regexp_replace(F.trim(F.col("montant")), ",", ".").cast("double").alias("amount"),
        F.col("ref_total_ttc").alias("invoice_total_ttc"),
        F.upper(F.trim(F.col("moyen"))).alias("payment_method"),
        F.upper(F.trim(F.col("statut"))).alias("payment_status"),
        F.trim(F.col("libelle")).alias("label"),
        "source_file",
        "source_row",
        "ingestion_timestamp"
    )
    .withColumn(
        "is_amount_exact_match",
        F.col("invoice_id").isNotNull() & (F.abs(F.col("amount") - F.col("invoice_total_ttc")) < 0.01)
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# Conservation de tous les paiements rapprochés à une facture valide dans silver.paiements
# et isolation des éventuels orphelins / factures introuvables en quarantaine métier
df_paiements_silver = df_pay_joined.filter(F.col("invoice_id").isNotNull())

df_paiements_orphelins = (
    df_pay_joined
    .filter(F.col("invoice_id").isNull())
    .withColumn(
        "quarantine_reason",
        F.when(F.col("invoice_id_candidate").isNull(), F.lit("FACTURE_ABSENTE_COLONNE_ET_LIBELLE"))
         .otherwise(F.lit("FACTURE_INTROUVABLE_DANS_REFERENTIEL"))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tickets Support CRM (`crm_tickets`)

# COMMAND ----------

df_crm_raw = spark.table("workspace.bronze.crm_tickets")

df_crm_rejets = (
    df_crm_raw
    .filter(F.col("parse_status") != "OK")
    .withColumn("quarantine_reason", F.coalesce(F.col("parse_error"), F.lit("XML_INVALIDE")))
    .withColumn("silver_processed_at", F.current_timestamp())
)

df_crm_silver = (
    df_crm_raw
    .filter(F.col("parse_status") == "OK")
    .withColumn(
        "customer_id",
        F.coalesce(
            F.nullif(F.trim(F.col("customerRef")), F.lit("")),
            F.nullif(F.trim(F.col("customer")), F.lit(""))
        )
    )
    .select(
        F.sha2(
            F.concat_ws("||",
                F.coalesce(F.col("customer_id"), F.lit("")),
                F.coalesce(F.col("createdAt"), F.lit("")),
                F.coalesce(F.col("subject"), F.lit("")),
                F.col("source_row").cast("string")
            ), 256
        ).alias("ticket_surrogate_id"),
        F.col("customer_id"),
        parse_ts_multi(F.col("createdAt")).alias("created_at"),
        F.upper(F.trim(F.col("category"))).alias("category"),
        F.upper(F.trim(F.col("channel"))).alias("channel"),
        F.trim(F.col("subject")).alias("subject"),
        F.trim(F.col("body")).alias("body"),
        F.col("events").alias("events_xml"),
        "source_file",
        "source_row",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Écriture idempotente des tables Silver & Quarantaines

# COMMAND ----------

tables_to_write = [
    (df_customers_silver, "workspace.silver.customers"),
    (df_sites_silver, "workspace.silver.sites"),
    (df_meters_silver, "workspace.silver.meters"),
    (df_tariffs_silver, "workspace.silver.tariffs"),
    (df_factures_silver, "workspace.silver.factures"),
    (df_paiements_silver, "workspace.silver.paiements"),
    (df_crm_silver, "workspace.silver.crm_tickets"),
]

for df_out, table_name in tables_to_write:
    (
        df_out.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

if df_factures_rejets.count() > 0:
    df_factures_rejets.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.quarantine_factures_rejets")

if df_paiements_rejets.count() > 0:
    df_paiements_rejets.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.quarantine_paiements_rejets")

if df_paiements_orphelins.count() > 0:
    df_paiements_orphelins.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.quarantine_paiements_orphelins")

if df_crm_rejets.count() > 0:
    df_crm_rejets.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.quarantine_crm_tickets_rejets")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Contrôles qualité bloquants (Lot 3)

# COMMAND ----------

nb_cust = spark.table("workspace.silver.customers").count()
nb_sites = spark.table("workspace.silver.sites").count()
nb_meters = spark.table("workspace.silver.meters").count()
nb_meters_prm14 = spark.table("workspace.silver.meters").filter(F.col("meter_id").rlike(r"^\d{14}$")).count()
nb_tariffs = spark.table("workspace.silver.tariffs").count()
nb_factures = spark.table("workspace.silver.factures").count()
nb_crm = spark.table("workspace.silver.crm_tickets").count()

df_pay_check = spark.table("workspace.silver.paiements")
nb_pay_total_silver = df_pay_check.count()
nb_pay_direct = df_pay_check.filter(F.col("invoice_match_source") == "DIRECT").count()
nb_pay_libelle = df_pay_check.filter(F.col("invoice_match_source") == "EXTRACTED_LIBELLE").count()
nb_pay_orphelins = df_paiements_orphelins.count()
nb_pay_rejets = df_paiements_rejets.count()

print("=== BILAN CONTRÔLES SILVER LOT 3 (FACTURATION, PAIEMENTS & CRM) ===")
print(f"Clients Silver                     : {nb_cust}")
print(f"Sites Silver                       : {nb_sites}")
print(f"Compteurs Silver (PRM 14 chiffres) : {nb_meters} (valides 14 chiffres : {nb_meters_prm14})")
print(f"Grilles tarifaires Silver          : {nb_tariffs}")
print(f"Factures Silver                    : {nb_factures} (rejets : {df_factures_rejets.count()})")
print(f"Tickets CRM Silver                 : {nb_crm} (rejets : {df_crm_rejets.count()})")
print("--- Rapprochement Paiements (Anomalie Q-08) ---")
print(f"Paiements Silver rapprochés        : {nb_pay_total_silver}")
print(f"  - Dont lien direct colonne       : {nb_pay_direct}")
print(f"  - Dont extraits du libellé       : {nb_pay_libelle}")
print(f"Paiements orphelins (quarantaine)  : {nb_pay_orphelins}")
print(f"Rejets techniques paiements        : {nb_pay_rejets}")
print(f"Conservation paiements             : {nb_pay_total_silver + nb_pay_orphelins + nb_pay_rejets} (attendu : 1 850)")

assert nb_meters == nb_meters_prm14, "Erreur : tous les compteurs meters ne sont pas sur 14 chiffres !"
assert (nb_pay_total_silver + nb_pay_orphelins + nb_pay_rejets) == 1850, "Erreur : conservation des 1 850 paiements non respectée !"
assert nb_pay_libelle > 0, "Erreur : aucun paiement rapproché via le libellé !"

print("VALIDATION SILVER LOT 3 OK - Référentiels, factures, rapprochement paiements et CRM prêts.")
