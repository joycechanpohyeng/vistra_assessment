from pyspark.sql import functions as F, Window
from pyspark.sql.types import StringType
from src.mapping import MappingList



def transform_mapping(mapping):
    return F.create_map(*[F.lit(x) for pair in mapping.items() for x in pair])

def data_standardize(df):
    """ 1. Trim source strings 
        2. Map source fields to the target naming convention."""
        
    for name, dtype in df.dtypes: #[("EntityID", "string"), ("EntityName", "string")...]:
        if dtype == "string":
            df = df.withColumn(name, F.when((F.trim(F.col(name)) == ""),None)\
                    .otherwise(F.trim(F.col(name))))
    
    df = (df
        .withColumn("source_entity_id", F.col("EntityID"))
        .withColumn("entity_name", F.initcap(F.col("EntityName")))

        .withColumn("entity_type", transform_mapping(MappingList.ENTITY_TYPE_MAP)[F.upper(F.col("EntityType"))])

        .withColumn("registration_number", F.regexp_replace(F.upper(F.col("RegistrationNumber")), r"\s+", ""))

        .withColumn("incorporation_date", convert_date("IncorporationDate"))

        .withColumn("country_code",
            F.coalesce(
                transform_mapping(MappingList.COUNTRY_CODES_MAPPING)[F.upper(F.col("CountryCode"))],
                transform_mapping(MappingList.COUNTRY_CODES_MAPPING)[F.upper(F.col("Country"))]
            ))
        .withColumn("country_new", F.coalesce(transform_mapping(MappingList.COUNTRY_NAME)[F.upper(F.col("Country"))], F.col("Country")))
        .withColumn("state_code", F.upper(F.col("StateCode")))

        .withColumn("status",
            transform_mapping(MappingList.STATUS_MAP)[F.upper(F.col("Status"))])

        .withColumn("industry", F.initcap(F.col("Industry")))
        .withColumn("contact_email", F.lower(F.col("ContactEmail")))
        .withColumn("last_update", convert_date("LastUpdate"))
    )

    return df

def convert_date(col_name):
    raw = F.trim(F.col(col_name).cast("string"))

    return F.coalesce(
        F.try_to_timestamp(raw, F.lit("M/d/yy")).cast("date"),
        F.try_to_timestamp(raw, F.lit("M/d/yyyy")).cast("date"),
        F.try_to_timestamp(raw, F.lit("MM/dd/yyyy")).cast("date"),
        F.try_to_timestamp(raw, F.lit("yyyy-MM-dd")).cast("date"),
        F.try_to_timestamp(raw, F.lit("yyyy/MM/dd")).cast("date"),
        F.try_to_timestamp(raw, F.lit("M-d-yy")).cast("date"),
        F.try_to_timestamp(raw, F.lit("M-d-yyyy")).cast("date"),
        F.try_to_timestamp(raw, F.lit("d-M-yyyy")).cast("date")
    ) #yyyy-mm-dd

def deduplicate(df):
    """ assume each registration_number should be unique, 
        if not, then we will keep the latest last_update record, 
        and if last_update is null, then we will keep the lowest source entity_id record """
    
    keyed = df.filter(F.col("registration_number").isNotNull())
    no_key = df.filter(F.col("registration_number").isNull())
    
    df_registration = keyed.groupBy("registration_number").agg(
        F.count("*").alias("registration_count"),
        F.countDistinct("incorporation_date").alias("_date_count"))
    
    # reject records with duplicate registration_number and conflicting incorporation_date count more than 1
    reject_records = keyed.join(df_registration, "registration_number") \
                                .withColumn("reject_reason", 
                                            F.when((F.col("registration_count") > 1) & (F.col("_date_count") > 1),
                                            F.lit("duplicate_registration_conflicting_incorporation_date"))
                                )\
                                .filter(F.col("reject_reason").isNotNull())
    
    # full columns with registration_count, _date_count
    accept_records = keyed.join(df_registration.filter(F.col("_date_count") <= 1).select("registration_number"), "registration_number")
    
    # partition registration_number with order by last update desc, null date will row last, then order by source_entity_id asc
    w = Window.partitionBy("registration_number").orderBy(
        F.col("last_update").desc_nulls_last(),
        F.col("source_entity_id").asc()
    )
    
    accept_records = accept_records.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
    
    null_registration = no_key.groupBy("entity_name", "incorporation_date", "country_code").count()
    null_registration = no_key.join(null_registration, ["entity_name", "incorporation_date", "country_code"], "left")
    w2 = Window.partitionBy("entity_name", "incorporation_date", "country_code").orderBy(F.col("source_entity_id").asc())
    
    # full columns with and drop count, _rn
    null_registration = null_registration.withColumn("_rn", F.row_number().over(w2)).filter(F.col("_rn") == 1).drop("_rn", "count")
    
    kept = accept_records.unionByName(null_registration, allowMissingColumns=True) 
    deduplication_count = df.count() - kept.count() - reject_records.count()
    return kept, reject_records.drop("registration_count", "_date_count"), deduplication_count

def validate(df):
    
    # accept email format, eg null, username@domain.extension
    verify_email = F.col("contact_email").isNull() | ~F.col("contact_email").rlike(r"^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$")
    
    
    # in future, we can leverage dbt test to validate the data quality
    checks_list = [
      (F.col("entity_name").isNull(),                                                   "missing_entity_name"),
      (F.length("entity_name") > 150,                                                   "entity_name_exceeds_150"),
      (F.col("entity_type").isNull(),                                                   "invalid_or_missing_entity_type"),
      (F.length("registration_number") > 50,                                            "registration_number_exceeds_50"),
      (F.col("incorporation_date").isNull(),                                            "missing_or_invalid_incorporation_date"),
      (F.col("country_code").isNull() | (F.length("country_code") > 3),                 "missing_or_invalid_country_code"),
      (F.col("status").isNull(),                                                        "missing_or_invalid_status"),
      (~verify_email,                                                                   "invalid_contact_email"),
      (F.length("contact_email") > 100,                                                 "contact_email_exceeds_100"),
      (F.col("last_update").isNull(),                                                   "missing_or_invalid_last_update")]
    
    reason = F.concat_ws(";", *[F.when(cond, F.lit(warning_msg)) for cond, warning_msg in checks_list])
    df_msg_tagging = df.withColumn("reject_reason", F.when(reason != "", reason))
    return df_msg_tagging.filter(F.col("reject_reason").isNull()).drop("reject_reason"), df_msg_tagging.filter(F.col("reject_reason").isNotNull())
