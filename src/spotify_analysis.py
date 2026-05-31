# -*- coding: utf-8 -*-
import os, glob, shutil, argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, BooleanType, DoubleType
)
# ---------------------------------------------------------------------------
# Spark & IO pomoćne
# ---------------------------------------------------------------------------
def build_spark():
    return (
        SparkSession.builder
        .appName("SpotifySparkAnalytics")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )

def write_single_json(df, out_path):
    tmp = out_path + ".__tmp"
    df.coalesce(1).write.mode("overwrite").json(tmp)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    parts = glob.glob(os.path.join(tmp, "part-*.json"))
    if parts:
        if os.path.exists(out_path):
            os.remove(out_path)
        shutil.move(parts[0], out_path)
    else:
        with open(out_path, "w", encoding="utf-8") as f:
            f.write("")
    shutil.rmtree(tmp, ignore_errors=True)
# ---------------------------------------------------------------------------
# Čišćenje stringova
# ---------------------------------------------------------------------------
def sanitize_col(c):
    c = F.trim(c)
    c = F.regexp_replace(c, r'["""`´]+', '')
    c = F.regexp_replace(c, r';{2,}', ';')
    c = F.regexp_replace(c, r'(^;|;$)', '')
    c = F.regexp_replace(c, r'(;+\s*)+$', '')
    c = F.regexp_replace(c, r'\s{2,}', ' ')
    return c
# ---------------------------------------------------------------------------
# Učitavanje i validacija
# ---------------------------------------------------------------------------
def read_csv_exact_schema(spark, csv_path):
    schema = StructType([
        StructField("junk",             StringType(),  True),
        StructField("track_id",         StringType(),  True),
        StructField("artists",          StringType(),  True),
        StructField("album_name",       StringType(),  True),
        StructField("track_name",       StringType(),  True),
        StructField("popularity",       IntegerType(), True),
        StructField("duration_ms",      IntegerType(), True),
        StructField("explicit",         BooleanType(), True),
        StructField("danceability",     DoubleType(),  True),
        StructField("energy",           DoubleType(),  True),
        StructField("key",              IntegerType(), True),
        StructField("loudness",         DoubleType(),  True),
        StructField("mode",             IntegerType(), True),
        StructField("speechiness",      DoubleType(),  True),
        StructField("acousticness",     DoubleType(),  True),
        StructField("instrumentalness", DoubleType(),  True),
        StructField("liveness",         DoubleType(),  True),
        StructField("valence",          DoubleType(),  True),
        StructField("tempo",            DoubleType(),  True),
        StructField("time_signature",   IntegerType(), True),
        StructField("track_genre",      StringType(),  True),
    ])
    df = (
        spark.read
        .option("header", True)
        .option("encoding", "UTF-8")
        .schema(schema)
        .csv(csv_path)
    )
    if "junk" in df.columns:
        df = df.drop("junk")
    return df

def canon_artists(df):
    cleaned = (
        df.withColumn("artists_arr_raw", F.split(F.col("artists"), ";"))
          .withColumn("artists_arr_trim", F.expr("transform(artists_arr_raw, x -> trim(x))"))
          .withColumn("artists_arr_clean", F.expr("transform(artists_arr_trim, x -> regexp_replace(x, '[\"""`´]+', ''))"))
          .withColumn("artists_arr_nz", F.expr("filter(artists_arr_clean, x -> x <> '' AND x IS NOT NULL)"))
          .withColumn("artists_arr", F.array_sort(F.array_distinct(F.col("artists_arr_nz"))))
          .drop("artists_arr_raw", "artists_arr_trim", "artists_arr_clean", "artists_arr_nz")
    )
    return cleaned.withColumn("artists_str", F.array_join(F.col("artists_arr"), ";"))

def basic_clean(df):
    base = df.dropDuplicates(["track_id"]).dropna(how="any")
    base = canon_artists(base)

    # Čišćenje tekstualnih polja
    base = base.withColumn("track_genre", sanitize_col(F.col("track_genre")))
    base = base.withColumn("album_name",  sanitize_col(F.col("album_name")))
    base = base.withColumn("track_name",  sanitize_col(F.col("track_name")))
    base = base.withColumn("artists_str", sanitize_col(F.col("artists_str")))

    base = base.filter(F.col("track_genre").isNotNull() & (F.col("track_genre") != ""))

    return base

# ---------------------------------------------------------------------------
# Šema podataka i distribucije
# ---------------------------------------------------------------------------

def data_distributions(df, out_dir):
    # Šema kolona i tipova
    shema = df.sparkSession.createDataFrame(df.dtypes, ["kolona", "tip"])
    write_single_json(shema, os.path.join(out_dir, "00_shema_podataka.json"))

    # Numeričke kolone
    num_cols = [
        "popularity","duration_ms","danceability","energy","loudness",
        "speechiness","acousticness","instrumentalness","liveness","valence",
        "tempo","time_signature"
    ]
    rows = []
    for c in num_cols:
        agg = df.select(
            F.min(c).alias("min"),
            F.max(c).alias("max"),
            F.mean(c).alias("srednja"),
            F.stddev(c).alias("stddev")
        ).collect()[0]
        rows.append((
            c,
            float(agg["min"]) if agg["min"] is not None else None,
            float(agg["max"]) if agg["max"] is not None else None,
            float(agg["srednja"]) if agg["srednja"] is not None else None,
            float(agg["stddev"]) if agg["stddev"] is not None else None,
        ))
    num_df = df.sparkSession.createDataFrame(rows, ["kolona","min","max","srednja","stddev"])
    write_single_json(num_df, os.path.join(out_dir, "01_distribucija_numericke.json"))

    # Kategorijske kolone
    cat_cols = ["artists_str","album_name","track_name","track_genre","explicit","mode","key","time_signature"]
    rows_c = []
    for c in cat_cols:
        val = df.select(F.countDistinct(F.col(c)).alias("razlicitih")).collect()[0]["razlicitih"]
        rows_c.append((c, int(val)))
    cat_df = df.sparkSession.createDataFrame(rows_c, ["kolona","broj_razlicitih"])
    write_single_json(cat_df, os.path.join(out_dir, "02_distribucija_kategorijske.json"))

# ---------------------------------------------------------------------------
# Top kolaboracije i uticaj na popularnost
# ---------------------------------------------------------------------------

def task_kolaboracije(df, out_dir):
    # Solo prosječna popularnost
    solo = (
        df.withColumn("broj_izvodjaca", F.size("artists_arr"))
          .filter(F.col("broj_izvodjaca") == 1)
          .withColumn("izvodjac", F.element_at("artists_arr", 1))
          .groupBy("izvodjac").agg(F.avg("popularity").alias("solo_prosek"))
    )

    # Kolaboracije (≥2 izvođača)
    df_uniq = df.withColumn("artists_arr", F.array_distinct(F.col("artists_arr")))
    base = df_uniq.withColumn("broj_izvodjaca", F.size("artists_arr")).filter(F.col("broj_izvodjaca") >= 2)

    # Generisanje parova
    left  = base.select("track_id", "popularity", F.posexplode("artists_arr").alias("i", "a1"))
    right = base.select("track_id",                F.posexplode("artists_arr").alias("j", "a2"))
    parovi = (
        left.join(right, "track_id")
            .filter(F.col("j") > F.col("i"))
            .withColumn("a1", F.trim(F.col("a1")))
            .withColumn("a2", F.trim(F.col("a2")))
            .withColumn("par_sortiran", F.array_sort(F.array("a1", "a2")))
            .withColumn("izvodjac1", F.element_at("par_sortiran", 1))
            .withColumn("izvodjac2", F.element_at("par_sortiran", 2))
            .select("track_id", "popularity", "izvodjac1", "izvodjac2")
    )

    stat = (
        parovi.groupBy("izvodjac1", "izvodjac2")
              .agg(F.count("*").alias("broj_zajednickih"),
                   F.avg("popularity").alias("prosecna_popularnost_kolaboracija"))
    )

    # Spajanje sa solo podacima
    joined = (
        stat
        .join(solo.withColumnRenamed("izvodjac","s1").withColumnRenamed("solo_prosek","solo1"),
              F.col("izvodjac1")==F.col("s1"), "left")
        .join(solo.withColumnRenamed("izvodjac","s2").withColumnRenamed("solo_prosek","solo2"),
              F.col("izvodjac2")==F.col("s2"), "left")
        .drop("s1","s2")
    )

    filtrirano = joined.filter(F.col("solo1").isNotNull() | F.col("solo2").isNotNull())

    final = (
        filtrirano
        .withColumn("solo_prosek_manjeg",
                    F.when(F.col("solo1").isNull(), F.col("solo2"))
                     .when(F.col("solo2").isNull(), F.col("solo1"))
                     .otherwise(F.least("solo1","solo2")))
        .withColumn("razlika_vs_solo_manjeg",
                    F.col("prosecna_popularnost_kolaboracija") - F.col("solo_prosek_manjeg"))
        .select("izvodjac1","izvodjac2","broj_zajednickih",
                "prosecna_popularnost_kolaboracija","solo_prosek_manjeg","razlika_vs_solo_manjeg")
        .orderBy(F.desc("broj_zajednickih"), F.desc("prosecna_popularnost_kolaboracija"))
        .limit(10)
    )

    write_single_json(final, os.path.join(out_dir, "01_kolaboracije_top10.json"))

# ---------------------------------------------------------------------------
# Breakthrough pjesme u manje popularnim albumima
# ---------------------------------------------------------------------------

def task_breakthrough(df, out_dir):
    w_album = Window.partitionBy("album_name")
    sa_alb_avg = df.withColumn("prosek_albuma", F.avg("popularity").over(w_album))

    br = sa_alb_avg.filter((F.col("popularity") > 80) & (F.col("prosek_albuma") < 50)) \
                   .select(
                       F.col("album_name").alias("album"),
                       F.col("track_name").alias("pjesma"),
                       F.col("popularity").alias("popularnost"),
                       F.col("energy").alias("energija"),
                       F.col("danceability").alias("plesnost"),
                       F.col("valence").alias("valencija")
                   )

    ost = sa_alb_avg.filter(~((F.col("popularity") > 80) & (F.col("prosek_albuma") < 50)))

    br_avg  = br.agg(F.avg("energija").alias("e_br"), F.avg("plesnost").alias("d_br"), F.avg("valencija").alias("v_br"))
    ost_avg = ost.agg(F.avg("energy").alias("e_o"),   F.avg("danceability").alias("d_o"), F.avg("valence").alias("v_o"))

    delta = (
        br_avg.crossJoin(ost_avg)
              .select(
                  (F.col("e_br")-F.col("e_o")).alias("delta_energija"),
                  (F.col("d_br")-F.col("d_o")).alias("delta_plesnost"),
                  (F.col("v_br")-F.col("v_o")).alias("delta_valencija")
              )
    )

    write_single_json(br,    os.path.join(out_dir, "02_breakthrough_lista.json"))
    write_single_json(delta, os.path.join(out_dir, "02_breakthrough_razlike.json"))

# ---------------------------------------------------------------------------
# Sweet spot tempa za top 5 žanrova
# ---------------------------------------------------------------------------

def task_tempo_sweetspot(df, out_dir):
    top5 = (
        df.groupBy("track_genre").agg(F.avg("popularity").alias("g_avg"))
          .orderBy(F.desc("g_avg")).limit(5).select("track_genre")
    )
    sub = (
        df.join(top5, "track_genre", "inner")
          .withColumn("tempo_opseg",
              F.when(F.col("tempo") < 100, "<100_BPM")
               .when((F.col("tempo") >= 100) & (F.col("tempo") <= 120), "100_120_BPM")
               .otherwise(">120_BPM")
          )
    )
    agg = sub.groupBy("track_genre","tempo_opseg").agg(F.avg("popularity").alias("prosek_popularnosti"))
    pivot = (agg
             .withColumn("zanr", F.col("track_genre"))
             .groupBy("zanr")
             .pivot("tempo_opseg", ["<100_BPM","100_120_BPM",">120_BPM"])
             .agg(F.first("prosek_popularnosti")))
    write_single_json(pivot, os.path.join(out_dir, "03_tempo_sweetspot_pivot.json"))

# ---------------------------------------------------------------------------
# Korelacija eksplicitnosti i popularnosti po žanrovima
# ---------------------------------------------------------------------------

def task_korelacija_eksplicitnost(df, out_dir):
    z = (df.withColumn("eksplicitno_i", F.when(F.col("explicit")==True, 1.0).otherwise(0.0))
           .withColumn("zanr", F.col("track_genre")))

    cnt = z.groupBy("zanr").agg(F.count("*").alias("n"))

    corr = z.groupBy("zanr").agg(
        F.corr("eksplicitno_i","popularity").alias("korelacija_explicit_popularnost")
    ).join(cnt, "zanr", "inner")

    # Filtriraj žanrove sa dovoljno primjera (n >= 30)
    out = (corr
           .filter(F.col("n") >= 30)
           .select("zanr","korelacija_explicit_popularnost")
           .filter(F.col("korelacija_explicit_popularnost").isNotNull()))
    write_single_json(out, os.path.join(out_dir, "04_korelacija_eksplicitnost.json"))

# ---------------------------------------------------------------------------
# Top 10 najdužih plesnih pjesama
# ---------------------------------------------------------------------------

def task_duge_plesne(df, out_dir):
    d = df.filter(F.col("danceability") > 0.8)
    w = Window.orderBy(F.desc("duration_ms"), F.desc("popularity"), F.asc("track_id"))
    top10 = d.withColumn("rk", F.row_number().over(w)).filter(F.col("rk") <= 10)

    gavg = df.groupBy("track_genre").agg(F.avg("popularity").alias("prosek_zanra"))
    out = (
        top10.join(gavg, "track_genre", "left")
             .select(
                 F.col("track_genre").alias("zanr"),
                 F.col("track_name").alias("pjesma"),
                 F.col("artists_str").alias("izvodjaci"),
                 F.col("duration_ms").alias("trajanje_ms"),
                 F.col("popularity").alias("popularnost"),
                 F.col("prosek_zanra")
             )
             .withColumn("razlika_vs_zanr", F.col("popularnost") - F.col("prosek_zanra"))
    )
    write_single_json(out, os.path.join(out_dir, "05_duge_plesne_top10.json"))

# ---------------------------------------------------------------------------
# Valenca: eksplicitne vs neeksplicitne po rasponu popularnosti
# ---------------------------------------------------------------------------

def task_valenca_po_popularnosti(df, out_dir):
    b = (
        df.withColumn("pop_norm", F.col("popularity")/100.0)
          .withColumn("opseg_popularnosti", F.floor(F.col("pop_norm")*10)/10.0)
          .withColumn("eksplicitno", F.when(F.col("explicit")==True, 1).otherwise(0))
    )
    rez = (
        b.groupBy("opseg_popularnosti","eksplicitno")
         .agg(F.avg("valence").alias("prosek_valence"))
         .orderBy("opseg_popularnosti","eksplicitno")
    )
    write_single_json(rez, os.path.join(out_dir, "06_valenca_po_popularnosti.json"))

# ---------------------------------------------------------------------------
# Najdosljedniji izvođači - stabilna popularnost i žanrovska raznolikost
# ---------------------------------------------------------------------------

def task_dosljedni_umjetnici(df, out_dir):
    ex = df.withColumn("izvodjac", F.explode("artists_arr"))
    counts = ex.groupBy("izvodjac").agg(F.count("*").alias("broj_pjesama"))
    valid = counts.filter(F.col("broj_pjesama") >= 30)

    stds = (
        ex.join(valid, "izvodjac", "inner")
          .groupBy("izvodjac")
          .agg(F.stddev("popularity").alias("stddev_popularnosti"),
               F.count("*").alias("broj_pjesama"))
    )
    zanrovi = ex.groupBy("izvodjac").agg(F.countDistinct("track_genre").alias("zanrovska_raznolikost"))

    out = (
        stds.join(zanrovi, "izvodjac", "left")
            .orderBy(F.asc("stddev_popularnosti"))
            .limit(10)
            .select("izvodjac","stddev_popularnosti","broj_pjesama","zanrovska_raznolikost")
    )
    write_single_json(out, os.path.join(out_dir, "07_najdosljedniji_umjetnici.json"))

# ---------------------------------------------------------------------------
# Instrumentalno/akustično vs vokalno - poređenje popularnosti
# ---------------------------------------------------------------------------

def task_instrumentalno_vs_vokalno(df, out_dir):
    inst = df.filter((F.col("acousticness") > 0.8) & (F.col("instrumentalness") > 0.8))
    vok  = df.filter((F.col("acousticness") < 0.5) & (F.col("instrumentalness") < 0.5))

    ist = inst.agg(F.avg("popularity").alias("instrumentalna_prosecna_popularnost"))
    vst = vok.agg(F.avg("popularity").alias("vokalna_prosecna_popularnost"))

    out = (
        ist.crossJoin(vst)
           .withColumn("razlika",
                       F.col("instrumentalna_prosecna_popularnost") - F.col("vokalna_prosecna_popularnost"))
           .select("instrumentalna_prosecna_popularnost","vokalna_prosecna_popularnost","razlika")
    )
    write_single_json(out, os.path.join(out_dir, "08_instrumentalno_vs_vokalno.json"))

# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description="Spotify Spark Analytics - PySpark DataFrame Analysis")
    ap.add_argument("--csv", dest="csv", required=False,
                    default="data/raw/dataset.csv",
                    help="Path to CSV dataset file (default: data/raw/dataset.csv)")
    ap.add_argument("--out", dest="out", required=False,
                    default="output/reports",
                    help="Output directory for JSON reports (default: output/reports)")
    args = ap.parse_args()

    spark = build_spark()

    raw = read_csv_exact_schema(spark, args.csv).persist()
    print(f"[INFO] Rows before cleaning: {raw.count()}")

    df = basic_clean(raw).persist()
    print(f"[INFO] Rows after cleaning: {df.count()}")

    # Data distributions
    data_distributions(df, args.out)

    # Analytical tasks
    task_kolaboracije(df, args.out)
    task_breakthrough(df, args.out)
    task_tempo_sweetspot(df, args.out)
    task_korelacija_eksplicitnost(df, args.out)
    task_duge_plesne(df, args.out)
    task_valenca_po_popularnosti(df, args.out)
    task_dosljedni_umjetnici(df, args.out)
    task_instrumentalno_vs_vokalno(df, args.out)

    spark.stop()
    print("\n[DONE] JSON reports saved to:", args.out)

if __name__ == "__main__":
    main()
