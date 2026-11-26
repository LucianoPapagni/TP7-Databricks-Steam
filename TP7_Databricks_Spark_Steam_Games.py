# Databricks notebook source
# MAGIC %md
# MAGIC # Trabajo Práctico 7: Introducción a Databricks y Procesamiento de Datos con Apache Spark
# MAGIC
# MAGIC **Materia:** Análisis de Datos en la Nube  
# MAGIC **Dataset:** `games.csv` — Catálogo de videojuegos de Steam (`125.855` registros, `~383 MB`)  
# MAGIC **Tecnologías:** Databricks Free / Community Edition · Apache Spark (PySpark + Spark SQL) · Delta Lake · Matplotlib
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Objetivos cumplidos en este notebook
# MAGIC 1. **Configuración del entorno:** Conexión a Databricks, verificación del clúster/Serverless y comandos iniciales en Python y SQL.
# MAGIC 2. **Carga y exploración de datos (Bronze):** Ingesta controlada de `games.csv` corrigiendo un error estructural real en el encabezado, exploración del esquema y consultas iniciales con Spark SQL.
# MAGIC 3. **Transformaciones de datos (Silver):** Limpieza de nulos y duplicados, normalización de columnas, creación de variables calculadas, filtros analíticos, agregaciones y joins simples.
# MAGIC 4. **Almacenamiento con Delta Lake (Silver & Gold):** Persistencia en tablas Delta, relectura, validación automática de integridad, *Time Travel* e inspección de metadatos.
# MAGIC 5. **Visualización y análisis:** Gráficos de líneas y barras sobre los resultados y conclusiones fundamentadas en los datos.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Etapa 1: Configuración del entorno en Databricks
# MAGIC
# MAGIC ### Pasos realizados en la plataforma
# MAGIC 1. Se creó una cuenta gratuita en **[Databricks Free Edition](https://www.databricks.com/learn/free-edition)** (evolución de *Databricks Community Edition*).
# MAGIC 2. Se vinculó este notebook al cómputo disponible (**Serverless Compute** en Free Edition o un clúster *Single Node* con Databricks Runtime 14.3+ / 15.4+).
# MAGIC 3. Se subió el archivo `games.csv` a un **Unity Catalog Volume** en la ruta:
# MAGIC    `/Volumes/workspace/default/tp7_steam/games.csv`
# MAGIC    *(También es compatible con DBFS clásico en `/FileStore/tables/games.csv` cambiando el parámetro `CSV_PATH`).*
# MAGIC 4. A continuación se ejecutan comandos básicos en **Python (`%python`)** y **Spark SQL (`%sql`)** para verificar la sesión de Spark y familiarizarse con la interfaz.

# COMMAND ----------

# ==============================================================================
# Etapa 1.1 — Verificación del entorno de Apache Spark en Python
# Nota: Código 100% compatible con Databricks Serverless y Classic Compute.
# ==============================================================================
import sys
from pyspark.sql import functions as F
from pyspark.sql import types as T

print(f"Versión de Python : {sys.version.split()[0]}")
print(f"Versión de Spark  : {spark.version}")
print(f"Catálogo activo   : {spark.catalog.currentCatalog()}")
print(f"Base de datos     : {spark.catalog.currentDatabase()}")

# Comando simple en Python/PySpark: crear un pequeño DataFrame de prueba
df_test = spark.createDataFrame(
    [("Bronze", "Ingesta cruda CSV"), ("Silver", "Datos limpios en Delta"), ("Gold", "Agregaciones analíticas")],
    ["capa_medallion", "descripcion"]
)
df_test.show(truncate=False)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================================================================
# MAGIC -- Etapa 1.2 — Comando simple en Spark SQL para verificar el entorno
# MAGIC -- ==============================================================================
# MAGIC SELECT
# MAGIC   current_catalog()   AS catalogo_actual,
# MAGIC   current_database()  AS esquema_actual,
# MAGIC   current_timestamp() AS fecha_hora_ejecucion,
# MAGIC   version()           AS version_spark_sql;

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Etapa 2: Carga y exploración de datos (`games.csv`)
# MAGIC
# MAGIC ### Hallazgo importante durante la inspección del archivo CSV
# MAGIC Al revisar el archivo fuente `games.csv`, se detectó una **anomalía estructural en la fila de encabezados**:
# MAGIC - El encabezado declara **39 columnas** porque falta una coma entre `Discount` y `DLC count`, apareciendo pegados como `DiscountDLC count`.
# MAGIC - Sin embargo, **todas las 125.855 filas de datos contienen 40 columnas reales**.
# MAGIC
# MAGIC Si se leyera el CSV con `header=True` e `inferSchema=True`, Spark desplazaría 1 posición todas las columnas a partir de la columna 8 (`Windows` aparecería en `Mac`, `Genres` en `Tags`, etc.).
# MAGIC
# MAGIC **Solución adoptada:** Definimos un esquema explícito `StructType` con las **40 columnas reales** y los tipos adecuados, leyendo con `header=True` (para omitir la cabecera defectuosa), `multiLine=True`, `quote='"'` y `escape='"'`. Además de corregir el desfase, evita un escaneo extra sobre los ~383 MB del archivo.

# COMMAND ----------

# ==============================================================================
# Etapa 2.1 — Configuración de ruta y definición de esquema explícito (40 cols)
# ==============================================================================

# Widget interactivo de Databricks (permite cambiar la ruta sin editar código)
DEFAULT_CSV_PATH = "/Volumes/workspace/default/tp7_steam/games.csv"
try:
    dbutils.widgets.text("csv_path", DEFAULT_CSV_PATH, "Ruta de games.csv")
    CSV_PATH = dbutils.widgets.get("csv_path")
except NameError:
    CSV_PATH = DEFAULT_CSV_PATH

print(f"Leyendo dataset desde: {CSV_PATH}")

# Definición explícita de las 40 columnas reales del CSV (corrige 'DiscountDLC count')
steam_schema = T.StructType([
    T.StructField("AppID",                      T.IntegerType(), True),
    T.StructField("Name",                       T.StringType(),  True),
    T.StructField("Release date",               T.StringType(),  True),
    T.StructField("Estimated owners",           T.StringType(),  True),
    T.StructField("Peak CCU",                   T.IntegerType(), True),
    T.StructField("Required age",               T.IntegerType(), True),
    T.StructField("Price",                      T.DoubleType(),  True),
    T.StructField("Discount",                   T.IntegerType(), True),
    T.StructField("DLC count",                  T.IntegerType(), True),
    T.StructField("About the game",             T.StringType(),  True),
    T.StructField("Supported languages",        T.StringType(),  True),
    T.StructField("Full audio languages",       T.StringType(),  True),
    T.StructField("Reviews",                    T.StringType(),  True),
    T.StructField("Header image",               T.StringType(),  True),
    T.StructField("Website",                    T.StringType(),  True),
    T.StructField("Support url",                T.StringType(),  True),
    T.StructField("Support email",              T.StringType(),  True),
    T.StructField("Windows",                    T.BooleanType(), True),
    T.StructField("Mac",                        T.BooleanType(), True),
    T.StructField("Linux",                      T.BooleanType(), True),
    T.StructField("Metacritic score",           T.IntegerType(), True),
    T.StructField("Metacritic url",             T.StringType(),  True),
    T.StructField("User score",                 T.IntegerType(), True),
    T.StructField("Positive",                   T.IntegerType(), True),
    T.StructField("Negative",                   T.IntegerType(), True),
    T.StructField("Score rank",                 T.StringType(),  True),
    T.StructField("Achievements",               T.IntegerType(), True),
    T.StructField("Recommendations",            T.IntegerType(), True),
    T.StructField("Notes",                      T.StringType(),  True),
    T.StructField("Average playtime forever",   T.IntegerType(), True),
    T.StructField("Average playtime two weeks", T.IntegerType(), True),
    T.StructField("Median playtime forever",    T.IntegerType(), True),
    T.StructField("Median playtime two weeks",  T.IntegerType(), True),
    T.StructField("Developers",                 T.StringType(),  True),
    T.StructField("Publishers",                 T.StringType(),  True),
    T.StructField("Categories",                 T.StringType(),  True),
    T.StructField("Genres",                     T.StringType(),  True),
    T.StructField("Tags",                       T.StringType(),  True),
    T.StructField("Screenshots",                T.StringType(),  True),
    T.StructField("Movies",                     T.StringType(),  True),
])

# Lectura del archivo CSV con Apache Spark (Capa Bronze)
df_raw = (
    spark.read
    .option("header", "true")
    .option("multiLine", "true")
    .option("quote", '"')
    .option("escape", '"')
    .schema(steam_schema)
    .csv(CSV_PATH)
)

# Registramos una vista temporal para consultar los datos crudos con Spark SQL
df_raw.createOrReplaceTempView("steam_games_raw")

print(f"Total de registros leídos : {df_raw.count():,}")
print(f"Total de columnas         : {len(df_raw.columns)}")
df_raw.printSchema()

# COMMAND ----------

# ==============================================================================
# Etapa 2.2 — Vista previa de las primeras filas del dataset
# ==============================================================================
cols_preview = [
    "AppID", "Name", "Release date", "Price", "Discount",
    "Windows", "Mac", "Linux", "Positive", "Negative", "Genres"
]

# En Databricks display() renderiza una tabla interactiva enriquecida
try:
    display(df_raw.select(cols_preview).limit(5))
except NameError:
    df_raw.select(cols_preview).show(5, truncate=32)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================================================================
# MAGIC -- Etapa 2.3 — Consultas exploratorias básicas con Spark SQL
# MAGIC -- Resumen general: cantidad de filas, precios, juegos gratuitos y reseñas
# MAGIC -- ==============================================================================
# MAGIC SELECT
# MAGIC   COUNT(*)                                            AS total_registros,
# MAGIC   COUNT(DISTINCT AppID)                               AS app_ids_unicos,
# MAGIC   COUNT(*) - COUNT(Name)                              AS nombres_nulos,
# MAGIC   ROUND(MIN(Price), 2)                                AS precio_min,
# MAGIC   ROUND(AVG(Price), 2)                                AS precio_promedio,
# MAGIC   ROUND(MAX(Price), 2)                                AS precio_max,
# MAGIC   SUM(CASE WHEN Price = 0 THEN 1 ELSE 0 END)          AS juegos_gratuitos,
# MAGIC   SUM(CASE WHEN `Metacritic score` > 0 THEN 1 ELSE 0 END) AS juegos_con_metacritic,
# MAGIC   SUM(Positive)                                       AS total_resenas_positivas,
# MAGIC   SUM(Negative)                                       AS total_resenas_negativas
# MAGIC FROM steam_games_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================================================================
# MAGIC -- Etapa 2.4 — Top 10 juegos con más reseñas positivas (Spark SQL)
# MAGIC -- ==============================================================================
# MAGIC SELECT
# MAGIC   Name,
# MAGIC   YEAR(TO_DATE(`Release date`, 'MMM d, yyyy')) AS release_year,
# MAGIC   Price,
# MAGIC   SPLIT(Publishers, ',')[0]                    AS publisher,
# MAGIC   Positive,
# MAGIC   Negative,
# MAGIC   ROUND(Positive * 100.0 / NULLIF(Positive + Negative, 0), 1) AS pos_pct
# MAGIC FROM steam_games_raw
# MAGIC WHERE Name IS NOT NULL
# MAGIC ORDER BY Positive DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================================================================
# MAGIC -- Etapa 2.5 — Top 10 juegos con mayor pico de jugadores simultáneos (Peak CCU)
# MAGIC -- ==============================================================================
# MAGIC SELECT
# MAGIC   Name,
# MAGIC   YEAR(TO_DATE(`Release date`, 'MMM d, yyyy')) AS release_year,
# MAGIC   Price,
# MAGIC   SPLIT(Publishers, ',')[0]                    AS publisher,
# MAGIC   `Peak CCU`                                   AS peak_ccu
# MAGIC FROM steam_games_raw
# MAGIC WHERE Name IS NOT NULL
# MAGIC ORDER BY `Peak CCU` DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Etapa 3: Transformaciones de datos (Limpieza, Columnas Calculadas, Filtros, Agregaciones y Joins)
# MAGIC
# MAGIC En esta etapa construimos la capa **Silver** aplicando buenas prácticas de ingeniería de datos:
# MAGIC 1. **Auditoría de calidad:** conteo de valores nulos y verificación de duplicados (`AppID` vs `Name`).
# MAGIC 2. **Limpieza:**
# MAGIC    - Estandarización de nombres de columna a `snake_case` (sin espacios, requerido por Delta Lake).
# MAGIC    - Eliminación de duplicados por `app_id`.
# MAGIC    - Descarte del registro sin título (`AppID = 396420`), dejando **`125.854` juegos válidos**.
# MAGIC    - Remoción de columnas 100% / casi vacías (`movies`, `score_rank`) y campos pesados de URLs/descripciones que no se requieren para el análisis.
# MAGIC    - Imputación de nulos en `developers`, `publishers`, `categories` y `tags` (`"Desconocido"`), y en `genres` (`"Sin género"`).
# MAGIC    - Conversión de `metacritic_score = 0` a `NULL` en `metacritic_clean` para no sesgar los promedios.
# MAGIC 3. **Transformaciones y columnas calculadas:** parseo de fechas, extracción de año/mes, total y ratio de reseñas positivas, bandera `is_free`, segmento `price_tier`, conteo de plataformas (`platform_count`), género y publisher principal, y estimación numérica de propietarios (`estimated_owners_mid`).
# MAGIC 4. **Filtros, agregaciones y joins simples** en PySpark y Spark SQL.

# COMMAND ----------

# ==============================================================================
# Etapa 3.1 — Auditoría de nulos y duplicados antes de limpiar
# ==============================================================================
key_cols = ["AppID", "Name", "Release date", "Price", "Developers", "Publishers", "Genres", "Tags", "Score rank", "Movies"]

null_audit = df_raw.select([
    F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1).otherwise(0)).alias(c)
    for c in key_cols
])
null_audit.show(truncate=False)

# Verificación de duplicados por clave primaria (AppID) vs nombre comercial (Name)
total_rows = df_raw.count()
dup_appids = total_rows - df_raw.dropDuplicates(["AppID"]).count()
dup_names  = total_rows - df_raw.filter(F.col("Name").isNotNull()).dropDuplicates(["Name"]).count()

print(f"Registros totales         : {total_rows:,}")
print(f"Duplicados por AppID (PK) : {dup_appids:,}")
print(f"Títulos con Name repetido : {dup_names:,} (ej. ediciones regionales/playtests; se conserva AppID como PK)")

# COMMAND ----------

# ==============================================================================
# Etapa 3.2 — Limpieza, normalización y creación de columnas calculadas (Silver)
# ==============================================================================

# 1. Selección de columnas analíticas útiles y renombrado a snake_case
df_clean = (
    df_raw.select(
        F.col("AppID").alias("app_id"),
        F.trim(F.col("Name")).alias("name"),
        F.trim(F.col("Release date")).alias("release_date_raw"),
        F.trim(F.col("Estimated owners")).alias("estimated_owners"),
        F.coalesce(F.col("Peak CCU"), F.lit(0)).alias("peak_ccu"),
        F.coalesce(F.col("Required age"), F.lit(0)).alias("required_age"),
        F.coalesce(F.col("Price"), F.lit(0.0)).alias("price"),
        F.coalesce(F.col("Discount"), F.lit(0)).alias("discount"),
        F.coalesce(F.col("DLC count"), F.lit(0)).alias("dlc_count"),
        F.coalesce(F.col("Windows"), F.lit(False)).alias("windows"),
        F.coalesce(F.col("Mac"), F.lit(False)).alias("mac"),
        F.coalesce(F.col("Linux"), F.lit(False)).alias("linux"),
        F.col("Metacritic score").alias("metacritic_score"),
        F.coalesce(F.col("Positive"), F.lit(0)).alias("positive"),
        F.coalesce(F.col("Negative"), F.lit(0)).alias("negative"),
        F.coalesce(F.col("Achievements"), F.lit(0)).alias("achievements"),
        F.coalesce(F.col("Recommendations"), F.lit(0)).alias("recommendations"),
        F.coalesce(F.col("Average playtime forever"), F.lit(0)).alias("avg_playtime_forever"),
        F.coalesce(F.col("Median playtime forever"), F.lit(0)).alias("median_playtime_forever"),
        F.col("Developers").alias("developers"),
        F.col("Publishers").alias("publishers"),
        F.col("Categories").alias("categories"),
        F.col("Genres").alias("genres"),
        F.col("Tags").alias("tags"),
    )
    # 2. Eliminación de duplicados por clave primaria
    .dropDuplicates(["app_id"])
    # 3. Descarte de registros con nombre nulo o vacío (elimina AppID 396420)
    .filter(F.col("name").isNotNull() & (F.col("name") != ""))
    # 4. Imputación de nulos / cadenas vacías en columnas categóricas
    .withColumn("developers", F.when(F.col("developers").isNull() | (F.trim("developers") == ""), "Desconocido").otherwise(F.trim("developers")))
    .withColumn("publishers", F.when(F.col("publishers").isNull() | (F.trim("publishers") == ""), "Desconocido").otherwise(F.trim("publishers")))
    .withColumn("categories", F.when(F.col("categories").isNull() | (F.trim("categories") == ""), "Sin categoría").otherwise(F.trim("categories")))
    .withColumn("genres",     F.when(F.col("genres").isNull()     | (F.trim("genres") == ""),     "Sin género").otherwise(F.trim("genres")))
    .withColumn("tags",       F.when(F.col("tags").isNull()       | (F.trim("tags") == ""),       "Sin etiquetas").otherwise(F.trim("tags")))
)

# 5. Creación de columnas calculadas (Feature Engineering)
df_silver = (
    df_clean
    # Parseo de fecha ('Aug 1, 2023' -> DATE) y extracción de año/mes
    .withColumn("release_date",  F.to_date(F.col("release_date_raw"), "MMM d, yyyy"))
    .withColumn("release_year",  F.year(F.col("release_date")))
    .withColumn("release_month", F.month(F.col("release_date")))
    # Métricas de reseñas
    .withColumn("total_reviews",  F.col("positive") + F.col("negative"))
    .withColumn(
        "positive_ratio",
        F.when(F.col("total_reviews") > 0, F.round(F.col("positive") * 100.0 / F.col("total_reviews"), 2)).otherwise(F.lit(None))
    )
    # Metacritic limpio (0 representa ausencia de calificación)
    .withColumn("metacritic_clean", F.when(F.col("metacritic_score") > 0, F.col("metacritic_score")).otherwise(F.lit(None)))
    # Indicadores y segmentación de precios
    .withColumn("is_free", F.col("price") == 0.0)
    .withColumn(
        "price_tier",
        F.when(F.col("price") == 0.0,  "1. Gratis ($0)")
         .when(F.col("price") < 10.0,  "2. Económico ($0.01-$9.99)")
         .when(F.col("price") <= 30.0, "3. Medio ($10-$30)")
         .otherwise("4. Premium (> $30)")
    )
    # Cantidad de sistemas operativos soportados (1, 2 o 3)
    .withColumn("platform_count", F.col("windows").cast("int") + F.col("mac").cast("int") + F.col("linux").cast("int"))
    # Género y Publisher principales (primer elemento de la lista separada por comas)
    .withColumn("primary_genre",     F.trim(F.split(F.col("genres"), ",")[0]))
    .withColumn("primary_publisher", F.trim(F.split(F.col("publishers"), ",")[0]))
    # Punto medio estimado de propietarios a partir del rango 'min - max'
    .withColumn("owners_min", F.split(F.col("estimated_owners"), " - ")[0].cast("long"))
    .withColumn("owners_max", F.split(F.col("estimated_owners"), " - ")[1].cast("long"))
    .withColumn("estimated_owners_mid", ((F.coalesce(F.col("owners_min"), F.lit(0)) + F.coalesce(F.col("owners_max"), F.lit(0))) / 2.0).cast("long"))
    .drop("owners_min", "owners_max")
)

# Registramos vista temporal de la capa Silver
df_silver.createOrReplaceTempView("steam_games_silver_tmp")

# Filtros analíticos relevantes
df_reviewed = df_silver.filter(F.col("total_reviews") >= 50)
df_period   = df_silver.filter((F.col("release_year") >= 2010) & (F.col("release_year") <= 2025))

print(f"Registros limpios (df_silver)       : {df_silver.count():,}")
print(f"Juegos con >= 50 reseñas            : {df_reviewed.count():,}")
print(f"Juegos con puntaje Metacritic > 0   : {df_silver.filter(F.col('metacritic_clean').isNotNull()).count():,}")
print(f"Juegos en años completos 2010-2025  : {df_period.count():,}")

# COMMAND ----------

# ==============================================================================
# Etapa 3.3 — Agregaciones en PySpark: Evolución anual (2010-2025) y Géneros
# ==============================================================================

# Agregación 1: Evolución anual de lanzamientos, precios y porcentaje gratuito
df_yearly = (
    df_period
    .groupBy("release_year")
    .agg(
        F.count("*").alias("total_games"),
        F.round(F.avg("price"), 2).alias("avg_price_usd"),
        F.round(F.avg(F.when(~F.col("is_free"), F.col("price"))), 2).alias("avg_paid_price_usd"),
        F.round(F.sum(F.col("is_free").cast("int")) * 100.0 / F.count("*"), 1).alias("free_pct"),
        F.when(F.sum("total_reviews") > 0, F.round(F.sum("positive") * 100.0 / F.sum("total_reviews"), 2)).alias("positive_pct"),
    )
    .orderBy("release_year")
)

print(">>> Evolución anual 2015–2025:")
df_yearly.filter(F.col("release_year") >= 2015).show(15, truncate=False)

# Agregación 2: Explosión de géneros múltiples (un juego puede tener varios géneros)
df_genres = (
    df_silver
    .withColumn("genre", F.explode(F.split(F.col("genres"), ",")))
    .withColumn("genre", F.trim(F.col("genre")))
    .filter((F.col("genre") != "") & (F.col("genre") != "Sin género"))
    .groupBy("genre")
    .agg(
        F.count("*").alias("total_games"),
        F.round(F.avg("price"), 2).alias("avg_price_usd"),
        F.sum("total_reviews").alias("total_reviews"),
        F.when(F.sum("total_reviews") > 0, F.round(F.sum("positive") * 100.0 / F.sum("total_reviews"), 2)).alias("positive_pct"),
    )
    .orderBy(F.desc("total_games"))
)

print(">>> Top 10 géneros en Steam:")
df_genres.show(10, truncate=False)

# COMMAND ----------

# ==============================================================================
# Etapa 3.4 — Join simple en PySpark (LEFT JOIN con tabla dimensional de Macro-Géneros)
# ==============================================================================

# Creamos una tabla dimensional de referencia (dim_macro_genres)
dim_macro_genres = spark.createDataFrame([
    ("Action",                "Acción y Aventura"),
    ("Adventure",             "Acción y Aventura"),
    ("RPG",                   "Rol y Estrategia"),
    ("Strategy",              "Rol y Estrategia"),
    ("Simulation",            "Simulación y Deportes"),
    ("Sports",                "Simulación y Deportes"),
    ("Racing",                "Simulación y Deportes"),
    ("Indie",                 "Indie y Casual"),
    ("Casual",                "Indie y Casual"),
    ("Free To Play",          "Online y F2P"),
    ("Massively Multiplayer", "Online y F2P"),
    ("Early Access",          "Acceso Anticipado"),
], ["primary_genre", "macro_genre"])

# JOIN entre el dataset limpio y la dimensión de macro-géneros
df_enriched = (
    df_silver
    .join(F.broadcast(dim_macro_genres), on="primary_genre", how="left")
    .withColumn("macro_genre", F.coalesce(F.col("macro_genre"), F.lit("Otros / Utilidades")))
)

# Agregación sobre el resultado del JOIN
df_macro_summary = (
    df_enriched
    .groupBy("macro_genre")
    .agg(
        F.count("*").alias("games"),
        F.round(F.avg("price"), 2).alias("avg_price_usd"),
        F.sum("total_reviews").alias("total_reviews"),
        F.when(F.sum("total_reviews") > 0, F.round(F.sum("positive") * 100.0 / F.sum("total_reviews"), 2)).alias("positive_pct"),
    )
    .orderBy(F.desc("games"))
)

print(">>> Resumen por Macro-Género (resultado del LEFT JOIN):")
df_macro_summary.show(truncate=False)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================================================================
# MAGIC -- Etapa 3.5 — Agregación por segmento de precio y JOIN con métricas de Publishers (Spark SQL)
# MAGIC -- ==============================================================================
# MAGIC SELECT
# MAGIC   price_tier,
# MAGIC   COUNT(*)                                                                  AS games,
# MAGIC   ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2)                        AS catalog_pct,
# MAGIC   SUM(CASE WHEN total_reviews >= 50 THEN 1 ELSE 0 END)                      AS games_50plus_rev,
# MAGIC   ROUND(AVG(CASE WHEN total_reviews >= 50 THEN positive_ratio END), 2)      AS avg_pos_ratio_50plus,
# MAGIC   ROUND(AVG(avg_playtime_forever), 1)                                       AS avg_playtime_min
# MAGIC FROM steam_games_silver_tmp
# MAGIC GROUP BY price_tier
# MAGIC ORDER BY price_tier;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================================================================
# MAGIC -- Etapa 3.6 — Join simple en Spark SQL: Juegos destacados vs. promedio de su Publisher
# MAGIC -- Comparamos cada juego exitoso con el precio y aprobación promedio de su Publisher
# MAGIC -- ==============================================================================
# MAGIC WITH agg_publishers AS (
# MAGIC   SELECT
# MAGIC     primary_publisher,
# MAGIC     COUNT(*)                                                                AS pub_games,
# MAGIC     ROUND(AVG(price), 2)                                                    AS pub_avg_price,
# MAGIC     SUM(total_reviews)                                                      AS pub_total_reviews,
# MAGIC     ROUND(SUM(positive) * 100.0 / NULLIF(SUM(total_reviews), 0), 2)         AS pub_pos_pct,
# MAGIC     MAX(peak_ccu)                                                           AS max_peak_ccu
# MAGIC   FROM steam_games_silver_tmp
# MAGIC   WHERE primary_publisher <> 'Desconocido'
# MAGIC   GROUP BY primary_publisher
# MAGIC   HAVING COUNT(*) >= 5
# MAGIC )
# MAGIC SELECT
# MAGIC   p.primary_publisher,
# MAGIC   p.pub_games         AS games,
# MAGIC   p.pub_avg_price     AS avg_price_usd,
# MAGIC   p.pub_total_reviews AS total_reviews,
# MAGIC   p.pub_pos_pct       AS positive_pct,
# MAGIC   p.max_peak_ccu
# MAGIC FROM agg_publishers p
# MAGIC INNER JOIN (
# MAGIC   SELECT DISTINCT primary_publisher
# MAGIC   FROM steam_games_silver_tmp
# MAGIC   WHERE total_reviews >= 100000
# MAGIC ) hit_pubs
# MAGIC   ON p.primary_publisher = hit_pubs.primary_publisher
# MAGIC ORDER BY p.pub_total_reviews DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Etapa 4: Almacenamiento optimizado con Delta Lake
# MAGIC
# MAGIC **Delta Lake** es la capa de almacenamiento abierta sobre Parquet que utiliza Databricks para garantizar:
# MAGIC - **Transacciones ACID** (lecturas consistentes incluso con escrituras concurrentes).
# MAGIC - **Control y evolución de esquema** (*Schema Enforcement*).
# MAGIC - **Versionado y Time Travel** (posibilidad de auditar y consultar versiones históricas de la tabla).
# MAGIC - **Optimización física** (`OPTIMIZE` / Z-Order / Liquid Clustering) para acelerar consultas analíticas.
# MAGIC
# MAGIC Guardamos los datos procesados en tres tablas Delta siguiendo la arquitectura **Medallion**:
# MAGIC 1. `steam_games_silver`: catálogo completo limpio y enriquecido (`125.854` filas).
# MAGIC 2. `steam_genres_gold`: métricas agregadas por género.
# MAGIC 3. `steam_yearly_gold`: evolución anual de lanzamientos y precios.

# COMMAND ----------

# ==============================================================================
# Etapa 4.1 — Escritura de tablas transformadas en formato Delta Lake
# ==============================================================================

# 1. Tabla Silver principal (datos limpios + columnas calculadas + macro_genre)
(
    df_enriched.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("steam_games_silver")
)

# 2. Tablas Gold agregadas listas para BI / visualización
(
    df_genres.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("steam_genres_gold")
)

(
    df_yearly.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("steam_yearly_gold")
)

print("Tablas Delta Lake guardadas correctamente:")
print("  - steam_games_silver")
print("  - steam_genres_gold")
print("  - steam_yearly_gold")

# COMMAND ----------

# ==============================================================================
# Etapa 4.2 — Relectura desde Delta Lake y validación automática de integridad
# ==============================================================================

# Lectura desde la tabla Delta persistida
df_delta = spark.table("steam_games_silver")

# Función auxiliar para calcular métricas de control (checksums analíticos)
def compute_checksums(df):
    row = df.agg(
        F.count("*").alias("rows"),
        F.round(F.sum("price"), 2).alias("sum_price"),
        F.round(F.avg("price"), 4).alias("avg_price"),
        F.sum("positive").alias("sum_positive"),
        F.sum("negative").alias("sum_negative"),
        F.sum("peak_ccu").alias("sum_peak_ccu"),
    ).collect()[0]
    return row.asDict()

mem_checks   = compute_checksums(df_enriched)
delta_checks = compute_checksums(df_delta)

print("=== Validación de Integridad: Memoria vs. Delta Lake ===")
for metric in mem_checks:
    ok = mem_checks[metric] == delta_checks[metric]
    print(f"  {metric:<15} | Memoria: {str(mem_checks[metric]):<14} | Delta: {str(delta_checks[metric]):<14} | {'OK' if ok else 'ERROR'}")
    assert ok, f"Discrepancia detectada en {metric}!"

# Validación de esquema (cantidad y nombres de columnas)
assert df_enriched.columns == df_delta.columns, "Los esquemas no coinciden!"
print(f"\nValidación de esquema : OK ({len(df_delta.columns)} columnas idénticas)")
print("Resultado final       : INTEGRIDAD 100% VERIFICADA")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================================================================
# MAGIC -- Etapa 4.3 — Inspección de metadatos, historial (Time Travel) y optimización Delta
# MAGIC -- ==============================================================================
# MAGIC
# MAGIC -- 1. Metadatos físicos de la tabla Delta (formato, cantidad de archivos, tamaño)
# MAGIC DESCRIBE DETAIL steam_games_silver;
# MAGIC
# MAGIC -- 2. Historial transaccional de versiones
# MAGIC DESCRIBE HISTORY steam_games_silver;
# MAGIC
# MAGIC -- 3. Consulta Time Travel sobre la versión 0 de la tabla
# MAGIC SELECT COUNT(*) AS filas_version_0 FROM steam_games_silver VERSION AS OF 0;
# MAGIC
# MAGIC -- 4. Compactación de archivos pequeños para mejorar rendimiento de lectura
# MAGIC OPTIMIZE steam_games_silver;

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Etapa 5: Visualización y análisis de resultados
# MAGIC
# MAGIC A partir de las tablas almacenadas en **Delta Lake**, generamos 5 visualizaciones (gráficos de líneas y barras) utilizando `matplotlib` sobre las agregaciones calculadas con Apache Spark.
# MAGIC
# MAGIC > **Tip Databricks:** También podés hacer clic en el botón **+** debajo de cualquier salida `display(df)` para crear gráficos interactivos nativos de Databricks sin escribir código adicional.

# COMMAND ----------

# ==============================================================================
# Etapa 5.1 — Gráfico de líneas: Evolución anual de lanzamientos y precio promedio pago
# ==============================================================================
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick

pdf_yearly = spark.table("steam_yearly_gold").orderBy("release_year").toPandas()
years    = pdf_yearly["release_year"].astype(str).tolist()
counts   = pdf_yearly["total_games"].tolist()
avg_paid = pdf_yearly["avg_paid_price_usd"].tolist()

fig, ax1 = plt.subplots(figsize=(11, 5.2), dpi=130)
ax1.fill_between(years, counts, color="#1D4ED8", alpha=0.12)
l1 = ax1.plot(years, counts, marker="o", linewidth=2.4, color="#1D4ED8", label="Juegos lanzados")
ax1.set_xlabel("Año de lanzamiento (años completos 2010–2025)")
ax1.set_ylabel("Cantidad de juegos lanzados", color="#1D4ED8", fontweight="bold")
ax1.tick_params(axis="y", labelcolor="#1D4ED8")
ax1.tick_params(axis="x", rotation=45)
ax1.yaxis.set_major_formatter(mtick.StrMethodFormatter("{x:,.0f}"))
ax1.grid(True, linestyle="--", alpha=0.5)

ax2 = ax1.twinx()
l2 = ax2.plot(years, avg_paid, marker="s", linestyle="--", linewidth=2.0, color="#EA580C", label="Precio promedio (solo pagos, USD)")
ax2.set_ylabel("Precio promedio juegos pagos (USD)", color="#EA580C", fontweight="bold")
ax2.tick_params(axis="y", labelcolor="#EA580C")
ax2.set_ylim(0, 9.0)
ax2.yaxis.set_major_formatter(mtick.StrMethodFormatter("${x:.2f}"))

lines = l1 + l2
ax1.legend(lines, [l.get_label() for l in lines], loc="upper left")
plt.title("Evolución anual de lanzamientos en Steam y precio promedio pago (2010–2025)", fontweight="bold")
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Interpretación (Gráfico 1):**  
# MAGIC El catálogo de Steam experimentó un crecimiento exponencial: pasó de **255 lanzamientos en 2010** a **24.973 en 2025** (casi **98 veces** más). A la par, aunque los juegos gratuitos crecieron del `10,2%` al `25,6%`, el precio promedio de los juegos **pagos** mostró una tendencia alcista constante, pasando de `$3,91` a `$6,83`.

# COMMAND ----------

# ==============================================================================
# Etapa 5.2 — Gráfico de barras horizontales: Top 10 géneros en Steam
# ==============================================================================
pdf_genres = spark.table("steam_genres_gold").orderBy(F.desc("total_games")).limit(10).toPandas()
pdf_genres = pdf_genres.iloc[::-1]  # Invertir orden para barra superior = #1

fig, ax = plt.subplots(figsize=(10.5, 5.5), dpi=130)
bars = ax.barh(pdf_genres["genre"], pdf_genres["total_games"], color="#2563EB", edgecolor="#1E3A8A")
ax.set_xlabel("Cantidad de títulos (un juego puede tener múltiples géneros)")
ax.set_title("Top 10 géneros más frecuentes en Steam y % de reseñas positivas", fontweight="bold")
ax.xaxis.set_major_formatter(mtick.StrMethodFormatter("{x:,.0f}"))
ax.set_xlim(0, pdf_genres["total_games"].max() * 1.24)
ax.grid(axis="x", linestyle="--", alpha=0.5)

for bar, cnt, pct in zip(bars, pdf_genres["total_games"], pdf_genres["positive_pct"]):
    ax.text(bar.get_width() + 1100, bar.get_y() + bar.get_height()/2,
            f"{int(cnt):,} ({pct:.1f}% pos.)", va="center", fontsize=9, fontweight="bold")

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Interpretación (Gráfico 2):**  
# MAGIC El género **Indie** (`82.884` apariciones, `89,3%` de reseñas positivas) lidera ampliamente, seguido por **Casual** (`51.677`), **Action** (`47.344`) y **Adventure** (`46.293`). Si bien *Indie* domina en cantidad de lanzamientos, **Action** lidera en interacción total con más de `102 millones` de reseñas acumuladas.

# COMMAND ----------

# ==============================================================================
# Etapa 5.3 — Gráfico de barras comparativo: Segmentos de precio vs. valoración
# ==============================================================================
pdf_tiers = spark.sql("""
    SELECT
      price_tier,
      COUNT(*) AS games,
      ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) AS pct,
      ROUND(AVG(CASE WHEN total_reviews >= 50 THEN positive_ratio END), 2) AS avg_pos_pct,
      ROUND(AVG(avg_playtime_forever), 1) AS avg_playtime_min
    FROM steam_games_silver
    GROUP BY price_tier
    ORDER BY price_tier
""").toPandas()

labels = ["Gratis\n(USD 0)", "Económico\n(USD 0.01–9.99)", "Medio\n(USD 10–30)", "Premium\n(> USD 30)"]
palette = ["#10B981", "#3B82F6", "#6366F1", "#8B5CF6"]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8), dpi=130)
ax1.bar(labels, pdf_tiers["games"], color=palette, edgecolor="#1E293B")
ax1.set_title("Cantidad de juegos por rango de precio", fontweight="bold")
ax1.set_ylabel("Cantidad de juegos")
ax1.yaxis.set_major_formatter(mtick.StrMethodFormatter("{x:,.0f}"))

ax2.bar(labels, pdf_tiers["avg_pos_pct"], color=palette, edgecolor="#1E293B")
ax2.set_title("Aprobación positiva promedio (juegos con ≥ 50 reseñas)", fontweight="bold")
ax2.set_ylabel("% promedio de reseñas positivas")
ax2.set_ylim(65, 86)

plt.suptitle("Análisis de catálogo, valoración y tiempo de juego por segmento de precio", fontweight="bold")
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Interpretación (Gráfico 3):**  
# MAGIC El **90,2% del catálogo** cuesta menos de `$10` (`69,0%` económicos + `21,2%` gratuitos). Sin embargo, el segmento **Medio (`$10–$30`)** obtiene la **mejor valoración promedio (`80,61%`)**, mientras que el segmento **Premium (`> $30`)** alcanza el **mayor tiempo promedio de juego (`764 min`)**.

# COMMAND ----------

# ==============================================================================
# Etapa 5.4 — Gráfico de barras: Compatibilidad por Sistema Operativo
# ==============================================================================
pdf_os = spark.sql("""
    SELECT 'Windows' AS os, SUM(CAST(windows AS INT)) AS games FROM steam_games_silver
    UNION ALL
    SELECT 'Mac'     AS os, SUM(CAST(mac     AS INT)) AS games FROM steam_games_silver
    UNION ALL
    SELECT 'Linux'   AS os, SUM(CAST(linux   AS INT)) AS games FROM steam_games_silver
""").toPandas()

pdf_multi = spark.sql("""
    SELECT platform_count, COUNT(*) AS games
    FROM steam_games_silver
    GROUP BY platform_count
    ORDER BY platform_count
""").toPandas()

print(pdf_os.to_string(index=False))

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.6), dpi=130)
ax1.bar(pdf_os["os"], pdf_os["games"], color=["#0284C7", "#64748B", "#F59E0B"], edgecolor="#0F172A")
ax1.set_title("Juegos compatibles por Sistema Operativo", fontweight="bold")
ax1.set_ylabel("Cantidad de juegos")

ax2.bar(["1 plataforma", "2 plataformas", "3 plataformas"], pdf_multi["games"],
        color=["#334155", "#0EA5E9", "#10B981"], edgecolor="#0F172A")
ax2.set_title("Grado de soporte multiplataforma", fontweight="bold")
ax2.set_ylabel("Cantidad de juegos")
plt.tight_layout()
plt.show()

# COMMAND ----------

# ==============================================================================
# Etapa 5.5 — Gráfico de barras horizontales: Top 10 Publishers por reseñas
# ==============================================================================
pdf_pub = spark.sql("""
    SELECT
      primary_publisher AS publisher,
      COUNT(*) AS games,
      SUM(total_reviews) AS total_reviews,
      ROUND(SUM(positive) * 100.0 / NULLIF(SUM(total_reviews), 0), 2) AS pos_pct
    FROM steam_games_silver
    WHERE primary_publisher <> 'Desconocido'
    GROUP BY primary_publisher
    ORDER BY total_reviews DESC
    LIMIT 10
""").toPandas().iloc[::-1]

fig, ax = plt.subplots(figsize=(11, 5.4), dpi=130)
bar_colors = ["#10B981" if p >= 85 else ("#3B82F6" if p >= 75 else "#EF4444") for p in pdf_pub["pos_pct"]]
ax.barh(pdf_pub["publisher"], pdf_pub["total_reviews"] / 1e6, color=bar_colors, edgecolor="#0F172A")
ax.set_xlabel("Total de reseñas acumuladas (millones)")
ax.set_title("Top 10 Publishers por volumen total de reseñas y % de aprobación", fontweight="bold")
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Etapa 6: Conclusiones y entrega final
# MAGIC
# MAGIC ### Principales conclusiones del análisis
# MAGIC 1. **Calidad de datos en la vida real:** Inspeccionar la estructura física de `games.csv` permitió detectar y corregir el error de encabezado `DiscountDLC count` (39 columnas declaradas vs. 40 reales), evitando un desplazamiento silencioso de 32 columnas.
# MAGIC 2. **Escalabilidad y almacenamiento Delta Lake:** El pipeline transformó los `125.855` registros crudos en una tabla Delta Lake limpia (`steam_games_silver`, `125.854` registros) y dos tablas agregadas Gold (`steam_genres_gold`, `steam_yearly_gold`), verificando **100% de integridad** mediante sumas de control exactas (`SUM(price) = $605.510,36`, `SUM(positive) = 128.143.307`) y habilitando *Time Travel* y `OPTIMIZE`.
# MAGIC 3. **Expansión masiva del mercado indie:** Los lanzamientos anuales en Steam crecieron casi **98 veces** entre 2010 y 2025, dominados por juegos *Indie* (`82.884`) y títulos de bajo precio (`69%` por debajo de `$10`).
# MAGIC 4. **Relación precio-calidad:** Los juegos en el segmento **Medio (`$10–$30`)** obtienen el mayor porcentaje promedio de reseñas positivas (`80,61%`), mientras que los **Premium (`> $30`)** lideran el tiempo promedio jugado (`764 min`).
# MAGIC 5. **Ecosistema concentrado:** **Windows** está presente en el `99,97%` del catálogo y **Valve** concentra `16,85 millones` de reseñas con solo `37` títulos, muy por encima del resto de los publishers.
# MAGIC
# MAGIC ### Entregables del proyecto
# MAGIC - `TP7_Databricks_Spark_Steam_Games.ipynb`: este notebook comentado, con salidas y visualizaciones.
# MAGIC - `TP7_Databricks_Spark_Steam_Games.py`: versión fuente compatible con Databricks (`# Databricks notebook source`).
# MAGIC - `INFORME_TP7.md` y `README.md`: informe técnico del proceso y guía de despliegue en Databricks / GitHub.
