# Trabajo Práctico 7: Introducción a Databricks y Procesamiento de Datos con Apache Spark

**Materia:** Análisis de Datos en la Nube  
**Dataset utilizado:** `games.csv` — Catálogo completo de videojuegos de Steam (`125.855` registros, `382,6 MB`)  
**Herramientas:** Databricks Free / Community Edition, Apache Spark (PySpark & Spark SQL), Delta Lake, Matplotlib  

---

## 1. Resumen Ejecutivo

En este trabajo práctico se diseñó e implementó un flujo **ETL (Extract, Transform, Load)** completo en **Databricks** utilizando **Apache Spark (Python + Spark SQL)** y **Delta Lake** sobre el dataset real de videojuegos de Steam (`games.csv`, ~383 MB y 125.855 títulos).

Siguiendo una arquitectura **Medallion simplificada (Bronze → Silver → Gold)**, se realizó la ingesta controlada corrigiendo un defecto estructural del archivo fuente, se aplicaron reglas de limpieza, enriquecimiento, agregaciones y joins, se persistieron los resultados en tablas **Delta Lake** con validación automática de integridad y se construyeron visualizaciones para extraer conclusiones de negocio sobre el mercado de videojuegos en PC.

---

## 2. Etapa 1 — Configuración del Entorno en Databricks

1. **Creación de cuenta y espacio de trabajo:** Se creó una cuenta en **Databricks Free Edition** (evolución oficial de *Databricks Community Edition*, disponible en `https://www.databricks.com/learn/free-edition`).
2. **Cómputo (Clúster / Serverless):** Se vinculó el notebook al entorno de cómputo disponible (*Serverless Compute* en Free Edition o un clúster *Single Node* con Databricks Runtime 14.3+ / 15.4+ en Community/Standard).
3. **Creación / Importación del Notebook:** Se creó el notebook `TP7_Databricks_Spark_Steam_Games.ipynb` con lenguaje principal Python, alternando celdas mediante comandos mágicos (`%python`, `%sql`, `%md`).
4. **Verificación inicial:** Se validó la sesión de Spark (`spark.version`), el catálogo activo de Unity Catalog (`current_catalog()`) y la ejecución básica en Python y Spark SQL.

---

## 3. Etapa 2 — Carga y Exploración de Datos (Capa Bronze)

### Hallazgo crítico de calidad en la ingesta
Al inspeccionar el archivo `games.csv`, se detectó una **inconsistencia estructural real en el encabezado**:
- La línea de encabezado posee **39 columnas** porque falta una coma entre `Discount` y `DLC count`, apareciendo fusionadas como `DiscountDLC count`.
- Todas las **125.855 filas de datos** contienen **40 campos**.

Si se leyera el CSV de forma ingenua con `header=True` e `inferSchema=True`, todas las columnas a partir de la posición 8 quedarían desplazadas una posición (por ejemplo, `Windows` se leería en `Mac`, `Genres` en `Tags`, etc.).

**Solución aplicada en Spark:** Se definió un esquema explícito `StructType` de **40 columnas** con los tipos exactos (`IntegerType`, `DoubleType`, `BooleanType`, `StringType`) en combinación con `header=True`, `multiLine=True`, `quote='"'` y `escape='"'`. Esto corrige el desfase de forma determinista y evita un doble escaneo innecesario del archivo de 383 MB.

### Resultados de exploración inicial (Spark SQL)
- **Total de registros crudos:** `125.855`
- **Rango de fechas de lanzamiento:** `1997` – `2026` (2026 con datos parciales: 3.316 títulos)
- **Precio mínimo / promedio / máximo:** `$0,00` / `$4,81` / `$999,98`
- **Juegos gratuitos (`Price = 0`):** `26.661` (`21,18%`)
- **Columnas con alta proporción de nulos:** `Movies` (`100%` vacía), `Score rank` (`99,97%` vacía), `Metacritic url` (`96,62%`), `Reviews` (`90,32%`), `Notes` (`81,48%`), `Developers` (`6,71%`), `Publishers` (`7,03%`), `Genres` (`6,69%`), `Name` (`1` registro vacío: `AppID = 396420`).

---

## 4. Etapa 3 — Transformaciones de Datos (Capa Silver y Enriquecimiento)

### 4.1 Limpieza de datos
- **Estandarización de esquema:** Renombrado de columnas a `snake_case` (sin espacios), asegurando compatibilidad nativa con **Delta Lake**.
- **Deduplicación:**
  - `dropDuplicates(["app_id"])`: confirmó **0 duplicados exactos** por clave primaria (`AppID`).
  - Se auditaron además **1.210 nombres repetidos** (ediciones especiales, playtests o variantes regionales, como *Shadow of the Tomb Raider: Definitive Edition* con 20 registros o *Portal 2* con 2), documentando por qué `app_id` se conserva como clave de negocio.
- **Manejo de nulos:**
  - Eliminación del registro con `name` nulo/vacío (`AppID = 396420`) → **125.854 registros limpios**.
  - Eliminación de columnas 100% o casi vacías (`movies`, `score_rank`) y columnas de texto/URLs pesadas no requeridas para analítica.
  - Imputación de `developers`, `publishers`, `categories` y `tags` nulos con `"Desconocido"`, y `genres` nulos con `"Sin género"`.
  - Conversión de `metacritic_score = 0` a `NULL` en `metacritic_clean` (`4.258` títulos con calificación válida).

### 4.2 Columnas calculadas y filtros
Se crearon nuevas variables analíticas con PySpark:
- `release_date_parsed`, `release_year`, `release_month` (parseo de `MMM d, yyyy`, exitoso en el 100% de las filas).
- `total_reviews = positive + negative` y `positive_ratio` (% de reseñas positivas).
- `is_free` y `price_tier` (`Gratis`, `Económico`, `Medio`, `Premium`).
- `platform_count` (cantidad de sistemas operativos soportados: 1, 2 o 3).
- `primary_genre`, `primary_publisher` y `estimated_owners_mid` (estimación numérica central de propietarios).

Se aplicaron filtros analíticos específicos:
- `df_reviewed`: juegos con `total_reviews >= 50` (`30.624` juegos) para evaluar satisfacción sin sesgo de muestras pequeñas.
- `df_period`: años completos `2010–2025` para análisis de tendencia temporal.

### 4.3 Agregaciones y Joins simples
- **Agregaciones:** Evolución anual (2010–2025), explosión de géneros múltiples (`explode(split(genres, ','))`), análisis por segmento de precio y compatibilidad por sistema operativo.
- **Join 1 (PySpark `LEFT JOIN`):** Cruce de `df_silver` contra una tabla dimensional `dim_macro_genres` que clasifica cada género principal en 7 macro-categorías (`Acción y Aventura`, `Indie y Casual`, `Rol y Estrategia`, `Simulación y Deportes`, `Online y F2P`, `Acceso Anticipado`, `Otros / Utilidades`).
- **Join 2 (Spark SQL `INNER JOIN`):** Cruce de `steam_games_silver` contra `agg_publishers` (publishers consolidados con ≥ 5 juegos) para comparar cada juego respecto del precio promedio y la aprobación media de su propio publisher.

---

## 5. Etapa 4 — Almacenamiento y Validación con Delta Lake

Los datos procesados se guardaron en tablas **Delta Lake** siguiendo el modelo Medallion:
- **`steam_games_silver`**: tabla principal limpia y enriquecida (`125.854` filas).
- **`steam_genres_gold`**: métricas agregadas por género.
- **`steam_yearly_gold`**: evolución anual de lanzamientos y precios.

### Validación de integridad (Memoria vs. Lectura desde Delta Lake)

| Métrica de control | DataFrame Silver (en memoria) | Lectura desde Delta Lake | Estado |
| :--- | ---: | ---: | :---: |
| Cantidad de registros (`COUNT`) | `125.854` | `125.854` | ✅ Coincide |
| Suma de precios (`SUM(price)`) | `$605.510,36` | `$605.510,36` | ✅ Coincide |
| Precio promedio (`AVG(price)`) | `$4,8112` | `$4,8112` | ✅ Coincide |
| Total reseñas positivas (`SUM(positive)`) | `128.143.307` | `128.143.307` | ✅ Coincide |
| Total reseñas negativas (`SUM(negative)`) | `20.750.800` | `20.750.800` | ✅ Coincide |
| Suma de Peak CCU (`SUM(peak_ccu)`) | `6.693.875` | `6.693.875` | ✅ Coincide |

Además, en el notebook se ejecutan comandos propios de Delta Lake: `DESCRIBE DETAIL`, `DESCRIBE HISTORY`, **Time Travel** (`VERSION AS OF 0`) y `OPTIMIZE` para compactación de archivos Parquet.

---

## 6. Etapa 5 — Visualizaciones y Análisis de Resultados

### 6.1 Evolución anual de lanzamientos y precio promedio (2010–2025)
![Evolución anual de lanzamientos en Steam](graficos/01_evolucion_anual.png)

- **Hallazgo:** Entre 2010 (`255` juegos) y 2025 (`24.973` juegos), los lanzamientos anuales crecieron casi **98 veces**, con una aceleración marcada a partir de 2014 (Steam Greenlight / Steam Direct) y un salto muy pronunciado entre 2023 y 2025.
- **Precios:** Mientras que la proporción de títulos gratuitos aumentó del `10,2%` (2010) al `25,6%` (2025), el precio promedio de los juegos **pagos** subió de forma sostenida de `$3,91` a `$6,83`.

### 6.2 Top 10 géneros más frecuentes en Steam
![Top 10 géneros en Steam](graficos/02_top10_generos.png)

- **Hallazgo:** El ecosistema está dominado por la producción independiente: **Indie** (`82.884` menciones, `89,3%` de aprobación) lidera por amplio margen, seguido de **Casual** (`51.677`), **Action** (`47.344`) y **Adventure** (`46.293`).
- Aunque *Action* ocupa el 3.° lugar en cantidad de títulos, concentra el mayor volumen de reseñas (`102,17 millones`), impulsado por éxitos masivos como *Counter-Strike 2* y *GTA V*.

### 6.3 Segmentos de precio vs. valoración y retención
![Análisis por rango de precio](graficos/03_rango_precios.png)

- **Hallazgo:** El **69,0%** del catálogo (`86.864` títulos) se ubica en el segmento **Económico** (`$0,01–$9,99`) y el **21,2%** (`26.660`) es **Gratis**. Solo el **0,91%** (`1.144`) supera los `$30` (**Premium**).
- El rango **Medio (`$10–$30`)** alcanza la **mayor satisfacción promedio por juego** (`80,61%` en títulos con ≥ 50 reseñas), mientras que los títulos **Premium (`> $30`)** muestran el **mayor tiempo promedio jugado** (`764,2 minutos`), reflejando propuestas AAA de larga duración.

### 6.4 Compatibilidad por sistema operativo
![Compatibilidad por sistema operativo](graficos/04_plataformas_os.png)

- **Hallazgo:** **Windows** mantiene un dominio casi absoluto (`99,97%` del catálogo, `125.810` juegos). **Mac** alcanza el `17,26%` (`21.719`) y **Linux** el `12,77%` (`16.069`).
- El `79,2%` de los juegos (`99.642`) soporta únicamente una plataforma, mientras que solo el `9,2%` (`11.532`) ofrece soporte nativo simultáneo en los tres sistemas operativos.

### 6.5 Top 10 Publishers por volumen de reseñas
![Top 10 Publishers](graficos/05_top_publishers.png)

- **Hallazgo:** **Valve** lidera indiscutiblemente con `16,85 millones` de reseñas en solo `37` títulos y una aprobación del `88,7%` (impulsado por *Counter-Strike 2*, *Dota 2*, *Team Fortress 2* y *Garry's Mod*).
- Por contraste, editores con gran volumen de lanzamientos (como *BFG Entertainment* con 554 juegos o *8floor* con 268) acumulan muy pocas reseñas, evidenciando una fuerte concentración de la demanda en estudios consolidados (*Rockstar*, *Bethesda*, *Ubisoft*, *EA*, *CAPCOM*, *SEGA*, *CD PROJEKT RED*).

---

## 7. Conclusiones Finales

1. **Apache Spark y Databricks** permiten procesar eficientemente datasets de cientos de megabytes (`382,6 MB` / `125.855` filas) combinando la expresividad de **PySpark** para transformaciones complejas con la claridad de **Spark SQL** para consultas exploratorias y analíticas.
2. La **inspección previa del esquema** resultó decisiva: detectar el error del encabezado `DiscountDLC count` evitó la corrupción silenciosa de 32 columnas del dataset.
3. **Delta Lake** aporta confiabilidad de nivel productivo (transacciones ACID, validación de esquema, versionado y *Time Travel*) sobre almacenamiento en la nube, comprobado mediante la coincidencia exacta de todas las sumas de control tras la relectura.
4. En términos de negocio, Steam exhibe una **expansión exponencial de oferta indie y económica**, aunque la participación de usuarios (reseñas y jugadores concurrentes) permanece altamente concentrada en franquicias consolidadas, títulos gratuitos competitivos y lanzamientos de rango medio-alto con alta valoración.

---

## 8. Archivos del Proyecto

- [`TP7_Databricks_Spark_Steam_Games.ipynb`](TP7_Databricks_Spark_Steam_Games.ipynb) — Notebook principal listo para importar en Databricks o abrir en Jupyter (incluye código comentado, salidas reales y gráficos embebidos).
- [`TP7_Databricks_Spark_Steam_Games.py`](TP7_Databricks_Spark_Steam_Games.py) — Versión en formato fuente Databricks (`# Databricks notebook source`) para importación directa o control de versiones en GitHub.
- [`INFORME_TP7.md`](INFORME_TP7.md) — Informe descriptivo completo del proceso y conclusiones.
- [`README.md`](README.md) — Guía rápida de configuración en Databricks Free Edition y publicación opcional en GitHub.
- [`graficos/`](graficos/) — Visualizaciones generadas en alta resolución (PNG).
