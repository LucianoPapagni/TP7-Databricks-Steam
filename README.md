# TP7 — Introducción a Databricks y Procesamiento de Datos con Apache Spark

Proyecto desarrollado para la cátedra **Análisis de Datos en la Nube**, implementando un pipeline **ETL (Bronze → Silver → Gold)** con **Apache Spark (PySpark + Spark SQL)** y **Delta Lake** sobre el dataset de videojuegos de Steam (`games.csv`, 125.855 registros).

## Estructura del proyecto

```text
tp7-EGI/
├── TP7_Databricks_Spark_Steam_Games.ipynb   # Notebook completo (importable en Databricks/Jupyter)
├── TP7_Databricks_Spark_Steam_Games.py      # Mismo notebook en formato Databricks Source (.py)
├── INFORME_TP7.md                           # Informe final con metodología, métricas y conclusiones
├── README.md                                # Guía de ejecución en Databricks y GitHub
├── graficos/                                # Gráficos generados con los datos reales
│   ├── 01_evolucion_anual.png
│   ├── 02_top10_generos.png
│   ├── 03_rango_precios.png
│   ├── 04_plataformas_os.png
│   └── 05_top_publishers.png
└── games.csv                                # Dataset fuente (no subir a GitHub por tamaño > 100 MB)
```

## Cómo ejecutar el notebook en Databricks Free Edition

1. **Crear cuenta gratuita:** Ingresar a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) y crear el workspace.
2. **Subir el dataset `games.csv` a un Volume de Unity Catalog:**
   - Ir al menú lateral **Catalog** → `workspace` → `default`.
   - Crear un Volume llamado `tp7_steam` (**Create → Volume**).
   - Subir `games.csv` dentro del volumen para que quede en:
     `/Volumes/workspace/default/tp7_steam/games.csv`
   *(Nota: `games.csv` pesa ~383 MB; Unity Catalog Volumes permite subir archivos grandes vía navegador sin problemas).*
3. **Importar el notebook:**
   - Ir a **Workspace** → clic en **Import**.
   - Seleccionar `TP7_Databricks_Spark_Steam_Games.ipynb` (o el archivo `.py`).
4. **Asociar cómputo y ejecutar:**
   - En la esquina superior derecha del notebook, seleccionar **Connect → Serverless** (o el clúster creado).
   - Ejecutar todas las celdas en orden (**Run all**). Si subiste `games.csv` a otra ruta, solo modificá el parámetro `CSV_PATH` en la celda de configuración.

## Cómo subir el proyecto a GitHub (Etapa 6 opcional)

Como `games.csv`, `games.json` y `archive.zip` superan el límite de 100 MB de GitHub, asegurate de excluirlos con un `.gitignore`:

```bash
git init
git add TP7_Databricks_Spark_Steam_Games.ipynb TP7_Databricks_Spark_Steam_Games.py INFORME_TP7.md README.md graficos/ .gitignore
git commit -m "TP7: Pipeline ETL con Databricks, Apache Spark y Delta Lake sobre Steam Games"
git branch -M main
git remote add origin https://github.com/<tu-usuario>/<tu-repositorio>.git
git push -u origin main
```

## Resumen de resultados clave

- **Corrección de ingesta:** Se corrigió el desfase de columnas causado por el encabezado `DiscountDLC count` (39 nombres vs. 40 columnas reales) mediante un `StructType` explícito de 40 campos.
- **Limpieza y Delta Lake:** De `125.855` filas crudas se obtuvieron `125.854` registros limpios guardados en la tabla Delta `steam_games_silver`, validando `100%` de integridad en conteos y sumas de control (`SUM(price) = $605.510,36`, `SUM(positive) = 128.143.307`).
- **Insights:** Crecimiento de **98x** en lanzamientos anuales (2010–2025), predominio de juegos **Indie** (`82.884`) y segmento **Económico** (`69,0%`), mejor aprobación promedio en rango **Medio (`$10–$30`: `80,61%`)**, dominio de **Windows** (`99,97%`) y liderazgo absoluto de **Valve** en volumen de reseñas (`16,85M`).
