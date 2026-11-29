# Pipeline Big Data: Análisis de la Brecha Digital (OSIPTEL & INEI)

Pipeline batch distribuido de Big Data para la ingesta, limpieza, integración analítica y modelado predictivo de la penetración de internet fijo, mandatos y reportes regulatorios de **OSIPTEL** e indicadores socioeconómicos TIC del **INEI (ENAHO)**. Desarrollado e implementado sobre **Hadoop HDFS**, **Apache Spark (PySpark en clúster YARN)** y **JupyterLab**.

---

## 👥 Equipo del Proyecto

| Integrante | Rol |
|---|---|
| **Sinacay Nuñez, Benjamin** | Coordinación |
| **Casanova Chumpitaz, Angel Francisco** | Análisis y modelado |
| **León García, Axel Erico** | Análisis y modelado |
| **Carruitero Ortiz, Soraya Del Pilar** | Calidad y documentación |
| **Medina Sixce, Darli Manuel** | Ingeniería de datos |

---

## 🏗️ Arquitectura y Diagrama del Pipeline

El siguiente diagrama detalla la arquitectura de extremo a extremo: fuentes multiformato (estructurada y no estructuradas), orquestación secuencial e idempotente, almacenamiento distribuido en el Data Lake (HDFS) y respaldo local organizados por capas (**Raw**, **Silver**, **Gold**), auditoría de evidencias, benchmarks de rendimiento/escalabilidad y explotación analítica con modelo predictivo base.

```mermaid
flowchart TD
    subgraph Fuentes["0. Fuentes de Datos Originales"]
        GDrive["Google Drive (ZIP Remoto)<br>• XLSX Conexiones Fijas OSIPTEL (141,106 filas)<br>• PDFs Mandatos de Infraestructura OSIPTEL (142 docs)<br>• PDFs Reportes Estadísticos OSIPTEL (103 docs)<br>• PDFs Informes Técnicos TIC - ENAHO INEI (89 docs)"]
    end

    subgraph Orquestador["Orquestador Central: run_pipeline.py"]
        direction TB

        subgraph Fase1["FASE 1: RAW / INGESTIÓN"]
            D1["<b>download_raw.py</b><br><code>download_raw_data()</code><br>Descarga con gdown, descompresión<br>y limpieza en staging local"]
            D2["<b>ingest_osiptel.py</b><br><code>ingest_osiptel_sources()</code><br>Transferencia en lotes a HDFS<br>y generación de manifest.json"]
        end

        subgraph Fase2["FASE 2: SILVER / ESTANDARIZACIÓN Y CALIDAD"]
            P1["<b>parse_to_silver.py</b><br><code>process_general_silver()</code><br>• Lectura binaria Spark/YARN de PDFs<br>• Metadatos estructurados en HDFS"]
            P2["<b>parse_inei_to_silver.py</b><br><code>process_inei_silver()</code><br>• Extracción regex del Cuadro N° 1 (pypdf)<br>• 44 trimestres ENAHO (2014–2024)"]
            P3["<b>parse_regulatory_to_silver.py</b><br><code>process_regulatory_silver()</code><br>• Extracción de expedientes (142 mandatos)<br>• Clasificación temática (103 reportes)<br>• Métricas agregadas por año"]
            P4["<b>parse_conexiones_to_silver.py</b><br><code>process_conexiones_silver()</code><br>• Normalización NFKD y tipado Spark<br>• Cuarentena de nulos críticos (201 filas)<br>• Deduplicación exacta (2,486 eliminados)<br>• Detección IQR de atípicos (20,271)<br>• Particionado Hive Snappy por anio"]
        end

        subgraph Fase3["FASE 3: GOLD / MODELADO E INTEGRACIÓN"]
            G1["<b>integrate_gold.py</b><br><code>build_gold_dataset()</code><br>• Filtrado de stock a cierre de trimestre<br>• Cruce multifuente (OSIPTEL + INEI + Regulatorio)<br>• Cálculo de adopción FTTH (% fibra)<br>• Persistencia HDFS y réplica local"]
        end
    end

    subgraph DataLake["Data Lake Distribuido (HDFS) y Almacenamiento Local"]
        HDFS_Raw[("<b>HDFS /data/raw/</b><br>• conexiones_internet_fijo/ (1 XLSX)<br>• osiptel_pdfs/ (142 PDFs)<br>• reportes_osiptel/ (103 PDFs)<br>• dataset_inei/ (89 PDFs)")]
        HDFS_Silver[("<b>Capa Silver (HDFS y data/silver/)</b><br>• conexiones_internet_fijo.parquet (138,419)<br>• inei_indicadores.parquet (44 trimestres)<br>• osiptel_mandatos_detalle/metricas.parquet (142)<br>• osiptel_reportes_detalle/metricas.parquet (103)<br>• osiptel_textos_limpios / reportes_limpios.parquet")]
        HDFS_Quarantine[("<b>HDFS Cuarentena</b><br>/data/silver/conexiones_rechazados.parquet<br>(201 registros con nulos críticos)")]
        Local_Gold[("<b>Capa Gold Analítica</b><br>HDFS: /data/gold/brecha_digital_consolidada.parquet<br>Local: data/gold/brecha_digital_osiptel.parquet<br>(1,177 registros × 15 columnas)")]
        Evidencias[("<b>Auditoría y Evidencias (evidence/)</b><br>• perfil_datos.md<br>• reporte_conexiones.json<br>• reporte_inei.json<br>• reporte_regulatorio.json<br>• reporte_gold.json<br>• reporte_escalabilidad.json<br>• reporte_escalabilidad_pdf.json")]
    end

    subgraph Benchmarks["Optimización y Escalabilidad (scripts/)"]
        B1["<b>benchmark_opt.py</b><br>• Shuffle Partitions (200 → 8): <b>+76.59%</b><br>• Partition Pruning por anio: <b>+18.85%</b>"]
        B2["<b>test_scalability.py</b><br>• 1x: 138k filas (9.55 s)<br>• 10x: 1.38M filas (4.80 s)<br>• 100x: 13.84M filas (10.35 s)<br>Throughput: 1.34M filas/s"]
        B3["<b>test_unstructured_scalability.py</b><br>• 1x: 6 PDFs / 126 págs (0.70 s)<br>• 10x: 60 PDFs / 1,260 págs (9.25 s)<br>• 100x: 600 PDFs / 12,600 págs (90.68 s)<br>Throughput: 6.62 PDFs/s"]
    end

    subgraph Consumo["FASE 4: CONSUMO Y EXPLOTACIÓN ANALÍTICA"]
        Jupyter["<b>01_analisis_brecha_digital_gold.ipynb</b><br><i>JupyterLab (:8888)</i><br>• <b>Autocarga y Self-Healing</b> (dispara pipeline si falta Gold)<br>• <b>EDA Multivariado:</b> 4 gráficos (FTTH, ranking, competencia, INEI)<br>• <b>Correlación Oferta-Demanda:</b> r = 0.9458<br>• <b>Modelo Predictivo Base:</b> Regresión Lineal OLS (R² = 0.5790, MAE = 17.41%)"]
    end

    %% Flujo de datos
    GDrive --> D1
    D1 --> D2
    D2 --> HDFS_Raw
    HDFS_Raw --> P1
    HDFS_Raw --> P2
    HDFS_Raw --> P3
    HDFS_Raw --> P4
    P1 --> HDFS_Silver
    P2 --> HDFS_Silver
    P2 --> Evidencias
    P3 --> HDFS_Silver
    P3 --> Evidencias
    P4 --> HDFS_Silver
    P4 --> HDFS_Quarantine
    P4 --> Evidencias
    HDFS_Silver --> G1
    G1 --> Local_Gold
    G1 --> Evidencias
    Local_Gold --> Jupyter

    %% Benchmarks y validaciones
    HDFS_Silver -.-> B1
    HDFS_Silver -.-> B2
    HDFS_Raw -.-> B3
    B2 -.-> Evidencias
    B3 -.-> Evidencias
```

---

## 📁 Estructura del Repositorio

```text
bigdata-osiptel-brecha-digital/
├── run_pipeline.py                          # Orquestador central (Raw → Silver → Gold)
├── requirements.txt                         # Dependencias de Python
├── README.md                                # Documentación principal del proyecto
├── docs/
│   └── configuracion_entorno.md             # Guía de instalación VM Debian + Hadoop + Spark + JupyterLab
├── src/
│   ├── ingestion/
│   │   ├── download_raw.py                  # Descarga desde Google Drive y staging local
│   │   └── ingest_osiptel.py                # Carga a HDFS (/data/raw/) y generación de manifest.json
│   └── processing/
│       ├── parse_to_silver.py               # Indexación distribuida de metadatos PDF en Spark/YARN
│       ├── parse_inei_to_silver.py          # Extracción de series trimestrales ENAHO desde PDFs INEI
│       ├── parse_regulatory_to_silver.py    # Extracción de métricas de mandatos y reportes OSIPTEL
│       ├── parse_conexiones_to_silver.py    # Limpieza, cuarentena, deduplicación e IQR del XLSX
│       └── integrate_gold.py                # Agregación trimestral y cruce multifuente hacia Capa Gold
├── scripts/
│   ├── benchmark_opt.py                     # Benchmark de Shuffle Partitions y Partition Pruning
│   ├── test_scalability.py                  # Prueba de escalabilidad estructurada (1x, 10x, 100x)
│   └── test_unstructured_scalability.py     # Prueba de escalabilidad no estructurada de PDFs (1x–100x)
├── notebooks/
│   └── 01_analisis_brecha_digital_gold.ipynb # Auditoría, EDA multivariado y modelo predictivo base
├── data/
│   ├── manifest.json                        # Catálogo de ingesta de los 4 datasets
│   ├── raw/                                 # Staging local (XLSX base; PDFs ignorados en Git)
│   └── gold/                                # Copia local Parquet de Capa Gold (generada al ejecutar)
├── evidence/
│   ├── perfil_datos.md                      # Perfilamiento exploratorio inicial de fuentes crudas
│   ├── reporte_conexiones.json              # Auditoría de calidad de conexiones (Silver)
│   ├── reporte_inei.json                    # Auditoría de extracción ENAHO (Silver)
│   ├── reporte_regulatorio.json             # Auditoría de mandatos y reportes (Silver)
│   ├── reporte_gold.json                    # Auditoría de consolidación (Gold)
│   ├── reporte_escalabilidad.json           # Resultados de escalabilidad estructurada
│   └── reporte_escalabilidad_pdf.json       # Resultados de escalabilidad no estructurada
└── config/                                  # Directorio reservado para configuraciones del entorno
```

---

## ⚙️ Módulos del Pipeline y Funcionalidad por Archivo

El script [`run_pipeline.py`](run_pipeline.py) opera como el **orquestador central** del proyecto. Ejecuta de forma determinista, modular e idempotente las 3 fases del procesamiento distribuido:

### 1. Ingesta y Staging (Fase Raw)
* **[`src/ingestion/download_raw.py`](src/ingestion/download_raw.py) (`download_raw_data`):**
  * Descarga el paquete de fuentes crudas desde Google Drive mediante `gdown`.
  * Descomprime y normaliza en el staging local (`data/raw/datos/`), depurando metadatos de macOS (`__MACOSX`, `.DS_Store`, `._*`).
  * Implementa control de persistencia idempotente (omite la descarga si ya existen los archivos locales).
* **[`src/ingestion/ingest_osiptel.py`](src/ingestion/ingest_osiptel.py) (`ingest_osiptel_sources`):**
  * Transfiere en lotes los 4 datasets originales hacia HDFS (`/data/raw/conexiones_internet_fijo/`, `/data/raw/osiptel_pdfs/`, `/data/raw/dataset_inei/`, `/data/raw/reportes_osiptel/`).
  * Genera el catálogo de auditoría [`data/manifest.json`](data/manifest.json) con metadatos de origen/destino, conteo y listado completo de los archivos ingeridos (1 XLSX y 334 PDFs en total).

### 2. Procesamiento, Limpieza y Calidad (Fase Silver)
* **[`src/processing/parse_to_silver.py`](src/processing/parse_to_silver.py) (`process_general_silver`):**
  * Módulo distribuido en PySpark sobre YARN que lee los PDFs de HDFS en formato `binaryFile`, filtra contra el manifiesto y persiste metadatos estructurados en `/data/silver/osiptel_textos_limpios.parquet` (mandatos) y `/data/silver/osiptel_reportes_limpios.parquet` (reportes estadísticos).
* **[`src/processing/parse_inei_to_silver.py`](src/processing/parse_inei_to_silver.py) (`process_inei_silver`):**
  * Extrae mediante `pypdf` y expresiones regulares las tablas trimestrales del *Cuadro N° 1* de 4 informes técnicos clave de la encuesta ENAHO (serie 2014–2024: **44 trimestres** nacionales).
  * Extrae 5 indicadores (`internet_pct`, `computadora_pct`, `telefonia_fija_pct`, `telefonia_movil_pct`, `tv_cable_pct`), deduplica por `(anio, trimestre)` conservando la versión más reciente, guarda en `data/silver/inei_indicadores.parquet`, sincroniza en HDFS (`/data/silver/inei_indicadores.parquet`) y genera [`evidence/reporte_inei.json`](evidence/reporte_inei.json).
* **[`src/processing/parse_regulatory_to_silver.py`](src/processing/parse_regulatory_to_silver.py) (`process_regulatory_silver`):**
  * Procesa los **142 PDFs** de mandatos de compartición de infraestructura (2018–2026) extrayendo año y número de expediente con `pypdf`, y los **103 PDFs** de reportes estadísticos de mercado (2013–2025) clasificándolos por tema de supervisión.
  * Genera las tablas de detalle y agregación anual en `data/silver/` (`osiptel_mandatos_detalle.parquet`, `osiptel_mandatos_metricas.parquet`, `osiptel_reportes_detalle.parquet`, `osiptel_reportes_metricas.parquet`) y exporta [`evidence/reporte_regulatorio.json`](evidence/reporte_regulatorio.json).
* **[`src/processing/parse_conexiones_to_silver.py`](src/processing/parse_conexiones_to_silver.py) (`process_conexiones_silver`):**
  * Procesa el dataset estructurado principal de internet fijo (**141,106 registros crudos**, dic. 1999 – mar. 2026).
  * **Normalización Textual y Tipado:** Estandariza textos con NFKD (mayúsculas y sin tildes), separa prefijos de código en `tecnologia` y `rango_velocidad`, y aplica esquema explícito `StructType` en Spark.
  * **Control de Calidad y Cuarentena:** Aísla **201 filas** con nulos en campos críticos (`mes`, `empresa`, `departamento` o `conexiones`) en `/data/silver/conexiones_rechazados.parquet` con su `motivo_rechazo`.
  * **Deduplicación y Conflictos:** Elimina **2,486 duplicados exactos** y audita **1,264 conflictos de clave** sin pérdida de datos.
  * **Detección de Atípicos (IQR):** Marca **20,271 registros** con volúmenes extremos por `(empresa, tecnologia)` mediante `es_atipico = True` sin eliminarlos.
  * **Particionado Hive:** Persiste **138,419 filas válidas** en HDFS particionadas por `anio` con compresión Snappy y genera [`evidence/reporte_conexiones.json`](evidence/reporte_conexiones.json).

### 3. Modelado e Integración Analítica (Fase Gold)
* **[`src/processing/integrate_gold.py`](src/processing/integrate_gold.py) (`build_gold_dataset`):**
  * **Tratamiento Stock vs. Flujo:** Filtra exclusivamente los meses de cierre de trimestre (`03`, `06`, `09`, `12`) para evitar triplicar abonados acumulados en el trimestre.
  * **Agregación y Feature Engineering:** Consolida por `(anio, trimestre, departamento)` calculando `total_conexiones`, `conexiones_fibra_optica`, `conexiones_cablemodem`, `pct_fibra_optica` y `total_operadoras_activas`.
  * **Cruce Multifuente (4 fuentes):** Aplica `LEFT JOIN` con los indicadores trimestrales del INEI por `(anio, trimestre)` y con las métricas anuales de mandatos y reportes de OSIPTEL por `anio`, etiquetando `estado_integracion` (`CONSOLIDADO_TOTAL_MULTI_FUENTE` / `SIN_DATO_INEI`).
  * **Persistencia:** Escribe la Capa Gold en HDFS (`/data/gold/brecha_digital_consolidada.parquet`, Snappy particionado por `anio`), genera la copia local en `data/gold/brecha_digital_osiptel.parquet` (**1,177 registros × 15 columnas**, 28 departamentos, 15 años) y exporta [`evidence/reporte_gold.json`](evidence/reporte_gold.json).

### 4. Scripts de Rendimiento y Escalabilidad (`scripts/`)
* **[`scripts/benchmark_opt.py`](scripts/benchmark_opt.py):** Compara experimentalmente en Spark `spark.sql.shuffle.partitions` (200 por defecto vs. 8 ajustadas al clúster) y la lectura con *Partition Pruning* por `anio`.
* **[`scripts/test_scalability.py`](scripts/test_scalability.py):** Evalúa la escalabilidad del flujo analítico estructurado sobre réplicas **1x** (138k), **10x** (1.38M) y **100x** (13.84M filas) en HDFS, limpiando los archivos temporales al concluir.
* **[`scripts/test_unstructured_scalability.py`](scripts/test_unstructured_scalability.py):** Evalúa la escalabilidad de extracción no estructurada con una muestra balanceada de 2 PDFs por fuente (**1x = 6**, **10x = 60**, **100x = 600 PDFs**).

### 5. Consumo Analítico y Modelo Predictivo (`notebooks/`)
* **[`notebooks/01_analisis_brecha_digital_gold.ipynb`](notebooks/01_analisis_brecha_digital_gold.ipynb):**
  * **Autocarga y Self-Healing:** Detecta dinámicamente el directorio raíz del repositorio y, si falta la Capa Gold local, ejecuta automáticamente `run_pipeline.py`.
  * **Auditoría y KPIs Nacionales:** Resume las métricas de calidad Silver/Gold e indicadores macro (al 2026-T1: **4,135,995** conexiones fijas totales, **3,414,062** en fibra óptica y **82.55%** de penetración FTTH).
  * **EDA Multivariado (4 gráficos):** Transición tecnológica trimestral (Fibra vs. Cablemódem), ranking departamental de brecha digital, relación entre competencia de operadoras y adopción de fibra, y convergencia oferta OSIPTEL vs. demanda de hogares INEI ($r = 0.9458$).
  * **Modelo Predictivo Base:** Regresión lineal multivariada (`scikit-learn`) para predecir `pct_fibra_optica` ($R^2 = 0.5790$, $\text{MAE} = 17.41\%$).

---

## 📊 Matriz de Capas del Data Lake

| Capa | Ruta en HDFS / Local | Formato | Particionamiento | Registros / Volumen | Rol en la Arquitectura |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Raw** | `hdfs:///data/raw/conexiones_internet_fijo/` | XLSX | Directorio | 1 archivo (141,106 filas) | Ingesta cruda inmutable de conexiones fijas OSIPTEL (1999–2026). |
| **Raw** | `hdfs:///data/raw/osiptel_pdfs/` | PDF | Directorio | 142 archivos | Mandatos de compartición de infraestructura OSIPTEL (2018–2026). |
| **Raw** | `hdfs:///data/raw/reportes_osiptel/` | PDF | Directorio | 103 archivos | Reportes estadísticos y notas de supervisión OSIPTEL (2013–2025). |
| **Raw** | `hdfs:///data/raw/dataset_inei/` | PDF | Directorio | 89 archivos | Informes técnicos TIC de la encuesta ENAHO - INEI. |
| **Silver** | `hdfs:///data/silver/conexiones_internet_fijo.parquet` | Parquet Snappy | `anio` (Hive) | 138,419 filas | Conexiones limpias, normalizadas, deduplicadas y con marca IQR. |
| **Silver** | `hdfs:///data/silver/conexiones_rechazados.parquet` | Parquet Snappy | Ninguno | 201 filas | **Cuarentena:** Registros aislados con nulos en campos críticos. |
| **Silver** | `hdfs:///data/silver/inei_indicadores.parquet`<br>`data/silver/inei_indicadores.parquet` | Parquet | Ninguno | 44 trimestres | Serie histórica trimestral nacional ENAHO (2014–2024, 5 indicadores TIC). |
| **Silver** | `data/silver/osiptel_mandatos_detalle.parquet`<br>`data/silver/osiptel_mandatos_metricas.parquet` | Parquet | Ninguno | 142 docs / 9 años | Expedientes de mandatos y métricas regulatorias agregadas por año. |
| **Silver** | `data/silver/osiptel_reportes_detalle.parquet`<br>`data/silver/osiptel_reportes_metricas.parquet` | Parquet | Ninguno | 103 docs / 12 años | Clasificación temática de reportes y conteos anuales de supervisión. |
| **Silver** | `hdfs:///data/silver/osiptel_textos_limpios.parquet`<br>`hdfs:///data/silver/osiptel_reportes_limpios.parquet` | Parquet | Ninguno | 142 + 103 docs | Metadatos binarios indexados en Spark/YARN para trazabilidad documental. |
| **Gold** | `hdfs:///data/gold/brecha_digital_consolidada.parquet`<br>`data/gold/brecha_digital_osiptel.parquet` | Parquet Snappy | `anio` (Hive) | 1,177 registros × 15 cols | **Capa Analítica Consolidada:** Cruce trimestral departamental de las 4 fuentes. |

---

## ⚡ Resultados Empíricos de Rendimiento y Escalabilidad

Mediciones ejecutadas sobre el clúster en la Máquina Virtual Debian (ver guía de entorno en [`docs/configuracion_entorno.md`](docs/configuracion_entorno.md) y perfil de datos en [`evidence/perfil_datos.md`](evidence/perfil_datos.md)):

### 1. Optimizaciones en Apache Spark ([`scripts/benchmark_opt.py`](scripts/benchmark_opt.py))
* **Shuffle Partitions (200 → 8 particiones):** Reducción de tiempo de **2.771 s** a **0.649 s** → **+76.59% de aceleración** al eliminar sobrecarga de planificación y contención de hilos.
* **Partition Pruning (Lectura particionada por `anio`):** Reducción de tiempo de **0.764 s** a **0.620 s** → **+18.85% de mejora** al consultar únicamente la partición del año requerido.

### 2. Prueba de Escalabilidad Estructurada ([`evidence/reporte_escalabilidad.json`](evidence/reporte_escalabilidad.json))
| Factor | Registros Evaluados | Tiempo de Procesamiento | Throughput | Comportamiento |
| :---: | :---: | :---: | :---: | :--- |
| **1x** | 138,419 filas | 9.55 s | 14,495 filas/s | Calentamiento inicial de JVM y Catalyst Optimizer. |
| **10x** | 1,384,190 filas | 4.80 s | 288,367 filas/s | Procesamiento vectorizado en memoria distribuida. |
| **100x** | **13,841,900 filas** | **10.35 s** | **1,337,340 filas/s** | **Escalabilidad de alto rendimiento** en Spark. |

### 3. Prueba de Escalabilidad No Estructurada ([`evidence/reporte_escalabilidad_pdf.json`](evidence/reporte_escalabilidad_pdf.json))
| Factor | Documentos PDF | Páginas Procesadas | Tiempo de Extracción | Throughput |
| :---: | :---: | :---: | :---: | :---: |
| **1x** | 6 PDFs base | 126 páginas | 0.70 s | 8.61 PDFs/s (180.9 págs/s) |
| **10x** | 60 PDFs | 1,260 páginas | 9.25 s | 6.49 PDFs/s (136.2 págs/s) |
| **100x** | **600 PDFs** | **12,600 páginas** | **90.68 s** | **6.62 PDFs/s (139.0 págs/s)** |

---

## 📈 Resultados del Modelo Predictivo Base (Baseline Model)

Entrenado en el notebook [`notebooks/01_analisis_brecha_digital_gold.ipynb`](notebooks/01_analisis_brecha_digital_gold.ipynb) bajo partición **80% Train / 20% Test** con Regresión Lineal OLS:

* **Variable Objetivo ($y$):** Tasa departamental de adopción de fibra óptica (`pct_fibra_optica`).
* **Variables Predictoras ($X$):** `anio_num`, `trimestre`, `total_operadoras_activas`, `total_conexiones`.
* **Métricas de Evaluación:**
  * **$R^2$ (Coeficiente de Determinación):** **0.5790** (57.90% de la varianza explicada).
  * **MAE (Error Absoluto Medio):** **17.41%**.
  * **RMSE (Raíz del Error Cuadrático Medio):** **20.81%**.
* **Hallazgo Clave:** Controlando por año, trimestre y volumen total de conexiones, cada operadora activa adicional en un departamento se asocia con un incremento de **+0.93 puntos porcentuales** en la penetración de fibra óptica (`+0.934633`), respaldando el efecto procompetitivo de la regulación de compartición de infraestructura de OSIPTEL.
* **Hoja de Ruta para Unidad 2:** Migración a **Spark ML Pipelines** distribuidos (`VectorAssembler`, `StandardScaler`, `CrossValidator`) y modelos no lineales (**Random Forest Regressor** y **Gradient-Boosted Trees**).

---

## 🚀 Guía Rápida de Ejecución

> Para la configuración paso a paso de la máquina virtual Debian 12, Java 11 (Temurin), Hadoop 3.3.6, Spark 3.5.1 y JupyterLab, consulta [`docs/configuracion_entorno.md`](docs/configuracion_entorno.md).

### 1. Activar entorno virtual e instalar dependencias
```bash
source ~/venv-bd/bin/activate
pip install -r requirements.txt
# Paquetes adicionales usados por los parsers PDF y el notebook analítico
pip install pypdf scikit-learn jupyterlab
```

### 2. Iniciar servicios del clúster Hadoop
```bash
start-dfs.sh
start-yarn.sh
jps  # Debe listar: NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager
```

### 3. Ejecutar el Pipeline de Datos
```bash
# Modo idempotente (aprovecha capas y reportes existentes)
python run_pipeline.py

# Modo forzado (reprocesamiento total de Raw, Silver y Gold)
python run_pipeline.py --force
```

### 4. Ejecutar Benchmarks de Optimización y Escalabilidad
```bash
# Optimización de Shuffle y Partition Pruning
python scripts/benchmark_opt.py

# Escalabilidad estructurada (hasta 13.84M filas)
python scripts/test_scalability.py

# Escalabilidad no estructurada (hasta 600 PDFs)
python scripts/test_unstructured_scalability.py
```

### 5. Iniciar JupyterLab y Explorar el Notebook
```bash
jupyter lab --ip=0.0.0.0 --port=8888 --no-browser
```
Abre `http://localhost:8888` en tu navegador y ejecuta [`notebooks/01_analisis_brecha_digital_gold.ipynb`](notebooks/01_analisis_brecha_digital_gold.ipynb).
