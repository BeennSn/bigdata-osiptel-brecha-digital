# Big Data y Analítica de Datos — OSIPTEL & INEI

**Monitoreo de la brecha digital y evolución de los servicios de internet fijo en el Perú**

![Hadoop](https://img.shields.io/badge/Hadoop-HDFS_3.5.0-FFCC00) ![Spark](https://img.shields.io/badge/Apache_Spark-4.3.0-E25A1C) ![Python](https://img.shields.io/badge/Python-3.11-3776AB) ![OCI](https://img.shields.io/badge/Oracle_Cloud-OCI-F80000) ![Parquet](https://img.shields.io/badge/Almacenamiento-Parquet-2369AC)

Proyecto académico de la Universidad Privada Antenor Orrego (UPAO) — Ingeniería de Computación y Sistemas, asignatura Big Data y Analítica de Datos, periodo 2026-20.

La solución implementa un pipeline batch para ingerir, verificar, transformar y analizar datos públicos de OSIPTEL e INEI. Integra un Data Lake en Hadoop HDFS, procesamiento con Apache Spark, un modelo predictivo de conexiones fijas y una capa de consumo dimensional que alimenta el dashboard **OSIPTEL NEXUS**.

El proyecto evolucionó desde un entorno de desarrollo on-premise con Debian, VirtualBox y YARN hacia un despliegue compartido en Oracle Cloud Infrastructure (OCI), con almacenamiento distribuido e inferencia y consumo mediante Spark Standalone. El objetivo es apoyar la identificación de cambios en el mercado, la transición tecnológica y el seguimiento de las diferencias territoriales y de acceso a internet en los hogares.

## Contenido

- [Equipo](#equipo-del-proyecto)
- [Objetivos y alcance](#objetivos-y-alcance)
- [Fuentes de datos](#fuentes-de-datos)
- [Arquitectura](#arquitectura-de-la-solución)
- [Ingeniería de datos](#ingeniería-de-datos)
- [Analítica y Machine Learning](#analítica-y-machine-learning)
- [Modelo dimensional y KPIs](#modelo-dimensional-y-kpis)
- [Dashboard](#dashboard-osiptel-nexus)
- [Rendimiento y validación](#rendimiento-y-validación)
- [Estructura y documentación](#estructura-del-repositorio)
- [Guía de ejecución](#guía-de-ejecución)
- [Gobierno y alcance técnico](#gobierno-seguridad-y-alcance-técnico)

## Equipo del proyecto

| Integrante | Rol | Contribución |
|---|---|---|
| Sinacay Nuñez, Benjamin | Coordinación | Planificación, riesgos, decisiones técnicas e integración de entregables. |
| Medina Sixce, Darli Manuel | Ingeniería de datos | Entorno on-premise, ingesta inicial, Silver/Gold, calidad y benchmarks de escalabilidad. |
| Casanova Chumpitaz, Angel Francisco | Ingeniería de datos | Migración a OCI, Bronze versionado, Gold histórico, mart documental e interfaz web. |
| León García, Axel Erico | Análisis y modelado | EDA, validación temporal, Random Forest, constelación dimensional, KPIs, migración de inferencia y consumo a Spark Standalone. |
| Carruitero Ortiz, Soraya Del Pilar | Calidad y documentación | Reglas de calidad, trazabilidad, gobernanza y documentación técnica. |

## Objetivos y alcance

**Objetivo general:** implementar una solución Big Data reproducible que transforme fuentes institucionales heterogéneas en productos analíticos verificables y estimaciones trimestrales de conexiones fijas por territorio, como apoyo a estudios y decisiones de seguimiento regulatorio.

- Consolidar las fuentes mediante un pipeline por lotes con controles de calidad, versiones y trazabilidad.
- Analizar la evolución del stock de conexiones, la composición tecnológica y las diferencias de acceso a internet en hogares, respetando la granularidad de cada fuente.
- Evaluar modelos predictivos con partición cronológica y publicar indicadores y estimaciones mediante un dashboard integrado.

La solución es un prototipo académico basado en datos públicos; no constituye un sistema oficial de OSIPTEL ni acredita decisiones regulatorias adoptadas por la institución.

## Fuentes de datos

| ID | Fuente | Formato | Inventario ingerido | Uso |
|---|---|---|---:|---|
| F1 | [Conexiones de internet fijo — OSIPTEL](https://www.datosabiertos.gob.pe/dataset/cantidad-de-conexiones-de-internet-fijo-mensual-osiptel) | XLSX | 141 106 filas | Histórico nacional, territorial y predicción. |
| F2 | [Mandatos y actos regulatorios — OSIPTEL](https://www.osiptel.gob.pe/portal-de-operadoras/mandatos/) | PDF | 142 archivos | Contexto documental y menciones verificadas. |
| F3 | [Reportes estadísticos — OSIPTEL](https://www.gob.pe/institucion/osiptel/colecciones/1377-reporte-estadistico) | PDF | 103 archivos | Cifras estadísticas contextualizadas. |
| F4 | [Boletines TIC en hogares — INEI](https://m.inei.gob.pe/bibliotecavirtual/boletines/tecnologias-de-la-informacion-tic/1/) | PDF | 89 archivos | Indicadores de acceso a internet en hogares por ámbito. |

**Inventario de referencia:** 1 XLSX y 334 PDF (335 archivos), aproximadamente 409 MB de fuentes originales. F1 abarca diciembre de 1999 a marzo de 2026, con periodicidad irregular en el histórico inicial. El inventario de documentos efectivamente ingeridos es el que se utiliza para los conteos del pipeline.

El stock de conexiones fijas y el porcentaje de hogares con internet son medidas diferentes. Los indicadores del INEI no se imputan a departamentos cuando su desagregación no lo permite.

## Arquitectura de la solución

### Arquitectura final en OCI

```mermaid
flowchart LR
    F1["F1 · OSIPTEL<br/>Conexiones XLSX"]
    F234["F2–F4 · OSIPTEL e INEI<br/>Documentos PDF"]
    subgraph OCI["Oracle Cloud Infrastructure · Ubuntu ARM64"]
        direction LR
        ING["Ingesta batch<br/>Staging y SHA-256"]
        subgraph HDFS["Hadoop HDFS 3.5.0"]
            direction TB
            NN["NameNode"]
            DN1["DataNode 1"]
            DN2["DataNode 2"]
            DN3["DataNode 3"]
            NN -.-> DN1
            NN -.-> DN2
            NN -.-> DN3
            RAW[("Bronze / Raw")]
            SIL[("Silver versionado")]
            GOLD[("Gold F1<br/>Nacional y territorial")]
            MART[("Mart documental<br/>F2–F4")]
            RF[("Modelo RF entrenado")]
            OUT[("Resultados Parquet<br/>12 tablas")]
        end
        ETL["Ingeniería de datos<br/>Calidad y transformación"]
        CUR["Extracción y cotejo<br/>documental"]
        DRIVER["Ejecutor Bash / spark-submit<br/>Driver"]
        subgraph SPARK["Spark Standalone 4.3.0"]
            direction TB
            SM["Spark Master"]
            W1["Worker 1"]
            W2["Worker 2"]
            W3["Worker 3"]
            SM --> W1
            SM --> W2
            SM --> W3
        end
        INF["Inferencia Random Forest"]
        CONS["Modelo dimensional y KPIs"]
        PUB["Validación y publicación JSON"]
        UI["OSIPTEL NEXUS<br/>Panel web :8767"]
        ING --> RAW
        RAW --> ETL --> SIL --> GOLD
        RAW --> CUR --> MART
        DRIVER -->|"Spark RPC :7077"| SM
        DRIVER --> INF
        GOLD --> INF
        RF --> INF
        INF --> CONS
        GOLD --> CONS
        MART -->|"F4 verificado"| CONS
        SPARK -.-> INF
        SPARK -.-> CONS
        CONS --> OUT
        CONS --> PUB --> UI
        MART -.->|"Consulta documental"| UI
    end
    F1 --> ING
    F234 --> ING
    DEV["Desarrollo local · Debian / Jupyter<br/>EDA, entrenamiento y evaluación"]
    DEV -.->|"Artefacto entrenado"| RF
    USR["Usuario autorizado<br/>Navegador"]
    UI -->|"Túnel SSH / HTTP local"| USR
```

Las flechas representan el flujo lógico de datos y ejecución. NameNode y DataNodes sustentan el almacenamiento HDFS; Spark Master coordina recursos y los Workers alojan ejecutores. Las operaciones de inferencia y consumo leen y escriben en HDFS mediante Spark.

### Evolución del entorno

| Componente | Hito 1: on-premise | Versión final: OCI |
|---|---|---|
| Anfitrión | Windows + VirtualBox, VM Debian 12 | Una instancia Ubuntu 20.04 ARM64, Docker Compose |
| Hadoop HDFS | 3.3.6; un DataNode | 3.5.0; un NameNode y tres DataNodes |
| Spark | 3.5.1; YARN | 4.3.0; Standalone para la analítica |
| Recursos de analítica | Entorno local de experimentación | Un Master y tres Workers |
| Modelo predictivo | Regresión lineal inicial de porcentaje de fibra | Random Forest de variación de conexiones |
| Consumo | JupyterLab / notebooks | Parquet, JSON y dashboard OSIPTEL NEXUS |

En OCI, cada Worker ofrece un núcleo lógico y 1024 MiB de memoria para ejecutores. Las aplicaciones analíticas utilizaron tres ejecutores, uno por Worker, con un núcleo y 512 MiB cada uno. El clúster anuncia tres núcleos en total y 3072 MiB de capacidad para ejecutores aportada por los Workers.

El entrenamiento y la experimentación se realizaron en Debian/Jupyter. La ejecución distribuida en OCI corresponde a la inferencia del modelo entrenado y a la capa de consumo. Los tres DataNodes y tres Workers son nodos lógicos en contenedores de una misma instancia, no máquinas físicas independientes.

## Ingeniería de datos

### 1. Ingesta y Bronze / Raw

La primera etapa utiliza un staging local, conserva los originales y registra los archivos en un manifiesto. El entorno on-premise emplea `download_raw.py`, `ingest_osiptel.py` y `run_pipeline.py`.

En OCI se implementó una ingesta reanudable con `ingest_da_oci.py`, comprobación SHA-256 del paquete y de los archivos almacenados en HDFS, bloqueo por corrida y cuarentena de copias incompletas. Las publicaciones se identifican mediante versiones inmutables y controles de integridad.

### 2. Silver y control de calidad

| Control aplicado a F1 | Resultado |
|---|---:|
| Filas originales | 141 106 |
| Duplicados exactos | 2 486 |
| Filas únicas después de deduplicar | 138 620 |
| Filas sin departamento | 201 |
| Filas únicas con departamento | 138 419 |
| Completitud territorial de Gold territorial | 100 % |

Conciliación: `141 106 = 138 419 + 2 486 + 201`.

Las 201 filas sin desagregación territorial se excluyen de la serie territorial, pero se conservan en la serie nacional de Gold v2. No se imputan departamentos ni se eliminan automáticamente valores extremos. En el Hito 1 se conservaron 1264 conflictos de clave y se marcaron 20 271 atípicos mediante IQR para auditoría.

Las transformaciones utilizan esquemas explícitos, normalización de textos, controles de no negatividad, deduplicación y persistencia en Parquet. Los documentos se procesan mediante extracción de texto y metadatos con referencia a archivo, página y SHA-256.

### 3. Gold histórico y mart documental

La versión final sustituye el Gold consolidado del Hito 1 (1177 filas) por productos separados según su granularidad. Las conexiones son una variable de stock: se selecciona el cierre trimestral para el análisis temporal, sin sumar los stocks de distintos meses.

| Producto final | Filas | Granularidad |
|---|---:|---|
| `osiptel_historico_nacional_f1` | 71 | Periodo nacional |
| `osiptel_historico_territorial_f1` | 129 225 | Periodo, territorio, operador, tecnología, segmento y velocidad |
| `f4_hogares_internet_narrativa_verificados` | 20 | Cinco trimestres × cuatro ámbitos geográficos |

El Gold histórico F1 utiliza la versión `v2_b6e4155ae58e8f9106d8`. El mart documental curado utiliza `v1_17b651ac372a96fb18fa` y contiene seis productos:

| Producto documental | Filas | Interpretación |
|---|---:|---|
| Menciones F2 verificadas | 287 | Menciones en documentos, no mandatos concedidos. |
| Cifras F3 contextualizadas | 12 | Valores con unidad y contexto verificados. |
| Indicadores F4 narrativos | 20 | Cifras de hogares utilizadas en analítica. |
| Series F4 separadas para revisión | 74 | Fuera del consumo de indicadores verificados. |
| Grupos F4 en conflicto | 102 | Excluidos de cifras validadas. |
| Comparación nacional F1–F4 | 5 | Comparación descriptiva; junio 2026 solo dispone de F4 en el snapshot analizado. |

### 4. Organización del Data Lake

| Zona | Ruta de referencia en OCI | Formato |
|---|---|---|
| Bronze / Raw | `/data/raw/` | XLSX, PDF, manifiestos |
| Silver | `/data/silver/` | Parquet versionado |
| Gold F1 nacional | `/data/gold/osiptel_historico_nacional_f1/` | Parquet |
| Gold F1 territorial | `/data/gold/osiptel_historico_territorial_f1/` | Parquet |
| Mart documental | `/data/mart_documental_curado/` | Parquet |
| Modelo operativo | `/user/spark/osiptel_analitica_cluster/models/random_forest_operativo/` | Spark MLlib PipelineModel |
| Resultados analíticos | `/user/spark/osiptel_analitica_cluster/results/` | Parquet por ejecución |

El factor de replicación de tres se verificó para el modelo y los resultados analíticos. No implica que todos los archivos originales del Data Lake tengan ese mismo factor.

## Analítica y Machine Learning

### Análisis exploratorio (EDA)

Se desarrollaron cinco visualizaciones sobre Gold F1 y el mart verificado F4: evolución nacional, variación interanual territorial, contribuciones por operador y tecnología, participación de fibra óptica y acceso en hogares por ámbito geográfico.

Hallazgos principales:

- Entre diciembre de 2025 y marzo de 2026, el stock nacional pasó de 4 379 544 a 4 135 995 conexiones (−5,56 %).
- Doce de las 25 unidades territoriales presentaron disminución interanual al cierre analizado. Ucayali registró −35,76 % en el último trimestre.
- WOW TEL S.A.C. / fibra óptica aportó una diferencia de −304 286 conexiones al cambio reportado; esto requiere revisión y no demuestra una pérdida efectiva de clientes.
- La fibra óptica representó 82,55 % del stock fijo en marzo de 2026. La categoría explícita aparece desde marzo de 2023 en el dataset; los periodos previos no se interpretan como ausencia de fibra.
- En junio de 2026, el acceso a internet en hogares de Lima Metropolitana fue 84,7 %, frente a 27,1 % en el ámbito rural: 57,6 puntos porcentuales de diferencia.

### Preparación del modelo predictivo

El objetivo definitivo es estimar la variación absoluta de conexiones fijas del siguiente trimestre para cada uno de los 24 departamentos y Callao. Se utilizan únicamente los datos de F1 para entrenar el modelo.

| Variable | Definición |
|---|---|
| `conexiones` | Stock observado en el corte t |
| `crecimiento_trimestral` | Stock(t) − stock(t−1) |
| `crecimiento_interanual` | Stock(t) − stock(t−4) |
| `variacion_objetivo` | Stock(t+1) − stock(t), etiqueta supervisada |
| Predicción de stock | max(0, stock(t) + variación predicha) |

Se obtuvieron 1025 observaciones territorio-trimestre (25 × 41 cortes, marzo de 2016 a marzo de 2026). Tras exigir los rezagos históricos y la etiqueta futura, quedaron 900 ejemplos supervisados.

| Conjunto | Periodos objetivo | Ejemplos |
|---|---|---:|
| Entrenamiento | Junio 2017 – diciembre 2023 | 675 |
| Validación | Marzo – diciembre 2024 | 100 |
| Prueba temporal | Marzo 2025 – marzo 2026 | 125 |

La partición cronológica reemplaza el reparto aleatorio 80/20 del modelo de fibra del Hito 1 y evita entrenar con cortes posteriores a los evaluados. La prueba es retrospectiva, pues parte del periodo fue observado durante el EDA.

### Selección del modelo

Comparación sobre el mismo conjunto de validación de 2024:

| Modelo | MAE (conexiones) | RMSE (conexiones) | WAPE |
|---|---:|---:|---:|
| Persistencia | 4 602,37 | 8 858,55 | 2,9813 % |
| Regresión lineal | 3 011,03 | 5 238,73 | 1,9505 % |
| **Random Forest A** | **2 682,68** | **5 124,83** | **1,7378 %** |
| Random Forest B | 2 844,16 | 5 703,08 | 1,8424 % |
| GBT A | 2 760,21 | 5 288,66 | 1,7880 % |
| GBT B | 3 618,03 | 6 898,49 | 2,3437 % |

Random Forest A fue seleccionado por su menor MAE, con 50 árboles, profundidad máxima 3 y semilla 42. Redujo el MAE de validación en 41,71 % frente a persistencia y 10,90 % frente a regresión lineal.

### Evaluación temporal

Los modelos entrenados seleccionados (Random Forest y regresión lineal) se reajustaron con entrenamiento y validación (775 ejemplos) antes de evaluar los 125 ejemplos de prueba.

| Modelo | MAE | RMSE | WAPE |
|---|---:|---:|---:|
| Persistencia | 4 919,67 | 7 867,73 | 2,91 % |
| Regresión lineal | 4 255,16 | 8 404,74 | 2,52 % |
| **Random Forest A** | **3 874,60** | 8 039,97 | **2,30 %** |

Random Forest obtuvo menor MAE y WAPE en prueba; persistencia registró menor RMSE. El corte de marzo de 2026 fue especialmente difícil (WAPE de RF: 8,06 %), y el error relativo fue superior al 10 % en Ucayali, Moquegua y Tumbes en el histórico de prueba. Un R² alto no equivale a un porcentaje de predicciones acertadas.

### Modelo operativo e inferencia

Se conserva el artefacto evaluado y un modelo operativo reajustado con las etiquetas disponibles hasta marzo de 2026. El modelo operativo `RF_A_operativo_c5cc727_v1` se almacena en HDFS y genera 25 estimaciones territoriales.

| Resultado nacional | Valor |
|---|---:|
| Corte observado | Marzo 2026 |
| Corte estimado | Junio 2026 |
| Conexiones observadas | 4 135 995 |
| Conexiones estimadas | 4 276 082 |
| Incremento estimado | 140 087 |
| Variación estimada | +3,39 % |

Apurímac (17,86 %) y Tumbes (16,34 %) presentan las mayores tasas estimadas; Lima (0,56 %) y Callao (1,01 %), las menores. La estimación se generó retrospectivamente desde el corte de marzo y no representa una cifra oficial confirmada de junio.

## Modelo dimensional y KPIs

La capa de consumo implementa una **constelación dimensional de cuatro tablas de hechos, ocho dimensiones y trece relaciones**. Se conservan las granularidades de los diferentes productos sin multiplicar registros mediante cruces incompatibles.

```mermaid
erDiagram
    dim_periodo ||--o{ fact_conexiones_nacional : periodo
    dim_periodo ||--o{ fact_conexiones_territorial : periodo
    dim_territorio ||--o{ fact_conexiones_territorial : territorio
    dim_operador ||--o{ fact_conexiones_territorial : operador
    dim_tecnologia ||--o{ fact_conexiones_territorial : tecnologia
    dim_segmento ||--o{ fact_conexiones_territorial : segmento
    dim_velocidad ||--o{ fact_conexiones_territorial : velocidad
    dim_periodo ||--o{ fact_hogares_internet : periodo
    dim_ambito ||--o{ fact_hogares_internet : ambito
    dim_territorio ||--o{ fact_predicciones : territorio
    dim_periodo ||--o{ fact_predicciones : periodo_origen
    dim_periodo ||--o{ fact_predicciones : periodo_prediccion
    dim_modelo ||--o{ fact_predicciones : modelo
```

| Tabla de hechos | Grano | Filas |
|---|---|---:|
| `fact_conexiones_nacional` | Periodo | 71 |
| `fact_conexiones_territorial` | Periodo, territorio, operador, tecnología, segmento, velocidad | 126 446 |
| `fact_hogares_internet` | Periodo y ámbito | 20 |
| `fact_predicciones` | Territorio, periodo origen, periodo objetivo y modelo | 25 |

| Dimensión | Filas | Dimensión | Filas |
|---|---:|---|---:|
| `dim_periodo` | 72 | `dim_territorio` | 25 |
| `dim_operador` | 151 | `dim_tecnologia` | 7 |
| `dim_segmento` | 2 | `dim_velocidad` | 14 |
| `dim_ambito` | 4 | `dim_modelo` | 1 |

La tabla territorial de consumo cubre desde 2016. Sus 126 446 filas corresponden a un alcance temporal distinto al Gold territorial de 129 225 filas; el histórico original permanece disponible.

### Indicadores de negocio

| KPI | Valor y corte | Fórmula | Frecuencia | Decisión asociada |
|---|---|---|---|---|
| Conexiones fijas nacionales | 4 135 995 · 2026-03 | Stock nacional al cierre | Trimestral | Monitorear evolución del servicio. |
| Variación trimestral | −5,56 % · 2026-03 | (Stock actual / stock anterior − 1) × 100 | Trimestral | Investigar disminuciones relevantes. |
| Participación de fibra óptica | 82,55 % · 2026-03 | Conexiones fibra / conexiones totales × 100 | Trimestral | Evaluar transición tecnológica. |
| Brecha Lima Metropolitana – rural | 57,6 pp · 2026-06 | % hogares Lima Metropolitana − % hogares rurales | Trimestral | Priorizar estudios de acceso rural. |
| Variación nacional estimada | +3,39 % · 2026-06 | (Conexiones predichas / observadas − 1) × 100 | Nuevo corte F1 | Priorizar seguimiento territorial. |

Los responsables propuestos son analistas de mercado, supervisión, telecomunicaciones, políticas públicas y planificación. Los indicadores apoyan decisiones humanas y no asignan automáticamente inversiones ni medidas regulatorias.

## Dashboard OSIPTEL NEXUS

Interfaz web del proyecto desplegada en OCI. Integra la presentación de indicadores, predicciones territoriales y los productos del flujo documental.

El componente analítico publica `kpis.json` y `predicciones.json` mediante directorios independientes y un enlace de publicación sustituido atómicamente. Los resultados dimensionales permanecen en HDFS.

| Interfaz | Función |
|---|---|
| `GET /api/kpis` | Indicadores, fórmulas, periodos y metadatos de tablas |
| `GET /api/predicciones` | Resumen nacional y 25 estimaciones territoriales |
| Panel web · puerto 8767 | Consulta visual a través del túnel SSH autorizado |

Las dos API fueron verificadas con HTTP 200 y contenido equivalente a los JSON publicados durante las pruebas analíticas. La actualización posterior de la interfaz NEXUS fue reportada por el responsable de OCI en el commit [`55e1069`](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/commit/55e1069).

## Rendimiento y validación

### Optimización y escalabilidad del Hito 1

| Optimización | Antes | Después | Reducción del tiempo |
|---|---:|---:|---:|
| Shuffle partitions (200 → 8) | 2,771 s | 0,649 s | 76,6 % |
| Partition pruning por año | 0,764 s | 0,620 s | 18,85 % |

| Factor tabular | Filas | Tiempo | Rendimiento |
|---|---:|---:|---:|
| 1× | 138 419 | 9,55 s | 14 495 filas/s |
| 10× | 1 384 190 | 4,80 s | 288 367 filas/s |
| 100× | 13 841 900 | 10,35 s | 1 337 340 filas/s |

| Factor documental | PDF | Páginas | Tiempo | Rendimiento |
|---|---:|---:|---:|---:|
| 1× | 6 | 126 | 0,697 s | 8,61 PDF/s |
| 10× | 60 | 1260 | 9,249 s | 6,49 PDF/s |
| 100× | 600 | 12 600 | 90,680 s | 6,62 PDF/s |

El volumen replicado se usó exclusivamente para pruebas de escalabilidad, no para entrenar modelos ni calcular KPIs. La corrida tabular 1× incluye el arranque en frío de la JVM; por ello no constituye una comparación controlada de aceleración frente a 10× y 100×.

### Benchmark de Gold en OCI

La recomputación completa de Gold F1 obtuvo una mediana de 0,939 s, frente a 3,444 s del cálculo incremental con estado histórico preagregado (tres repeticiones y resultados equivalentes). Para el volumen actual se mantuvo la recomputación completa y el versionado de publicaciones.

### Validación de la migración analítica

Pruebas ejecutadas el 29 de noviembre de 2026:

| Comprobación | Resultado |
|---|---:|
| Spark Workers activos | 3 |
| DataNodes activos | 3 |
| Ejecutores por aplicación analítica | 3 |
| Bloques de la carpeta analítica validados | 86 |
| Replicación promedio de esos bloques | 3,0 |
| Bloques perdidos, corruptos o con replicación insuficiente | 0 |
| Tablas Parquet equivalentes local–HDFS | 12/12 |
| Registros comparados por versión | 126 838 |
| Diferencias de filas | 0 |
| Relaciones dimensionales validadas | 13 |
| Predicciones y KPIs equivalentes | 25 y 5 |

La comparación de tablas utilizó `exceptAll` en ambas direcciones, considerando la multiplicidad de las filas. También se contrastaron los reportes JSON, las cardinalidades y el contenido de las API.

| Ejecución | Modalidad | Duración | Resultado |
|---|---|---:|---|
| UotnvU02 | Con publicación | 149 s | Exitosa |
| Va6d0OcV | Sin publicación | 155 s | Exitosa |
| cBoeR40Z | Con publicación | 152 s | Exitosa |

Tiempo promedio: **152 segundos (2 min 32 s)**. Los tiempos corresponden a pruebas del ejecutor distribuido; no demuestran por sí mismos una ventaja de rendimiento sobre el modo local.

## Estructura del repositorio

Vista consolidada de los componentes desarrollados en las ramas del equipo (no representa necesariamente el contenido de una sola rama):

```text
bigdata-osiptel-brecha-digital/
├── README.md
├── requirements.txt
├── run_pipeline.py                          # Orquestador del Hito 1
├── config/
├── data/                                    # Manifiestos y datos de trabajo
├── evidence/                                # Auditorías y benchmarks de ingeniería
├── docs/
│   ├── configuracion_entorno.md
│   ├── README_ANALITICA.md
│   ├── infra/
│   │   └── docker-compose.cluster.yml        # Extensión Compose de referencia
│   └── evidencias_cluster/                  # Evidencias filtradas y JSON
├── src/
│   ├── ingestion/                           # Descarga e ingesta
│   ├── processing/                          # Silver, Gold y flujo documental
│   │   ├── osiptel_cierre/
│   │   ├── osiptel_ingesta_pdf_v1/
│   │   └── osiptel_pruebas/
│   │       └── panel_pruebas.py              # Panel web y API
│   └── analitica/
│       ├── inferencia.py
│       └── consumo.py
├── notebooks/
│   ├── 01_analisis_brecha_digital_gold.ipynb  # Modelo histórico del Hito 1
│   └── analitica/                           # Desarrollo analítico final
│       ├── 01_analisis_exploratorio.ipynb
│       ├── 02_modelo_base.ipynb
│       ├── 03_modelo.ipynb
│       ├── 04_modelo_dimensional.ipynb
│       └── 05_validacion_cluster_distribuido.ipynb
└── scripts/
    ├── benchmark_opt.py
    ├── test_scalability.py
    ├── test_unstructured_scalability.py
    ├── ejecutar_analitica.sh
    ├── ejecutar_analitica_oci.sh
    ├── ejecutar_analitica_distribuida_oci.sh
    └── publicar_analitica_oci.sh
```

### Ramas y documentación

| Componente | Referencia |
|---|---|
| Desarrollo inicial y documentación general | [`develop`](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/tree/develop) |
| Ingeniería de datos OCI y dashboard NEXUS | [`feature/oci-bronze`](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/tree/feature/oci-bronze) |
| Analítica final y ejecución distribuida | [`feature/analitica`](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/tree/feature/analitica) |
| Guía técnica de analítica | [README_ANALITICA.md](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/blob/feature/analitica/docs/README_ANALITICA.md) |
| Notebooks finales | [notebooks/analitica/](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/tree/feature/analitica/notebooks/analitica) |
| Configuración de infraestructura | [docker-compose.cluster.yml](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/blob/feature/analitica/docs/infra/docker-compose.cluster.yml) |
| Evidencias distribuidas | [docs/evidencias_cluster/](https://github.com/BeennSn/bigdata-osiptel-brecha-digital/tree/feature/analitica/docs/evidencias_cluster) |
| Instalación histórica on-premise | [configuracion_entorno.md](docs/configuracion_entorno.md) |

Los enlaces identifican las ramas en las que se documentaron los componentes, independientemente de su integración posterior en una rama común.

## Guía de ejecución

### 1. Desarrollo local y reproducción del Hito 1

Consultar la [guía de configuración del entorno](docs/configuracion_entorno.md) para preparar Debian 12, Hadoop 3.3.6, Spark 3.5.1 y JupyterLab.

En un entorno local propio, con las dependencias y los servicios Hadoop ya configurados:

```bash
source ~/venv-bd/bin/activate
pip install -r requirements.txt
start-dfs.sh
start-yarn.sh
jps
python run_pipeline.py
```

El ejecutor anterior corresponde al pipeline del Hito 1. No se debe utilizar para sobrescribir las publicaciones finales de OCI. Los benchmarks históricos se ejecutan por separado:

```bash
python scripts/benchmark_opt.py
python scripts/test_scalability.py
python scripts/test_unstructured_scalability.py
```

### 2. Operación analítica final en OCI

Requisitos del entorno compartido: red Docker del proyecto, HDFS 3.5.0 operativo, Spark Standalone 4.3.0 con los tres Workers registrados, imagen ARM64 `osiptel-spark-axel:4.3-py311-estable`, Python 3.11 estable, Java 21, versiones Gold/mart verificadas, modelo entrenado y permisos otorgados por el administrador.

La extensión `docs/infra/docker-compose.cluster.yml` complementa los Compose base de Hadoop y Spark. No es un instalador autónomo; requiere la imagen personalizada, red y directorios del despliegue existente. La administración de los servicios compartidos corresponde al responsable de infraestructura.

Desde el paquete analítico autorizado en OCI:

```bash
# Inferencia y capa de consumo, sin cambiar el dashboard
bash scripts/ejecutar_analitica_distribuida_oci.sh

# Inferencia, consumo y publicación al dashboard
bash scripts/ejecutar_analitica_distribuida_oci.sh --publicar
```

El ejecutor coordina dos aplicaciones Spark: inferencia predictiva y capa de consumo. Ambas generan resultados independientes por ejecución y validan sus salidas. Los Parquet se escriben en HDFS con réplica 3; los JSON y los registros del proceso quedan bajo el directorio local de resultados del paquete.

```text
results/pipeline_distribuido/
├── actual -> ejecución analítica validada
└── ejecucion.<id>/
    ├── inferencia/predicciones.json
    ├── consumo/kpis.json
    └── hdfs_uri.txt
```

Los directorios de ejecución también conservan los registros técnicos. La opción `--publicar` actualiza la publicación consumida por el panel; no requiere reiniciar el dashboard para cada actualización analítica.

### 3. Consulta del dashboard

El acceso se realiza mediante un túnel SSH autorizado. Ejemplo con valores genéricos, desde la máquina del integrante:

```bash
ssh -N -o ExitOnForwardFailure=yes -L 8877:127.0.0.1:8767 USUARIO@SERVIDOR_OCI
```

Con el túnel activo, abrir `http://127.0.0.1:8877` en el navegador. El usuario y la dirección de la instancia deben ser proporcionados por el administrador; no se publican credenciales en el repositorio.

Comprobación de las API de lectura:

```bash
curl http://127.0.0.1:8877/api/kpis
curl http://127.0.0.1:8877/api/predicciones
```

### 4. Notebooks y reproducción de evidencias

Los notebooks de `feature/analitica` documentan el análisis exploratorio, las referencias base, el modelo definitivo, el modelo dimensional y las pruebas de la migración distribuida.

El notebook `05_validacion_cluster_distribuido.ipynb` lee las evidencias guardadas en `docs/evidencias_cluster/`. Para reproducir su análisis no es necesario encender Hadoop local, acceder a OCI ni reentrenar Random Forest. Se requieren Jupyter, pandas y matplotlib en el entorno Python:

```bash
pip install jupyterlab pandas matplotlib
jupyter lab
```

Abrir el notebook 05, ejecutar las celdas en orden y verificar las salidas. Los notebooks de modelado anteriores requieren sus propios datos y dependencias, descritos en el README analítico.

## Gobierno, seguridad y alcance técnico

- **Procedencia e integridad:** manifiestos SHA-256, versiones por ruta, validaciones de esquema, conteos, conciliación de datos y marcadores de publicación.
- **Acceso:** autenticación SSH al servidor, permisos sobre rutas y resultados y servicios internos en Docker. No se incluyen llaves privadas, tokens ni direcciones públicas de administración en esta documentación.
- **Privacidad:** la capa analítica trabaja con datos agregados. Los PDF originales pueden incluir información personal; el hashing de archivos acredita integridad, no anonimización de personas.
- **Disponibilidad:** la réplica 3 de los resultados analíticos aporta redundancia lógica; los DataNodes comparten una instancia y no ofrecen alta disponibilidad ante la pérdida del anfitrión.
- **Granularidad:** las cantidades de conexiones no miden por sí mismas cobertura, penetración poblacional, velocidad efectiva ni acceso de cada hogar. F4 se utiliza según sus cuatro ámbitos geográficos.
- **Modelo:** la inferencia usa un artefacto entrenado y versiones de datos específicas. La actualización de fuentes y el reentrenamiento se realizan de manera controlada; no son automáticos.
- **Uso responsable:** las estimaciones apoyan el seguimiento, no sustituyen la verificación estadística ni las decisiones de especialistas. No se atribuyen mejoras sociales o regulatorias observadas a la implementación del prototipo.

## Conclusiones

El proyecto integra ingeniería de datos, análisis exploratorio, aprendizaje automático y una capa de consumo verificable. La evolución desde el entorno local hasta OCI conserva los resultados analíticos y permite ejecutar inferencia y consumo mediante un clúster lógico de tres Spark Workers y tres DataNodes.

La equivalencia de las doce tablas dimensionales (126 838 registros sin diferencias), las 25 predicciones territoriales, los cinco KPIs y las pruebas del ejecutor distribuido respaldan el funcionamiento del pipeline. La interfaz OSIPTEL NEXUS concentra los productos analíticos y documentales para su consulta.

El valor principal consiste en transformar fuentes heterogéneas en información trazable que permita identificar cambios relevantes y orientar estudios posteriores sobre la brecha digital en el Perú.

## Referencias técnicas

- [Apache Hadoop — HDFS](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)
- [Apache Spark — Standalone](https://spark.apache.org/docs/latest/spark-standalone.html)
- [Apache Spark — MLlib](https://spark.apache.org/docs/latest/ml-guide.html)
- [Apache Parquet](https://parquet.apache.org/)
- [Oracle Cloud Infrastructure](https://www.oracle.com/cloud/)
- Breiman, L. (2001). Random Forests. *Machine Learning*, 45, 5–32. https://doi.org/10.1023/A:1010933404324

---

Proyecto académico UPAO · Big Data y Analítica de Datos · 2026
