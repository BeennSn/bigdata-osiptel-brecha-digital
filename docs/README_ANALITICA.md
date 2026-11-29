# Analítica de datos — Proyecto Big Data OSIPTEL

## 1. Descripcion
El componente analítico permite estudiar la evolución de las conexiones de internet fijo en Perú, analizar las diferencias territoriales, evaluar la transición tecnológica y generar estimaciones trimestrales mediante Machine Learning.

Se encuentra integrado con la infraestructura Big Data del proyecto y con el dashboard grupal desplegado en Oracle Cloud Infrastructure (OCI).

## 2. Tecnologías utilizadas

- Apache Hadoop HDFS: almacenamiento de datos.
- Apache Spark Standalone: procesamiento distribuido.
- PySpark: desarrollo de los procesos analíticos.
- Spark MLlib: entrenamiento e inferencia predictiva.
- Jupyter Notebook: experimentación y evaluación.
- Parquet: almacenamiento columnar de resultados.
- JSON: intercambio de resultados con el dashboard.
- Docker: entorno de ejecución independiente.
- Oracle OCI: infraestructura de despliegue.
- Python HTTP Server: servicio web.
- Bash: automatización del pipeline.
- systemd: administración del servicio web.
- Git y GitHub: control de versiones.
- SSH: acceso remoto autorizado.

## 3. Fuentes de datos

El procesamiento consume las siguientes versiones verificadas de los datos almacenados en HDFS:

### Gold nacional F1

`hdfs://namenode:8020/data/gold/osiptel_historico_nacional_f1/v2_b6e4155ae58e8f9106d8`

### Gold territorial F1

`hdfs://namenode:8020/data/gold/osiptel_historico_territorial_f1/v2_b6e4155ae58e8f9106d8`

### Mart documental F4

`hdfs://namenode:8020/data/mart_documental_curado/f4_hogares_internet_narrativa_verificados/v1_17b651ac372a96fb18fa`

El componente analítico no modifica las capas Bronze, Silver ni Gold originales.

## 4. Desarrollo analítico

El desarrollo se organizó en notebooks para la validación de datos, análisis exploratorio, construcción del modelo base, evaluación de algoritmos y construcción del modelo dimensional.

Se utilizaron los siguientes enfoques predictivos:

- Persistencia como referencia.
- Regresión lineal.
- Random Forest.
- Gradient Boosted Trees.

La selección del modelo se realizó mediante particiones cronológicas de entrenamiento, validación y prueba, evitando mezclar aleatoriamente observaciones de diferentes periodos.

## 5. Modelo seleccionado

- Algoritmo: Random Forest Regressor.
- Número de árboles: 50.
- Profundidad máxima: 3.
- Semilla: 42.
- Identificador: RF_A_operativo_c5cc727_v1.
- Horizonte predictivo: un trimestre.
- Unidad territorial: departamentos y Callao.

Variables utilizadas:

- Stock actual de conexiones fijas.
- Variación trimestral de conexiones.
- Variación interanual de conexiones.

El modelo estima la variación del siguiente trimestre y obtiene el stock proyectado a partir del último valor observado.

### Evaluación de validación

| Modelo | MAE |
|---|---:|
| Persistencia | 4602.37 |
| Regresión lineal | 3011.03 |
| Random Forest seleccionado | 2682.68 |

Random Forest obtuvo el menor MAE entre las configuraciones evaluadas durante la validación.

La prueba temporal mostró un incremento importante del error en marzo de 2026, lo cual evidencia limitaciones ante cambios abruptos del comportamiento histórico.

## 6. Estructura de ejecución

| Archivo | Función |
|---|---|
| src/analitica/inferencia.py | Carga del modelo y generación de predicciones. |
| src/analitica/consumo.py | Construcción dimensional, validación y cálculo de KPIs. |
| scripts/ejecutar_analitica.sh | Orquestación interna del procesamiento. |
| scripts/ejecutar_analitica_oci.sh | Ejecución mediante Docker en Oracle. |
| scripts/ejecutar_analitica_distribuida_oci.sh | Automatización del procesamiento distribuido en OCI. |
| scripts/publicar_analitica_oci.sh | Publicación automática de resultados compartidos. |
| src/processing/osiptel_pruebas/panel_pruebas.py | Dashboard integrado. |
| notebooks/analitica/05_validacion_cluster_distribuido.ipynb | Validación de la infraestructura y los resultados distribuidos. |
| docs/infra/docker-compose.cluster.yml | Configuración de referencia del clúster. |
| docs/evidencias_cluster/ | Evidencias de las pruebas realizadas. |

## 7. Infraestructura distribuida en OCI

La arquitectura analítica se encuentra desplegada en Oracle Cloud
Infrastructure mediante contenedores Docker conectados a una red interna.

### Almacenamiento distribuido

- Apache Hadoop 3.5.0.
- Un NameNode.
- Tres DataNodes.
- Replicación de los resultados analíticos: 3.
- Almacenamiento de datos y resultados en formato Parquet.
- Modelo Random Forest almacenado en HDFS.

### Procesamiento distribuido

- Apache Spark Standalone 4.3.0.
- Un Spark Master.
- Tres Spark Workers.
- Un núcleo y 1024 MiB de memoria asignable a ejecutores por Worker.
- Tres ejecutores de 512 MiB por aplicación analítica.
- Java 21.
- Python 3.11.
- Imagen Docker: `osiptel-spark-axel:4.3-py311-estable`.
- Arquitectura ARM64.
- Red Docker: `osiptel-bigdata_osiptel_net`.

El procesamiento utiliza el Master interno:

`spark://spark-master:7077`

La configuración del clúster se encuentra documentada en:

[Docker Compose del clúster](infra/docker-compose.cluster.yml)

Este archivo complementa la configuración base de Hadoop y Docker
del servidor OCI. Su despliegue requiere la imagen personalizada,
los directorios de almacenamiento y los permisos correspondientes.

Los servicios funcionan dentro de una misma instancia OCI.

## 8. Ejecución del pipeline distribuido

Desde el paquete analítico desplegado en OCI, ejecutar:

```bash
bash scripts/ejecutar_analitica_distribuida_oci.sh
```

Para ejecutar el procesamiento y actualizar el dashboard:

```bash
bash scripts/ejecutar_analitica_distribuida_oci.sh --publicar
```

El pipeline realiza las siguientes operaciones:

1. Inicio de un contenedor de ejecución independiente.
2. Conexión con Spark Standalone.
3. Lectura de las fuentes almacenadas en HDFS.
4. Preparación de variables históricas.
5. Carga del modelo Random Forest desde HDFS.
6. Inferencia predictiva distribuida.
7. Construcción del modelo dimensional.
8. Validación de tablas y relaciones.
9. Cálculo de indicadores de negocio.
10. Almacenamiento de resultados Parquet en HDFS.
11. Generación de archivos JSON.
12. Publicación opcional y validación del dashboard.

Cada ejecución genera un directorio independiente de resultados.

El procesamiento no requiere mantener Jupyter Notebook abierto.
La ejecución local se conserva como alternativa de experimentación.

El comando utiliza la infraestructura OCI previamente configurada,
las versiones verificadas de los datos y el modelo entrenado.

## 9. Resultados de procesamiento

- 12 tablas del modelo dimensional.
- 4 tablas de hechos.
- 8 dimensiones.
- 13 relaciones validadas.
- 5 KPIs estratégicos.
- 25 predicciones territoriales.

### Almacenamiento distribuido

Los resultados Parquet se almacenan en:

`hdfs://namenode:8020/user/spark/osiptel_analitica_cluster/results/`

El modelo entrenado se encuentra en:

`hdfs://namenode:8020/user/spark/osiptel_analitica_cluster/models/random_forest_operativo`

### Resultados locales de ejecución

`results/pipeline_distribuido/actual/`

Este directorio permite acceder a los archivos JSON, registros
de ejecución y referencia de almacenamiento en HDFS correspondientes
a la última ejecución analítica validada.

La publicación al dashboard se realiza de manera independiente
mediante la opción `--publicar`.

## 10. Indicadores estratégicos

| Indicador | Resultado | Periodo |
|---|---:|---|
| Conexiones fijas nacionales | 4 135 995 | 2026-03 |
| Variación trimestral | -5.56 % | 2026-03 |
| Participación de fibra óptica | 82.55 % | 2026-03 |
| Brecha Lima Metropolitana - rural | 57.6 pp | 2026-06 |
| Variación nacional estimada | +3.39 % | 2026-06 |

La estimación nacional para junio de 2026 es de aproximadamente 4 276 082 conexiones fijas.

Las predicciones son estimaciones del modelo y no representan cifras oficiales confirmadas.

## 11. Publicación automática

Los archivos destinados al dashboard se publican en:

`/srv/osiptel/analitica/actual/`

Archivos publicados:

- kpis.json
- predicciones.json

El proceso utiliza directorios independientes, permisos controlados y sustitución atómica de un enlace simbólico.

Antes de publicar, se valida la presencia de los cinco indicadores, las doce tablas y las veinticinco predicciones.

Si falla la preparación de una publicación antes de actualizar el enlace, se conserva la publicación anterior.

## 12. Dashboard integrado

La parte analítica se incorporó al dashboard grupal original, conservando el código de las funcionalidades existentes.

Puerto remoto: 8767.

Servicio:

`osiptel-panel.service`

Las secciones analíticas incorporadas incluyen:

- Tarjetas de indicadores estratégicos.
- Fichas técnicas de KPIs.
- Resumen de predicciones nacionales.
- Gráficas de variación territorial.
- Tabla detallada de predicciones.
- Metadatos del modelo.
- Advertencias sobre la interpretación de las estimaciones.

El dashboard consulta los resultados publicados sin necesidad de reiniciar el servicio después de cada ejecución analítica.

## 13. Verificación del servicio

```bash
systemctl status osiptel-panel.service --no-pager -l
```

Verificación de las APIs:

```bash
for ruta in decisiones pruebas kpis predicciones; do
    curl -s -o /dev/null \
    -w "$ruta: HTTP %{http_code}\n" \
    "http://127.0.0.1:8767/api/$ruta"
done
```

Las cuatro rutas deben responder HTTP 200.

Además, se debe comprobar que los cuerpos de las respuestas contienen resultados válidos y que coinciden con los archivos publicados.

## 14. Acceso desde Windows

Abrir PowerShell y establecer un túnel SSH utilizando la clave privada y las credenciales autorizadas de cada integrante.

```powershell
ssh -i "$env:USERPROFILE\.ssh\id_ed25519" -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -L 8877:127.0.0.1:8767 USUARIO@HOST_OCI
```

Reemplazar USUARIO y HOST_OCI por los datos de acceso autorizados.

Abrir en el navegador:

`http://127.0.0.1:8877`

El túnel debe permanecer activo durante la consulta.

No se deben publicar claves privadas, credenciales ni tokens en el repositorio.

## 15. Validación y evidencias

La migración distribuida fue validada mediante pruebas realizadas
en Oracle Cloud Infrastructure el 29 de noviembre de 2026.

| Comprobación | Resultado |
|---|---:|
| DataNodes activos | 3 |
| Spark Workers activos | 3 |
| Bloques analíticos validados | 86 |
| Replicación promedio | 3.0 |
| Bloques perdidos | 0 |
| Bloques corruptos | 0 |
| Réplicas faltantes | 0 |
| Tablas comparadas | 12 |
| Registros comparados | 126 838 |
| Diferencias encontradas | 0 |
| Predicciones territoriales | 25 |
| Relaciones validadas | 13 |
| KPIs generados | 5 |

La comparación del contenido Parquet se realizó mediante
la operación `exceptAll` de Spark en ambas direcciones.

Se comprobó la equivalencia de las tablas generadas en modo
local respecto a las generadas mediante Spark Standalone.

### Pruebas del ejecutor distribuido

| Ejecución | Modalidad | Duración | Resultado |
|---|---|---:|---|
| UotnvU02 | Con publicación | 149 s | Exitosa |
| Va6d0OcV | Sin publicación | 155 s | Exitosa |
| cBoeR40Z | Con publicación | 152 s | Exitosa |

Tiempo promedio observado: 152 segundos.

Las aplicaciones de inferencia y consumo recibieron ejecutores
en los tres Workers del clúster.

Las API `/api/predicciones` y `/api/kpis` respondieron HTTP 200,
con contenido equivalente a los archivos publicados.

### Notebook de validación

[05 - Validación del clúster distribuido](../notebooks/analitica/05_validacion_cluster_distribuido.ipynb)

El notebook documenta la infraestructura, la distribución de
ejecutores, la integridad de HDFS, las predicciones territoriales,
la equivalencia dimensional y la integración con el dashboard.

Los archivos de respaldo se encuentran en:

[Evidencias del clúster](evidencias_cluster/)

Las evidencias incluyen extractos de los registros originales
y los resultados JSON obtenidos durante las pruebas.
El notebook permite reproducir su análisis sin acceder al servidor OCI.

## 16. Alcance de la implementación

El componente analítico implementa procesamiento distribuido,
inferencia predictiva, almacenamiento de resultados en HDFS,
modelado dimensional e integración automatizada con el dashboard.

La inferencia utiliza un modelo Random Forest previamente
entrenado y versiones verificadas de las fuentes de datos.

La actualización de las entradas y del modelo se realiza
de manera controlada para conservar la trazabilidad
y reproducibilidad de los resultados.

La arquitectura utiliza múltiples nodos lógicos dentro de
una misma instancia OCI, por lo que comparte sus recursos
físicos y no constituye un entorno de alta disponibilidad
entre máquinas independientes.

Los tiempos registrados corresponden a las condiciones de las
pruebas realizadas y no representan una comparación controlada
de rendimiento frente al modo local.

Las diferencias territoriales observadas no demuestran
relaciones causales ni representan directamente cobertura
geográfica.

## 17. Conclusiones

La integración de Hadoop HDFS y Apache Spark Standalone permitió
ejecutar el procesamiento analítico del proyecto mediante una
arquitectura distribuida de tres DataNodes y tres Workers.

La comparación de 126 838 registros correspondientes a doce
tablas confirmó la equivalencia de los resultados respecto
al procesamiento local.

Se conservaron las predicciones territoriales, los indicadores
estratégicos y las relaciones del modelo dimensional.

La automatización del pipeline y su integración con el dashboard
permiten ejecutar el flujo analítico mediante un único comando,
manteniendo la trazabilidad de las fuentes, el modelo y los
resultados generados.
