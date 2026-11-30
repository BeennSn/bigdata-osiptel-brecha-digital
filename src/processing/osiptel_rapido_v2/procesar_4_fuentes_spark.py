#!/usr/bin/env python3
"""OSIPTEL: producto multifuente PRELIMINAR a partir de Silver existente (v2).

NO aprueba evidencia de PDF, NO publica en Gold definitivo, NO procesa
archivos nuevos de la bandeja de carga. No borra ni sobreescribe datos.
Compatible con Spark 4.x; --preflight inspecciona sin escribir; --publish
crea snapshots inmutables v2 en /data/mart_preliminar.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020"
F1_NATIONAL = HDFS + "/data/gold/osiptel_historico_nacional_f1/v2_b6e4155ae58e8f9106d8"
F1_TERRITORIAL = HDFS + "/data/gold/osiptel_historico_territorial_f1/v2_b6e4155ae58e8f9106d8"
SOURCES = {
    "f2": "menciones_regulatorias_pdf_fuente2",
    "f3": "cifras_candidatas_pdf_fuente3",
    "f4_detalle": "inei_indicadores_trazables_fuente4",
    "f4_series": "inei_series_sin_conflicto_fuente4",
    "f4_conflictos": "inei_conflictos_fuente4",
}
COUNTS = {"f2": 287, "f3": 12, "f4_detalle": 408, "f4_series": 94, "f4_conflictos": 102}
MART_ROOT = HDFS + "/data/mart_preliminar"
TABLES = (
    "comparacion_nacional_f1_f4_preliminar",
    "catalogo_regulatorio_f2_preliminar",
    "cifras_estadisticas_f3_preliminar",
    "inei_series_f4_preliminar",
    "inei_conflictos_f4_revision",
)


def say(s):
    print("[OSIPTEL_4F] " + str(s), flush=True)


def fail_if(condition, message):
    if condition:
        raise RuntimeError(message)


def expected_columns(df, names, label):
    missing = sorted(set(names) - set(df.columns))
    fail_if(bool(missing), "Columnas faltantes en %s: %s" % (label, missing))


def latest_snapshot(spark, table):
    jsc = spark.sparkContext._jsc
    fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark.sparkContext._jvm.java.net.URI(HDFS), jsc.hadoopConfiguration())
    PathH = spark.sparkContext._jvm.org.apache.hadoop.fs.Path
    statuses = fs.globStatus(PathH(HDFS + "/data/silver/" + table + "/v1_*"))
    if not statuses:
        raise RuntimeError("Sin snapshot Silver publicado: " + table)
    candidates = [(int(s.getModificationTime()), str(s.getPath())) for s in statuses if s.isDirectory()]
    fail_if(not candidates, "No hay snapshot versionado en " + table)
    return sorted(candidates)[-1][1]


def fingerprint_pequeno(df, table):
    """Firma exacta y estable de un mart pequeno, ignorando orden de filas.

    Todas las tablas de este paquete tienen <= 287 filas de acuerdo con
    las validaciones previas. Comparar JSON ordenados evita los cambios de
    nullable en la lectura Parquet (Spark puede hacer todos nullable=True).
    """
    columns = sorted(df.columns)
    rows = df.select(*columns).toJSON().collect()
    fail_if(len(rows) > 5000,
            "Mart demasiado grande para firma exacta en memoria: " + table)
    signature = hashlib.sha256(("\n".join(sorted(rows))).encode("utf8")).hexdigest()
    schema = sorted((field.name, field.dataType.simpleString())
                    for field in df.schema.fields)
    return {"filas": len(rows), "schema": schema, "sha256_contenido": signature}


def save_snapshot(spark, table, df, version):
    base = MART_ROOT + "/" + table
    final = base + "/v2_" + version
    temp = base + "/_staging_v2_" + version
    PathH = spark.sparkContext._jvm.org.apache.hadoop.fs.Path
    fs = PathH(base).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    basep, finalp, tempp = PathH(base), PathH(final), PathH(temp)
    fail_if(not fs.exists(basep), "Falta carpeta HDFS con permisos para spark: " + base)

    esperado = fingerprint_pequeno(df, table)
    fail_if(esperado["filas"] == 0, "No se permite tabla vacia: " + table)
    say("Firma esperada " + table + ": " + esperado["sha256_contenido"])

    if fs.exists(finalp):
        actual = fingerprint_pequeno(spark.read.parquet(final), table)
        fail_if(actual != esperado,
                "Snapshot existente no coincide en filas/esquema/contenido: " + final)
        state = "EXISTENTE_VERIFICADO"
    else:
        fail_if(fs.exists(tempp), "Staging preexistente, NO se elimina: " + temp)
        say("Escribiendo " + table + " (" + str(esperado["filas"]) + " filas)")
        df.coalesce(2).write.mode("errorifexists").option("compression", "snappy").parquet(temp)
        say("Verificando datos del staging: " + table)
        stage = fingerprint_pequeno(spark.read.parquet(temp), table)
        fail_if(stage != esperado,
                "Verificacion staging fallida: " + table + "; esperado=" +
                json.dumps(esperado, ensure_ascii=False) + "; obtenido=" +
                json.dumps(stage, ensure_ascii=False))
        fail_if(not fs.rename(tempp, finalp), "No se pudo renombrar staging: " + table)
        say("Verificando publicacion definitiva: " + table)
        published = fingerprint_pequeno(spark.read.parquet(final), table)
        fail_if(published != esperado,
                "Verificacion publicacion fallida: " + table)
        state = "PUBLICADO_Y_VERIFICADO"

    say("OK " + table + " | " + state)
    return {"tabla": table, "estado": state, "filas": esperado["filas"],
            "firma_sha256": esperado["sha256_contenido"], "ruta_hdfs": final}


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--preflight", action="store_true", help="Valida y no escribe HDFS")
    mode.add_argument("--publish", action="store_true", help="Publica 5 marts PRELIMINARES")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("OSIPTEL_4_Fuentes_Mart_Preliminar_V2")
             .master("local[2]").config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        paths = {k: latest_snapshot(spark, name) for k, name in SOURCES.items()}
        paths["f1_nacional"] = F1_NATIONAL
        paths["f1_territorial"] = F1_TERRITORIAL
        say("Snapshots seleccionados:\n" + json.dumps(paths, ensure_ascii=False, indent=2))
        data = {k: spark.read.parquet(p) for k, p in paths.items()}

        expected_columns(data["f1_nacional"],
                         ["periodo", "conexiones_fijas", "filas_unicas", "filas_sin_departamento"], "f1")
        expected_columns(data["f1_territorial"], ["periodo", "conexiones_fijas", "filas_origen"], "f1_terr")
        expected_columns(data["f2"], ["tipo_hecho", "documento", "evidencia", "estado_curaduria", "sha256_paquete"], "f2")
        expected_columns(data["f3"], ["valor", "unidad", "periodo_verificado", "ambito_mencionado", "estado_curaduria", "sha256_paquete"], "f3")
        expected_columns(data["f4_series"], ["periodo", "ambito", "indicador", "porcentaje", "apto_gold", "estado_curaduria", "sha256_paquete"], "f4")
        expected_columns(data["f4_conflictos"], ["periodo", "ambito", "indicador", "valores", "apto_gold", "estado_curaduria", "sha256_paquete"], "f4 conflictos")
        expected_columns(data["f4_detalle"], ["periodo", "documento", "evidencia", "sha256_paquete"], "f4 detalle")

        counts = {k: data[k].count() for k in data}
        fail_if(counts["f1_nacional"] != 71 or counts["f1_territorial"] != 129225,
                "Gold F1 no coincide con versiones verificadas: " + str(counts))
        for k, n in COUNTS.items():
            fail_if(counts[k] != n, "Conteo distinto en %s: %s != %s" % (k, counts[k], n))
        for k in ("f2", "f3", "f4_series", "f4_conflictos", "f4_detalle"):
            fail_if(data[k].filter(F.col("estado_curaduria").isNull() |
                    (~F.col("estado_curaduria").contains("PRELIMINAR"))).count() != 0,
                    "Estado de curaduria no preliminar: " + k)
        for k in ("f4_series", "f4_conflictos"):
            fail_if(data[k].filter(F.col("apto_gold").isNull() | (F.col("apto_gold") != "NO")).count() != 0,
                    "Fuente 4 contiene dato marcado apto para Gold: " + k)
        sha_f2 = {x[0] for x in data["f2"].select("sha256_paquete").distinct().collect()}
        sha_f3 = {x[0] for x in data["f3"].select("sha256_paquete").distinct().collect()}
        fail_if(len(sha_f2) != 1 or sha_f2 != sha_f3, "Lotes F2 y F3 no son el mismo paquete")
        sha_f4 = []
        for k in ("f4_detalle", "f4_series", "f4_conflictos"):
            vals = {x[0] for x in data[k].select("sha256_paquete").distinct().collect()}
            fail_if(len(vals) != 1, "Varios paquetes en " + k)
            sha_f4.append(vals.pop())
        fail_if(len(set(sha_f4)) != 1, "Las 3 tablas F4 no pertenecen al mismo paquete")

        # F1: únicamente stocks observados al cierre trimestral (mar/jun/set/dic).
        month = F.substring(F.col("periodo"), 6, 2).cast("int")
        national = (data["f1_nacional"].filter(month.isin(3, 6, 9, 12))
                    .select(F.concat(F.substring("periodo", 1, 4), F.lit("-T"),
                                     (F.floor((month - 1) / 3) + 1).cast("int").cast("string"))
                            .alias("periodo_trimestre"),
                            F.col("periodo").alias("periodo_cierre_f1"),
                            F.col("conexiones_fijas").alias("conexiones_fijas_f1"),
                            F.col("filas_unicas").alias("filas_unicas_f1")))
        fail_if(national.select("periodo_trimestre").distinct().count() != national.count(),
                "F1 contiene periodos trimestrales repetidos")
        inei = (data["f4_series"]
                .filter((F.col("ambito") == "Nacional") &
                        (F.col("indicador") == "Hogares con acceso a Internet"))
                .select(F.col("periodo").alias("periodo_trimestre"),
                        F.col("porcentaje").cast("double").alias("hogares_internet_pct_f4"),
                        F.col("documento").alias("documento_fuente4"),
                        F.col("pagina_pdf").alias("pagina_pdf_fuente4"),
                        F.col("estado_validacion").alias("estado_fuente4")))
        fail_if(inei.count() != 23, "F4 nacional sin conflicto documental != 23")
        fail_if(inei.select("periodo_trimestre").distinct().count() != 23,
                "Trimestres nacionales INEI duplicados")
        merged = (national.join(inei, "periodo_trimestre", "full_outer")
                  .withColumn("estado_cobertura", F.when(F.col("conexiones_fijas_f1").isNull(), "SOLO_INEI")
                              .when(F.col("hogares_internet_pct_f4").isNull(), "SOLO_OSIPTEL")
                              .otherwise("AMBAS_FUENTES"))
                  .withColumn("apto_para_decision", F.lit("NO"))
                  .withColumn("nota_semantica", F.lit(
                      "Conexiones fijas F1 y porcentaje de hogares con algun acceso a Internet F4: "
                      "indicadores distintos. INEI pendiente de curaduria.")))
        fail_if(merged.filter(F.col("apto_para_decision") != "NO").count() > 0,
                "Se esta aprobando indebidamente un dato preliminar")
        joined = merged.filter(F.col("estado_cobertura") == "AMBAS_FUENTES").count()
        fail_if(joined < 1, "No hay trimestres compatibles entre F1 y F4")

        # Los catálogos F2, F3, y las series/conflictos F4 se publican aparte.
        # No atribuir mandatos aprobados ni inventar el periodo de las 12 cifras F3.
        tables = {
            TABLES[0]: merged,
            TABLES[1]: data["f2"].withColumn("apto_para_decision", F.lit("NO")),
            TABLES[2]: data["f3"].withColumn("apto_para_decision", F.lit("NO")),
            TABLES[3]: data["f4_series"].withColumn("apto_para_decision", F.lit("NO")),
            TABLES[4]: data["f4_conflictos"].withColumn("apto_para_decision", F.lit("NO")),
        }
        version = hashlib.sha256(("v2_schema_contenido_20261126|" + json.dumps(paths, sort_keys=True)).encode()).hexdigest()[:20]
        report = {
            "modo": "PREFLIGHT" if args.preflight else "PUBLICACION_PRELIMINAR",
            "version": "v2_" + version,
            "fuentes": {"F1": "GOLD_VALIDADO", "F2": "SILVER_PRELIMINAR", "F3": "SILVER_PRELIMINAR", "F4": "SILVER_PRELIMINAR"},
            "conteos_entrada": counts,
            "uniones_temporales_f1_f4": joined,
            "filas_comparacion": merged.count(),
            "adversidad": "NO APTO PARA DECISION; NO GOLD DEFINITIVO",
            "snapshots_entrada": paths,
        }
        say("CONTROLES_OK " + json.dumps({k: report[k] for k in ("modo", "version", "conteos_entrada", "uniones_temporales_f1_f4", "filas_comparacion")}, ensure_ascii=False))
        if args.publish:
            report["publicaciones"] = [save_snapshot(spark, name, df, version) for name, df in tables.items()]
        print("=== RESUMEN CUATRO FUENTES ===", flush=True)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
