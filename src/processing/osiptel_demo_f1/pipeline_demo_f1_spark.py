#!/usr/bin/env python3
"""Preflight y publicacion inmutable de F1 en HDFS de demostracion."""
import argparse
import hashlib
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

BASE = 'hdfs://namenode:8020/data/demo_nexus_f1_v1'
COLS = ['fila_excel','mes_excel','mes','empresa','tecnologia','segmento',
        'departamento','rango_velocidad','conexiones_original','conexiones',
        'estado_validacion','observaciones','archivo_origen','sha256_origen']

def check(ok, msg):
    if not ok:
        raise RuntimeError(msg)

def file_sha(p):
    h = hashlib.sha256()
    with p.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--mode', choices=('preflight', 'publish'), required=True)
    ap.add_argument('--excel', required=True)
    ap.add_argument('--csv', required=True)
    ap.add_argument('--meta', required=True)
    a = ap.parse_args()
    excel, csv, meta_path = map(Path, (a.excel, a.csv, a.meta))
    check(all(p.is_file() for p in (excel, csv, meta_path)), 'Falta entrada local')
    meta = json.loads(meta_path.read_text(encoding='utf-8'))
    sha = file_sha(excel)
    check(sha == meta['sha256_origen'], 'El Excel difiere del SHA-256 del manifiesto')
    check(len(sha) == 64, 'SHA-256 invalido')

    spark = (SparkSession.builder.appName('OSIPTEL_NEXUS_F1_DEMO')
             .master('local[2]')
             .config('spark.hadoop.fs.defaultFS', 'hdfs://namenode:8020')
             .config('spark.sql.shuffle.partitions', '4').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        schema = T.StructType([T.StructField(c, T.StringType(), True) for c in COLS])
        raw = (spark.read.option('header', 'true').option('mode', 'FAILFAST')
               .schema(schema).csv(csv.resolve().as_uri()))
        data = (raw.withColumn('fila_excel', F.col('fila_excel').cast('long'))
                .withColumn('conexiones', F.col('conexiones').cast('long'))
                .withColumn('mes_fecha', F.to_date('mes', 'yyyy-MM-dd'))
                .withColumn('periodo', F.date_format('mes_fecha', 'yyyy-MM')))
        summary = data.agg(
            F.count('*').alias('filas'),
            F.countDistinct('fila_excel').alias('filas_unicas'),
            F.sum('conexiones').alias('total'),
            F.countDistinct('periodo').alias('periodos'),
            F.min('periodo').alias('primero'), F.max('periodo').alias('ultimo'),
            F.countDistinct('sha256_origen').alias('sha_distintos'),
            F.min('sha256_origen').alias('sha'),
            F.sum(F.when(F.col('mes_fecha').isNull() |
                         F.col('conexiones').isNull() |
                         (F.col('conexiones') < 0) |
                         F.col('fila_excel').isNull(), 1).otherwise(0)).alias('invalidos')
        ).first().asDict()
        checks = {
            'filas': meta['filas_procesadas'],
            'filas_unicas': meta['filas_procesadas'],
            'total': meta['suma_conexiones_filas_validas'],
            'periodos': meta['periodos'],
            'primero': meta['primer_mes'], 'ultimo': meta['ultimo_mes'],
            'sha_distintos': 1, 'sha': sha, 'invalidos': 0,
        }
        for key, expected in checks.items():
            check(summary[key] == expected,
                  '%s: real=%s esperado=%s' % (key, summary[key], expected))
        check(meta['filas_rechazadas'] == 0, 'Este job requiere cero rechazos')
        gold = (data.withColumn('departamento_gold',
                F.when(F.length(F.trim(F.col('departamento'))) == 0,
                       F.lit('NO_IDENTIFICADO'))
                .otherwise(F.upper(F.trim(F.col('departamento')))))
                .groupBy('periodo', 'departamento_gold')
                .agg(F.sum('conexiones').alias('conexiones'),
                     F.count('*').alias('filas'))
                .withColumn('sha256_origen', F.lit(sha)))
        gold_check = gold.agg(F.sum('conexiones').alias('total'),
                              F.sum('filas').alias('filas'),
                              F.count('*').alias('grupos')).first().asDict()
        check(gold_check['total'] == summary['total'] and
              gold_check['filas'] == summary['filas'], 'Gold no conserva totales')
        output = {'sha256': sha, 'filas': summary['filas'],
                  'total_conexiones_historicas': summary['total'],
                  'periodos': summary['periodos'], 'grupos_gold': gold_check['grupos']}
        if a.mode == 'preflight':
            output['estado'] = 'PREFLIGHT_OK_SIN_ESCRITURAS_HDFS'
            print('RESULTADO_NEXUS=' + json.dumps(output, ensure_ascii=False), flush=True)
            return

        # Solo snapshots de demostracion por contenido; nunca rutas Gold oficiales.
        jvm = spark.sparkContext._jvm
        P = jvm.org.apache.hadoop.fs.Path
        root = BASE + '/' + sha
        fs = P(root).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        raw_dir = root + '/bronze'
        check(fs.exists(P(raw_dir)) or fs.mkdirs(P(raw_dir)), 'No se puede crear Bronze')
        raw_hdfs = raw_dir + '/origen.xlsx'
        if not fs.exists(P(raw_hdfs)):
            temp = raw_dir + '/_staging_origen.xlsx'
            check(not fs.exists(P(temp)), 'Staging Bronze previo: revisar')
            fs.copyFromLocalFile(False, False, P(excel.resolve().as_uri()), P(temp))
            check(fs.rename(P(temp), P(raw_hdfs)), 'Fallo rename Bronze')
        actual = (spark.read.format('binaryFile').load(raw_hdfs)
                  .select(F.sha2('content', 256).alias('sha')).first())
        check(actual is not None and actual['sha'] == sha, 'Bronze HDFS difiere del Excel')
        def publish(df, target, expected_count, expected_total, count_col):
            stage = target + '_staging'
            if fs.exists(P(target)):
                check(fs.exists(P(target + '/_SUCCESS')), 'Snapshot sin _SUCCESS: ' + target)
                status = 'EXISTENTE_VERIFICADO'
            else:
                check(not fs.exists(P(stage)), 'Staging previo: ' + stage)
                df.coalesce(2).write.mode('errorifexists').parquet(stage)
                check(fs.exists(P(stage + '/_SUCCESS')), 'Staging sin _SUCCESS')
                check(fs.rename(P(stage), P(target)), 'Fallo rename: ' + target)
                status = 'PUBLICADO_Y_VERIFICADO'
            readback = spark.read.parquet(target)
            vals = readback.agg(F.count('*').alias('count'),
                                F.sum(count_col).alias('total')).first()
            check(vals['count'] == expected_count and vals['total'] == expected_total,
                  'Snapshot inconsistente: ' + target)
            return status
        output['bronze'] = raw_hdfs
        output['silver'] = publish(data, root + '/silver',
                                   summary['filas'], summary['total'], 'conexiones')
        output['gold'] = publish(gold, root + '/gold',
                                 gold_check['grupos'], summary['total'], 'conexiones')
        output['estado'] = 'DEMO_BRONZE_SILVER_GOLD_VERIFICADO'
        print('RESULTADO_NEXUS=' + json.dumps(output, ensure_ascii=False), flush=True)
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
