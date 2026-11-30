#!/usr/bin/env python3
"""Prepara Excel F1 de OSIPTEL sin modificar datos oficiales."""

import argparse
import csv
import hashlib
import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from openpyxl import load_workbook
from openpyxl.utils.datetime import from_excel, to_excel

BASE = Path("/srv/osiptel/evidence/nexus_public_demo/excel_f1")
CAMPOS = [
    "fila_excel", "mes_excel", "mes", "empresa",
    "tecnologia", "segmento", "departamento",
    "rango_velocidad", "conexiones_original",
    "conexiones", "estado_validacion", "observaciones",
    "archivo_origen", "sha256_origen"
]

def texto(v):
    return "" if v is None else str(v).strip()

def fecha_excel(valor, epoch):
    if isinstance(valor, datetime):
        fecha = valor.date()
        serial = to_excel(valor, epoch)
    elif isinstance(valor, date):
        fecha = valor
        serial = to_excel(valor, epoch)
    elif isinstance(valor, (int, float)):
        d = from_excel(valor, epoch)
        fecha = d.date() if isinstance(d, datetime) else d
        serial = valor
    else:
        fecha = date.fromisoformat(texto(valor)[:10])
        serial = to_excel(fecha, epoch)

    if not isinstance(fecha, date):
        raise ValueError("Fecha Excel invalida")

    return fecha.isoformat(), str(int(serial))

def preparar(origen):
    if not origen.is_file() or origen.suffix.lower() != ".xlsx":
        raise ValueError("Se requiere un archivo XLSX existente")

    sha = hashlib.sha256(origen.read_bytes()).hexdigest()
    destino = BASE / sha[:20]
    BASE.mkdir(parents=True, exist_ok=True)

    if destino.exists():
        meta = json.loads(
            (destino / "preparacion.json").read_text()
        )
        if meta["sha256_origen"] != sha:
            raise ValueError("Conflicto con resultado existente")
        print("PREPARACION_EXISTENTE_VERIFICADA")
        print(json.dumps(meta, ensure_ascii=False, indent=2))
        return

    temporal = BASE / ("_staging_" + sha[:20])
    if temporal.exists():
        raise ValueError("Existe staging previo; revisar antes de reintentar")

    temporal.mkdir(mode=0o750)
    libro = load_workbook(origen, read_only=True, data_only=True)

    try:
        if "Dataset" not in libro.sheetnames:
            raise ValueError("Falta la hoja Dataset")

        hoja = libro["Dataset"]
        encabezados = [
            texto(hoja.cell(4, c).value)
            for c in range(2, 9)
        ]

        esperados = [
            "Mes", "Empresa", "Tecnologia", "Segmento",
            "Departamento", "Rango Velocidad de Bajada (nominal)",
            "Conexiones"
        ]

        if encabezados != esperados:
            raise ValueError(
                "Encabezados incompatibles: " + str(encabezados)
            )

        total = 0
        suma = 0
        periodos = set()
        vacios = {
            "empresa": 0,
            "departamento": 0,
            "rango_velocidad": 0
        }

        with (temporal / "conexiones_fuente1.csv").open(
            "w", encoding="utf-8", newline=""
        ) as f:
            escritor = csv.writer(f)
            escritor.writerow(CAMPOS)

            for numero, fila in enumerate(
                hoja.iter_rows(
                    min_row=5, max_col=8, values_only=True
                ), start=5
            ):
                valores = fila[1:8]

                if all(v is None for v in valores):
                    continue

                mes, serial = fecha_excel(valores[0], libro.epoch)
                empresa, tecnologia, segmento, departamento, velocidad = [
                    texto(v) for v in valores[1:6]
                ]

                raw = valores[6]
                numero_decimal = Decimal(texto(raw))

                if (
                    not numero_decimal.is_finite()
                    or numero_decimal < 0
                    or numero_decimal != numero_decimal.to_integral_value()
                ):
                    raise ValueError(
                        "Conexiones invalidas en fila " + str(numero)
                    )

                conexiones = int(numero_decimal)

                observaciones = []
                for campo, valor in (
                    ("empresa", empresa),
                    ("departamento", departamento),
                    ("rango_velocidad", velocidad)
                ):
                    if not valor:
                        vacios[campo] += 1
                        observaciones.append("VACIO_" + campo.upper())

                escritor.writerow([
                    numero, serial, mes,
                    empresa, tecnologia, segmento,
                    departamento, velocidad,
                    texto(raw), conexiones,
                    "OBSERVADO" if observaciones else "VALIDO",
                    ";".join(observaciones),
                    origen.name, sha
                ])

                total += 1
                suma += conexiones
                periodos.add(mes[:7])

        meta = {
            "archivo_origen": origen.name,
            "sha256_origen": sha,
            "filas_procesadas": total,
            "filas_rechazadas": 0,
            "suma_conexiones_filas_validas": suma,
            "periodos": len(periodos),
            "primer_mes": min(periodos),
            "ultimo_mes": max(periodos),
            "campos_vacios": vacios,
            "archivo_preparado": str(
                destino / "conexiones_fuente1.csv"
            ),
            "estado": "PREPARADO_AISLADO_SIN_PUBLICAR"
        }

        (temporal / "preparacion.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8"
        )

        temporal.rename(destino)
        print("ADAPTADOR_EXCEL_OK")
        print(json.dumps(meta, ensure_ascii=False, indent=2))

    finally:
        libro.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    args = parser.parse_args()
    preparar(Path(args.input))
