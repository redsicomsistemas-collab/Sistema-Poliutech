# =========================================================
# app.py — MARWHATS (checkpoint) / Poliutech
# Limpio + Roles (ADMIN / USER) + Filtro por Responsable
# =========================================================
from __future__ import annotations

import os, io, csv, sys, math, re, json, traceback, unicodedata, smtplib, zipfile, logging, base64, secrets, hashlib, shutil, threading
import mimetypes
import requests
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from typing import Iterable, Optional, List
from urllib.parse import urlparse
from pathlib import Path
from functools import wraps
from email.message import EmailMessage
from email.utils import formataddr, getaddresses, parseaddr
from html import escape
import xml.etree.ElementTree as ET
from contabilidad_access import can_access_contabilidad, can_access_facturas_recibidas
from utils.pdf_conditions import format_pdf_condition_lines
from itsdangerous import URLSafeTimedSerializer, BadSignature, SignatureExpired
from werkzeug.utils import secure_filename
try:
    import firebase_admin
    from firebase_admin import credentials as firebase_credentials
    from firebase_admin import messaging as firebase_messaging
except Exception:
    firebase_admin = None
    firebase_credentials = None
    firebase_messaging = None


# -------------------------------
# Condiciones comerciales
# -------------------------------
# Ya no se agregan condiciones por defecto. Solo se exporta lo capturado
# por el usuario y, cuando aplique, la trazabilidad de la zona.
DEFAULT_CONDICIONES: list[str] = []
VALID_ESTATUS_SEGUIMIENTO = [
    "0%",
    "5%",
    "10%",
    "20%",
    "30%",
    "40%",
    "50%",
    "60%",
    "70%",
    "80%",
    "90%",
    "95%",
    "100%",
    "GANADA",
    "CONTRATADA",
    "DECLINADA",
    "TERMINADA",
]
PORCENTAJES_SEGUIMIENTO = [f"{porcentaje}%" for porcentaje in range(0, 101, 10)]
VALID_ESTATUS_APROBACION = [
    "APROBADA",
    "RECHAZADA",
    "EN REVISIÓN",
]
VALID_ESTATUS = VALID_ESTATUS_SEGUIMIENTO
ESTATUS_COTIZACION_GANADA = {"100%", "GANADA", "CONTRATADA", "CON CONTRATO", "CONTRATO", "APROBADA", "APROBADO"}
ESTATUS_COTIZACION_PERDIDA = {"0%", "0 %", "PERDIDA", "PÉRDIDA", "RECHAZADA", "RECHAZADO", "DECLINADA", "DECLINADO"}
ESPECIALIDADES_COTIZACION = [
    "Waterproofing",
    "Pisos",
    "Fireproofing",
    "Reforzamiento E.",
    "Suministro",
    "Acabados",
    "Inyección",
    "Construcción",
]
REGIONES_COTIZACION = ["MÉXICO", "LATAM", "USA"]


def normalize_region(value, default="MÉXICO") -> str:
    raw = unicodedata.normalize("NFKD", str(value or ""))
    normalized = "".join(ch for ch in raw if not unicodedata.combining(ch)).strip().upper()
    aliases = {
        "USA": "USA",
        "US": "USA",
        "EEUU": "USA",
        "EE UU": "USA",
        "ESTADOS UNIDOS": "USA",
        "MEXICO": "MÉXICO",
        "MX": "MÉXICO",
        "LATAM": "LATAM",
        "LATAM 8": "LATAM",
        "LATAM8": "LATAM",
        # Compatibilidad con cotizaciones creadas antes del cambio de nombre.
        "PANAMA": "LATAM",
        "PA": "LATAM",
    }
    if normalized in aliases:
        return aliases[normalized]
    return default if default in REGIONES_COTIZACION else ""


def _cotizacion_region_predicate(region: str):
    """Devuelve el filtro SQL de una sucursal, incluyendo datos históricos."""
    region = normalize_region(region, default="")
    normalized = db.func.upper(db.func.trim(db.func.coalesce(Cotizacion.region, "")))
    if region == "USA":
        return normalized.in_(("USA", "US", "EEUU", "EE UU", "ESTADOS UNIDOS"))
    if region == "LATAM":
        return normalized.in_(("LATAM", "LATAM 8", "LATAM8", "PANAMÁ", "PANAMA", "PA"))
    if region == "MÉXICO":
        # Todo registro histórico que no identifica otra sucursal pertenece a México.
        return ~normalized.in_((
            "USA", "US", "EEUU", "EE UU", "ESTADOS UNIDOS",
            "LATAM", "LATAM 8", "LATAM8", "PANAMÁ", "PANAMA", "PA",
        ))
    return None
PROSPECT_STATUS_OPTIONS = [
    "PENDIENTE",
    "CONTACTADO",
    "COTIZADO",
    "FINALIZADO",
    "RECHAZADO",
]
TICKET_STATUS_OPTIONS = ["EN REVISION", "RESUELTO", "CERRADO"]
TICKET_STATUS_META = {
    "EN REVISION": {
        "label": "En revisión",
        "description": "Soporte está trabajando en la solicitud.",
        "icon": "🛠️",
        "color": "primary",
    },
    "RESUELTO": {
        "label": "Resuelto",
        "description": "El trabajo terminó y el solicitante está comprobando el resultado.",
        "icon": "👀",
        "color": "warning",
    },
    "CERRADO": {
        "label": "Cerrado",
        "description": "El solicitante confirmó que está satisfecho con el resultado.",
        "icon": "✅",
        "color": "success",
    },
}
TICKET_PRIORITY_OPTIONS = ["BAJA", "MEDIA", "ALTA", "URGENTE"]
TICKET_CATEGORY_OPTIONS = ["GENERAL", "SISTEMA", "COTIZACIONES", "COMPRAS", "FACTURACION", "APP MOVIL"]
TICKET_ALLOWED_EXTENSIONS = {
    ".png", ".jpg", ".jpeg", ".webp", ".gif",
    ".pdf", ".txt", ".log", ".csv", ".xlsx", ".xls", ".doc", ".docx",
}
TICKET_MAX_ATTACHMENTS = 6
PROVIDER_NUMBERS_SEED_JSON = Path(__file__).resolve().parent / "provider_numbers.json"
_configured_provider_numbers_json = (os.getenv("PROVIDER_NUMBERS_JSON_PATH") or "").strip()
if _configured_provider_numbers_json:
    PROVIDER_NUMBERS_JSON = Path(_configured_provider_numbers_json).expanduser().resolve()
elif Path("/data").is_dir():
    # Render reemplaza el checkout en cada deploy; el disco montado en /data sí
    # conserva las altas capturadas entre versiones.
    PROVIDER_NUMBERS_JSON = Path("/data/provider_numbers.json")
else:
    PROVIDER_NUMBERS_JSON = PROVIDER_NUMBERS_SEED_JSON
PROVIDER_NUMBERS_XLSX = Path.home() / "Downloads" / "NUMEROS DE PROVEEDOR POLIUTECH.xlsx"
REGISTRO_OBRAS_JSON = Path(__file__).resolve().parent / "registro_obras.json"
OPENAI_API_KEY = (os.getenv("OPENAI_API_KEY") or "").strip()
OPENAI_TRANSCRIBE_MODEL = (os.getenv("OPENAI_TRANSCRIBE_MODEL") or "gpt-4o-mini-transcribe").strip()
XLSX_NS = {
    "a": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
    "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
    "p": "http://schemas.openxmlformats.org/package/2006/relationships",
}

VOICE_TRANSCRIPTION_PROMPT = (
    "Transcribe audio en espanol de Mexico para captura de cotizaciones. "
    "Conserva y favorece estas etiquetas cuando se escuchen: CLIENTE, EMPRESA, CORREO, TELEFONO, CIUDAD, "
    "CONCEPTO, OTRO CONCEPTO, UNIDAD, CANTIDAD, PRECIO, SISTEMA. "
    "No inventes datos. Si el hablante dice arroba, punto com, metro cuadrado o metros cuadrados, "
    "transcribelos de forma util y legible."
)



def _split_notas_y_zona(notas_raw: str) -> tuple[str, str]:
    notas_raw = (notas_raw or "").strip()
    extras = []
    zona_line = ""
    for ln in notas_raw.splitlines():
        s = ln.strip()
        if not s:
            continue
        if s.lower().startswith("zona:"):
            zona_line = s
        else:
            extras.append(s)
    return "\n".join(extras).strip(), zona_line

def _condiciones_comerciales_finales(notas_raw: str) -> list[str]:
    extras_txt, zona_line = _split_notas_y_zona(notas_raw)
    items = list(DEFAULT_CONDICIONES)
    if zona_line:
        items.append(zona_line)
    if extras_txt:
        for ln in extras_txt.splitlines():
            s = ln.strip()
            if s:
                items.append(s)
    return items


def _excel_col_to_index(ref: str) -> int:
    letters = "".join(ch for ch in (ref or "") if ch.isalpha()).upper()
    idx = 0
    for ch in letters:
        idx = (idx * 26) + (ord(ch) - 64)
    return max(idx - 1, 0)


def _xlsx_cell_text(cell, shared_strings: list[str]) -> str:
    cell_type = cell.attrib.get("t")
    if cell_type == "inlineStr":
        return "".join((node.text or "") for node in cell.findall(".//a:t", XLSX_NS)).strip()

    value_node = cell.find("a:v", XLSX_NS)
    raw_value = "" if value_node is None or value_node.text is None else value_node.text
    if cell_type == "s" and raw_value != "":
        try:
            return str(shared_strings[int(raw_value)]).strip()
        except Exception:
            return ""
    return str(raw_value).strip()


def _load_provider_numbers_from_xlsx() -> list[dict]:
    if not PROVIDER_NUMBERS_XLSX.exists():
        return []

    with zipfile.ZipFile(PROVIDER_NUMBERS_XLSX) as workbook_zip:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in workbook_zip.namelist():
            shared_root = ET.fromstring(workbook_zip.read("xl/sharedStrings.xml"))
            for item in shared_root.findall("a:si", XLSX_NS):
                shared_strings.append(
                    "".join((node.text or "") for node in item.findall(".//a:t", XLSX_NS)).strip()
                )

        workbook_root = ET.fromstring(workbook_zip.read("xl/workbook.xml"))
        rels_root = ET.fromstring(workbook_zip.read("xl/_rels/workbook.xml.rels"))
        rel_map = {
            rel.attrib.get("Id"): rel.attrib.get("Target", "")
            for rel in rels_root.findall("p:Relationship", XLSX_NS)
        }

        target_sheet = None
        for sheet in workbook_root.findall("a:sheets/a:sheet", XLSX_NS):
            sheet_name = (sheet.attrib.get("name") or "").strip().lower()
            rel_id = sheet.attrib.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
            if rel_id and sheet_name == "table 2":
                target = rel_map.get(rel_id, "")
                if target:
                    target_sheet = f"xl/{target.lstrip('/')}"
                    break

        if not target_sheet or target_sheet not in workbook_zip.namelist():
            return []

        sheet_root = ET.fromstring(workbook_zip.read(target_sheet))
        rows = sheet_root.findall("a:sheetData/a:row", XLSX_NS)
        parsed_rows: list[list[str]] = []

        for row in rows:
            values_by_col: dict[int, str] = {}
            for cell in row.findall("a:c", XLSX_NS):
                ref = cell.attrib.get("r", "")
                values_by_col[_excel_col_to_index(ref)] = _xlsx_cell_text(cell, shared_strings)

            if not values_by_col:
                continue

            max_col = max(values_by_col)
            parsed_rows.append([values_by_col.get(col, "").strip() for col in range(max_col + 1)])

        if not parsed_rows:
            return []

        data_rows = parsed_rows[1:]
        records: list[dict] = []
        for idx, row in enumerate(data_rows, start=1):
            numero = row[0].strip() if len(row) > 0 else ""
            empresa = row[1].strip() if len(row) > 1 else ""
            razon_social = row[2].strip() if len(row) > 2 else ""
            if not any([numero, empresa, razon_social]):
                continue
            records.append({
                "id": idx,
                "numero": numero,
                "empresa": empresa,
                "razon_social_poliutech": razon_social,
                "relacion": "PROVEEDOR",
                "contacto": "",
                "telefono": "",
                "correo": "",
                "credito": False,
                "monto_credito": "",
                "plazo_credito_dias": "",
            })
        return records


def _save_provider_numbers(rows: list[dict]) -> None:
    PROVIDER_NUMBERS_JSON.parent.mkdir(parents=True, exist_ok=True)
    temp_path = PROVIDER_NUMBERS_JSON.with_name(
        f".{PROVIDER_NUMBERS_JSON.name}.{secrets.token_hex(8)}.tmp"
    )
    try:
        temp_path.write_text(
            json.dumps(rows, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        temp_path.replace(PROVIDER_NUMBERS_JSON)
    finally:
        temp_path.unlink(missing_ok=True)


def _normalize_provider_row(row: Optional[dict], idx: int) -> dict:
    row = row or {}
    relacion = str(row.get("relacion", "")).strip().upper()
    if relacion not in {"CLIENTE", "PROVEEDOR"}:
        relacion = "PROVEEDOR"
    credito = bool(row.get("credito", False))
    plazo_credito_dias: int | str = ""
    if credito:
        try:
            plazo_credito_dias = int(str(row.get("plazo_credito_dias", "")).strip())
            if plazo_credito_dias < 0 or plazo_credito_dias > 3650:
                plazo_credito_dias = ""
        except (TypeError, ValueError):
            plazo_credito_dias = ""
    return {
        "id": idx,
        "numero": str(row.get("numero", "")).strip(),
        "empresa": str(row.get("empresa", "")).strip(),
        "razon_social_poliutech": str(row.get("razon_social_poliutech", "")).strip(),
        "relacion": relacion,
        "contacto": str(row.get("contacto", "")).strip(),
        "telefono": str(row.get("telefono", "")).strip(),
        "correo": str(row.get("correo", "")).strip(),
        "credito": credito,
        "monto_credito": str(row.get("monto_credito", "")).strip() if credito else "",
        "plazo_credito_dias": plazo_credito_dias,
    }


def _load_provider_numbers() -> list[dict]:
    if PROVIDER_NUMBERS_JSON.exists():
        try:
            data = json.loads(PROVIDER_NUMBERS_JSON.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return [_normalize_provider_row(row, idx) for idx, row in enumerate(data, start=1)]
            raise ValueError("el contenido no es una lista")
        except Exception as exc:
            # No sustituir silenciosamente un archivo dañado por un catálogo
            # vacío: eso aparenta que todos los registros fueron borrados.
            raise RuntimeError(f"No se pudo leer {PROVIDER_NUMBERS_JSON}: {exc}") from exc

    if PROVIDER_NUMBERS_JSON != PROVIDER_NUMBERS_SEED_JSON and PROVIDER_NUMBERS_SEED_JSON.exists():
        try:
            data = json.loads(PROVIDER_NUMBERS_SEED_JSON.read_text(encoding="utf-8"))
            if isinstance(data, list):
                seeded = [_normalize_provider_row(row, idx) for idx, row in enumerate(data, start=1)]
                _save_provider_numbers(seeded)
                return seeded
        except Exception as exc:
            raise RuntimeError(f"No se pudo migrar {PROVIDER_NUMBERS_SEED_JSON}: {exc}") from exc

    seeded = _load_provider_numbers_from_xlsx()
    _save_provider_numbers(seeded)
    return seeded


def _normalize_registro_obra_row(row: Optional[dict], idx: int) -> dict:
    row = row or {}
    try:
        row_id = int(row.get("id") or 0)
    except Exception:
        row_id = 0
    return {
        "id": row_id,
        "numero": str(row.get("numero", "")).strip(),
        "obra": str(row.get("obra", "")).strip(),
        "ubicacion": str(row.get("ubicacion", "")).strip(),
        "encargado": str(row.get("encargado", "")).strip(),
        "puesto": str(row.get("puesto", "")).strip(),
        "telefono": str(row.get("telefono", "")).strip(),
        "correo": str(row.get("correo", "")).strip(),
        "responsable": str(row.get("responsable", "")).strip(),
    }


def _clean_registro_obra_excel_value(value: object) -> str:
    text = str(value or "").strip()
    if text in {'"', "-", "—", "N/A", "n/a"}:
        return ""
    return text


def _normalize_registro_obra_phone(value: object) -> str:
    text = _clean_registro_obra_excel_value(value)
    if not text:
        return ""
    try:
        if re.fullmatch(r"\d+(?:\.\d+)?E\d+", text, re.IGNORECASE):
            text = format(int(float(text)), "d")
    except Exception:
        pass
    return text


def _registro_obra_duplicate_key(row: dict) -> tuple[str, str, str, str, str]:
    def norm(value: object) -> str:
        raw = str(value or "").strip()
        normalized = unicodedata.normalize("NFKD", raw)
        return "".join(ch for ch in normalized if not unicodedata.combining(ch)).lower().strip()

    return (
        norm(row.get("obra")),
        norm(row.get("ubicacion")),
        norm(row.get("encargado")),
        norm(row.get("telefono")),
        norm(row.get("correo")),
    )


def _registro_obra_to_row(item: "RegistroObra", idx: Optional[int] = None) -> dict:
    position = idx if idx is not None else (item.id or 0)
    row = _normalize_registro_obra_row({
        "numero": item.numero,
        "obra": item.obra,
        "ubicacion": item.ubicacion,
        "encargado": item.encargado,
        "puesto": item.puesto,
        "telefono": item.telefono,
        "correo": item.correo,
        "responsable": item.responsable,
    }, position)
    row["id"] = item.id
    row["numero"] = str(position)
    row["seguimiento_count"] = len(item.seguimientos or [])
    return row


def _load_registro_obras() -> list[dict]:
    items = RegistroObra.query.order_by(RegistroObra.numero.asc(), RegistroObra.id.asc()).all()
    return [_registro_obra_to_row(item, idx) for idx, item in enumerate(items, start=1)]


def _registro_obras_filters_from_request() -> dict[str, str]:
    return {
        "obra": (request.args.get("obra") or "").strip().lower(),
        "responsable": (request.args.get("responsable") or "").strip().lower(),
    }


def _registro_obra_matches_filters(row: dict, filters: dict[str, str]) -> bool:
    for field, needle in filters.items():
        if not needle:
            continue
        value = str(row.get(field, "")).strip().lower()
        if field == "responsable" and value != needle:
            return False
        if field != "responsable" and needle not in value:
            return False
    return True


def _filter_registro_obras(rows: list[dict], filters: dict[str, str]) -> list[dict]:
    filtered = [row for row in rows if _registro_obra_matches_filters(row, filters)]
    if is_admin():
        return filtered
    ra = (responsable_actual() or "").strip().lower()
    if not ra:
        return []
    return [row for row in filtered if (row.get("responsable") or "").strip().lower() == ra]


def _sync_cliente_from_registro_obra(row: dict) -> None:
    nombre_cliente = (row.get("encargado") or "").strip()
    empresa = (row.get("obra") or "").strip()
    if not nombre_cliente:
        return

    query = Cliente.query.filter(db.func.lower(Cliente.nombre_cliente) == nombre_cliente.lower())
    if empresa:
        query = query.filter(db.func.lower(Cliente.empresa) == empresa.lower())
    cliente = query.first()
    if not cliente:
        cliente = Cliente(nombre_cliente=nombre_cliente, empresa=empresa or None)
        db.session.add(cliente)

    responsable = (row.get("responsable") or "").strip()
    cliente.responsable = responsable or cliente.responsable
    cliente.correo = (row.get("correo") or "").strip() or cliente.correo
    cliente.telefono = (row.get("telefono") or "").strip() or cliente.telefono
    cliente.direccion = (row.get("ubicacion") or "").strip() or cliente.direccion


def _registro_obra_email_body() -> str:
    return (
        "Buen día,\n\n"
        "Con gusto de saludarlo y de acuerdo a la plática que pudimos sostener con usted o un representante de su empresa, por medio del presente, nos permitimos presentar a Corporativo Poliutech, una empresa especializada en la aplicación de recubrimientos para la construcción. Contamos con certificaciones como aplicadores en pisos epóxicos, impermeabilizantes, poliureas, pinturas y diversos recubrimientos especializados para proyectos en los sectores industrial, comercial, público y privado.\n\n"
        "Nos distinguimos por adaptarnos a los requerimientos de nuestros clientes, optimizando al máximo los recursos y espacios disponibles para garantizar soluciones eficientes y de alta calidad.\n\n"
        "Adjunto a este correo encontrará nuestro CV empresarial, donde podrá conocer más sobre nuestros servicios y proyectos.\n\n"
        "Quedamos a sus órdenes para cualquier necesidad o consulta.\n\n"
        "Atentamente Poliutech Recubrimientos Especializados"
    )


def _send_registro_obra_email(row: dict) -> None:
    recipients = _parse_email_list(row.get("correo"))
    if not recipients:
        raise ValueError("El registro no tiene correo destino.")
    if not REGISTRO_MAIL_ATTACHMENT.exists():
        raise FileNotFoundError(f"No se encontró el adjunto requerido: {REGISTRO_MAIL_ATTACHMENT.name}")

    msg = EmailMessage()
    msg["Subject"] = "En poliutech queremos trabajar a tu lado"
    msg["From"] = f"Poliutech <{REGISTRO_MAIL_FROM}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(_registro_obra_email_body())

    attachment_bytes = REGISTRO_MAIL_ATTACHMENT.read_bytes()
    msg.add_attachment(
        attachment_bytes,
        maintype="application",
        subtype="pdf",
        filename=REGISTRO_MAIL_ATTACHMENT.name,
    )

    _send_smtp_message(msg, to_addrs=recipients, prefer_registration=True)


def _save_registro_obras(rows: list[dict]) -> None:
    existing = {item.id: item for item in RegistroObra.query.all()}
    seen_ids: set[int] = set()
    for idx, raw_row in enumerate(rows, start=1):
        row = _normalize_registro_obra_row(raw_row, idx)
        row_id = row.get("id")
        item = existing.get(row_id) if isinstance(row_id, int) and row_id > 0 else None
        if item is None:
            item = RegistroObra()
            db.session.add(item)
            db.session.flush()
        seen_ids.add(item.id)
        item.numero = idx
        item.obra = row.get("obra", "")
        item.ubicacion = row.get("ubicacion", "")
        item.encargado = row.get("encargado", "")
        item.puesto = row.get("puesto", "")
        item.telefono = row.get("telefono", "")
        item.correo = row.get("correo", "")
        item.responsable = row.get("responsable", "")
        raw_row["id"] = item.id
        raw_row["numero"] = str(idx)

    for item_id, item in existing.items():
        if item_id not in seen_ids:
            db.session.delete(item)


def _migrate_registro_obras_from_json() -> None:
    if RegistroObra.query.first() or not REGISTRO_OBRAS_JSON.exists():
        return

    try:
        data = json.loads(REGISTRO_OBRAS_JSON.read_text(encoding="utf-8"))
        if not isinstance(data, list):
            return

        rows = [_normalize_registro_obra_row(row, idx) for idx, row in enumerate(data, start=1)]
        _save_registro_obras(rows)
        for row in rows:
            _sync_cliente_from_registro_obra(row)
        db.session.commit()
        print(f"✅ Migrados {len(rows)} registros de obras desde JSON a base de datos.")
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(registro_obra.migracion_json):", e)


def _load_registro_obras_from_xlsx(file_bytes: bytes, default_responsable: str = "") -> list[dict]:
    with zipfile.ZipFile(io.BytesIO(file_bytes)) as workbook_zip:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in workbook_zip.namelist():
            shared_root = ET.fromstring(workbook_zip.read("xl/sharedStrings.xml"))
            for item in shared_root.findall("a:si", XLSX_NS):
                shared_strings.append(
                    "".join((node.text or "") for node in item.findall(".//a:t", XLSX_NS)).strip()
                )

        workbook_root = ET.fromstring(workbook_zip.read("xl/workbook.xml"))
        rels_root = ET.fromstring(workbook_zip.read("xl/_rels/workbook.xml.rels"))
        rel_map = {
            rel.attrib.get("Id"): rel.attrib.get("Target", "")
            for rel in rels_root.findall("p:Relationship", XLSX_NS)
        }

        first_sheet_path = None
        for sheet in workbook_root.findall("a:sheets/a:sheet", XLSX_NS):
            rel_id = sheet.attrib.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
            target = rel_map.get(rel_id or "", "")
            if target:
                first_sheet_path = f"xl/{target.lstrip('/')}"
                break

        if not first_sheet_path or first_sheet_path not in workbook_zip.namelist():
            return []

        sheet_root = ET.fromstring(workbook_zip.read(first_sheet_path))
        parsed_rows: list[list[str]] = []
        for row in sheet_root.findall("a:sheetData/a:row", XLSX_NS):
            values_by_col: dict[int, str] = {}
            for cell in row.findall("a:c", XLSX_NS):
                ref = cell.attrib.get("r", "")
                values_by_col[_excel_col_to_index(ref)] = _xlsx_cell_text(cell, shared_strings)
            if not values_by_col:
                continue
            max_col = max(values_by_col)
            parsed_rows.append([values_by_col.get(col, "").strip() for col in range(max_col + 1)])

    if not parsed_rows:
        return []

    header_aliases = {
        "numero": "numero",
        "n°": "numero",
        "no": "numero",
        "obra": "obra",
        "ubicacion": "ubicacion",
        "encargado": "encargado",
        "puesto": "puesto",
        "telefono": "telefono",
        "correo": "correo",
        "responsable": "responsable",
    }
    column_map: dict[str, int] = {}
    header_row_index = -1
    for idx, row in enumerate(parsed_rows):
        current_map: dict[str, int] = {}
        for col_idx, value in enumerate(row):
            key = _normalize_text_for_match(value).replace(".", "")
            if key in header_aliases:
                current_map[header_aliases[key]] = col_idx
        if "obra" in current_map:
            column_map = current_map
            header_row_index = idx
            break

    if header_row_index < 0:
        return []

    imported_rows: list[dict] = []
    for row in parsed_rows[header_row_index + 1:]:
        obra = _clean_registro_obra_excel_value(row[column_map["obra"]]) if "obra" in column_map and len(row) > column_map["obra"] else ""
        ubicacion = _clean_registro_obra_excel_value(row[column_map["ubicacion"]]) if "ubicacion" in column_map and len(row) > column_map["ubicacion"] else ""
        encargado = _clean_registro_obra_excel_value(row[column_map["encargado"]]) if "encargado" in column_map and len(row) > column_map["encargado"] else ""
        puesto = _clean_registro_obra_excel_value(row[column_map["puesto"]]) if "puesto" in column_map and len(row) > column_map["puesto"] else ""
        telefono = _normalize_registro_obra_phone(row[column_map["telefono"]]) if "telefono" in column_map and len(row) > column_map["telefono"] else ""
        correo = _clean_registro_obra_excel_value(row[column_map["correo"]]) if "correo" in column_map and len(row) > column_map["correo"] else ""
        responsable = _clean_registro_obra_excel_value(row[column_map["responsable"]]) if "responsable" in column_map and len(row) > column_map["responsable"] else ""
        if not any([obra, ubicacion, encargado, puesto, telefono, correo, responsable]):
            continue
        imported_rows.append(_normalize_registro_obra_row({
            "numero": "",
            "obra": obra,
            "ubicacion": ubicacion,
            "encargado": encargado,
            "puesto": puesto,
            "telefono": telefono,
            "correo": correo,
            "responsable": responsable or default_responsable,
        }, len(imported_rows) + 1))

    return imported_rows


def _mobile_json_error(message: str, status: int = 400):
    return jsonify({"ok": False, "error": message}), status


def _mobile_token_serializer() -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(current_app.secret_key, salt="registro-obras-mobile")


def _issue_mobile_token(user: Usuario) -> str:
    return _mobile_token_serializer().dumps({"user_id": user.id})


def _mobile_user_from_token() -> Optional[Usuario]:
    auth_header = (request.headers.get("Authorization") or "").strip()
    if not auth_header.lower().startswith("bearer "):
        return None
    token = auth_header[7:].strip()
    if not token:
        return None
    try:
        payload = _mobile_token_serializer().loads(token, max_age=60 * 60 * 24 * 30)
    except (BadSignature, SignatureExpired):
        return None
    user_id = payload.get("user_id")
    if not user_id:
        return None
    return Usuario.query.get(int(user_id))


def _mobile_user_is_admin(user: Usuario) -> bool:
    return ((getattr(user, "rol", "") or "").upper() == "ADMIN")


def _mobile_user_responsable(user: Usuario) -> str:
    return _usuario_nombre_representante(user)


def require_mobile_auth(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = _mobile_user_from_token()
        if not user:
            return _mobile_json_error("No autorizado.", 401)
        g.mobile_user = user
        return fn(*args, **kwargs)
    return wrapper


def _mobile_user_can_access_quote(user: Usuario, cot: Cotizacion) -> bool:
    if _mobile_user_is_admin(user):
        return True
    return (cot.responsable or "").strip().lower() == _mobile_user_responsable(user).lower()


def _mobile_quote_pdf_url(cot_id: int) -> str:
    url = url_for("api_mobile_quote_pdf", cot_id=cot_id, _external=True)
    if url.startswith("http://"):
        return "https://" + url[len("http://"):]
    return url


VOICE_NUMBER_WORDS = {
    "un": 1,
    "uno": 1,
    "una": 1,
    "primer": 1,
    "primero": 1,
    "dos": 2,
    "tres": 3,
    "cuatro": 4,
    "cinco": 5,
    "seis": 6,
    "siete": 7,
    "ocho": 8,
    "nueve": 9,
    "diez": 10,
    "once": 11,
    "doce": 12,
    "trece": 13,
    "catorce": 14,
    "quince": 15,
    "veinte": 20,
}
VOICE_STOPWORDS = {
    "cotiza", "cotizar", "cotizacion", "cotízame", "cotizame", "quiero", "necesito",
    "agrega", "agregar", "para", "del", "de", "la", "el", "los", "las", "un", "una",
    "por", "con", "color", "acabado", "cliente", "nombre", "favor", "favor,", "metros",
    "metro", "piezas", "pieza", "pza", "pz", "m2", "mt2", "x", "mas", "ademas",
    "cotiza:", "cotizar:", "precio", "unitario", "medida", "medidas", "ancho", "alto",
}


def _voice_normalize_text(value: str) -> str:
    raw = str(value or "").strip().lower()
    raw = unicodedata.normalize("NFKD", raw)
    raw = "".join(ch for ch in raw if not unicodedata.combining(ch))
    raw = raw.replace("\n", " ")
    raw = re.sub(r"[^\w\s\.,x/-]", " ", raw)
    raw = re.sub(r"\s+", " ", raw)
    return raw.strip()


def _voice_parse_number(value, default: float = 0.0) -> float:
    if value is None:
        return default
    try:
        raw = str(value).strip()
        if not raw:
            return default
        raw = re.sub(r"[^\d,.\-]", "", raw)
        if not raw:
            return default
        if "," in raw and "." in raw:
            if raw.rfind(",") > raw.rfind("."):
                raw = raw.replace(".", "").replace(",", ".")
            else:
                raw = raw.replace(",", "")
        elif "," in raw:
            parts = raw.split(",")
            if len(parts) == 2 and len(parts[1]) == 3 and len(parts[0]) >= 1:
                raw = "".join(parts)
            else:
                raw = raw.replace(",", ".")
        elif "." in raw:
            parts = raw.split(".")
            if len(parts) == 2 and len(parts[1]) == 3 and len(parts[0]) >= 1:
                raw = "".join(parts)
        return float(raw)
    except Exception:
        return default


def _voice_parse_number_word(value: str) -> Optional[float]:
    token = _voice_normalize_text(value).strip()
    if token in VOICE_NUMBER_WORDS:
        return float(VOICE_NUMBER_WORDS[token])
    return None


def _voice_extract_client(command_text: str) -> str:
    patterns = [
        r"(?:cliente|para cliente|a nombre de)\s+([a-z0-9áéíóúñ .-]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, command_text, flags=re.IGNORECASE)
        if match:
            client = re.split(
                r"\b(?:"
                r"concepto|descripcion|descripción|cantidad|cant(?:idad)?|precio(?:\s+unitario)?|"
                r"empresa|razon\s+social|razón\s+social|correo|telefono|teléfono|celular|movil|móvil|"
                r"responsable|contacto|atencion|atención|ciudad|municipio|"
                r"sistema|color|acabado|condicion|condición"
                r")\b",
                match.group(1),
                maxsplit=1,
                flags=re.IGNORECASE,
            )[0]
            client = re.split(r"\b(?:con|medida|medidas)\b", client, maxsplit=1, flags=re.IGNORECASE)[0]
            return _voice_clean_field(client).title()
    return ""


def _voice_clean_field(value: str) -> str:
    cleaned = re.sub(r"\s+", " ", str(value or "").strip())
    return cleaned.strip(" ,.-")


def _voice_extract_company(command_text: str) -> str:
    patterns = [
        r"(?:empresa|razon social|razón social)\s+([a-z0-9áéíóúñ.&,\-/ ]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, command_text, flags=re.IGNORECASE)
        if match:
            value = re.split(
                r"\b(?:correo|telefono|teléfono|ciudad|responsable|concepto|cantidad|precio)\b",
                match.group(1),
                maxsplit=1,
                flags=re.IGNORECASE,
            )[0]
            return _voice_clean_field(value).title()
    return ""


def _voice_extract_email(command_text: str) -> str:
    match = re.search(r"\b([A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,})\b", command_text, flags=re.IGNORECASE)
    return match.group(1).strip() if match else ""


def _voice_extract_phone(command_text: str) -> str:
    explicit = re.search(
        r"(?:telefono|teléfono|celular|movil|móvil|whatsapp)\s+([0-9\-\+\(\)\s]{8,})",
        command_text,
        flags=re.IGNORECASE,
    )
    candidate = explicit.group(1) if explicit else ""
    if not candidate:
        any_phone = re.search(r"\b(?:\+?\d[\d\-\(\)\s]{8,}\d)\b", command_text)
        candidate = any_phone.group(0) if any_phone else ""
    digits = re.sub(r"\D", "", candidate)
    if len(digits) < 8:
        return ""
    return digits


def _voice_extract_city(command_text: str) -> str:
    patterns = [
        r"(?:ciudad|municipio)\s+([a-z0-9áéíóúñ.\- ]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, command_text, flags=re.IGNORECASE)
        if match:
            value = re.split(
                r"\b(?:correo|telefono|teléfono|responsable|concepto|cantidad|precio)\b",
                match.group(1),
                maxsplit=1,
                flags=re.IGNORECASE,
            )[0]
            return _voice_clean_field(value).title()
    return ""


def _voice_extract_contact_responsible(command_text: str) -> str:
    patterns = [
        r"(?:responsable|contacto|atencion|atención)\s+([a-z0-9áéíóúñ.\- ]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, command_text, flags=re.IGNORECASE)
        if match:
            value = re.split(
                r"\b(?:correo|telefono|teléfono|ciudad|concepto|cantidad|precio)\b",
                match.group(1),
                maxsplit=1,
                flags=re.IGNORECASE,
            )[0]
            return _voice_clean_field(value).title()
    return ""


def _voice_strip_client_phrase(command_text: str) -> str:
    cleaned = str(command_text or "")
    cleaned = re.sub(
        r"(?i)\b(?:para cliente|cliente|a nombre de)\s+([a-z0-9áéíóúñ .-]+?)"
        r"(?=\b(?:concepto|descripcion|descripción|cantidad|precio|empresa|correo|telefono|teléfono|"
        r"responsable|ciudad|sistema|color|acabado|condicion|condición)\b|$)",
        " ",
        cleaned,
    )
    cleaned = re.sub(r"\s+", " ", cleaned)
    return cleaned.strip(" ,.-")


def _voice_extract_dimensions(command_text: str) -> tuple[Optional[float], Optional[float]]:
    match = re.search(
        r"(\d+(?:[\.,]\d+)?)\s*(?:m|mt|mts|metros)?\s*(?:x|por)\s*(\d+(?:[\.,]\d+)?)\s*(?:m|mt|mts|metros)?",
        command_text,
        flags=re.IGNORECASE,
    )
    if not match:
        return None, None
    width = _voice_parse_number(match.group(1))
    height = _voice_parse_number(match.group(2))
    if width <= 0 or height <= 0:
        return None, None
    return width, height


def _voice_extract_quantity(command_text: str) -> Optional[float]:
    match = re.search(r"^\s*(\d+(?:[\.,]\d+)?)\s*(?:piezas?|pieza|pzas?|pz)?\b", command_text)
    if match:
        quantity = _voice_parse_number(match.group(1), 1.0)
        return quantity if quantity > 0 else None
    first_word = command_text.split(" ", 1)[0].strip()
    word_quantity = _voice_parse_number_word(first_word)
    if word_quantity is not None:
        return word_quantity
    match = re.search(r"\b(\d+(?:[\.,]\d+)?)\s*(?:piezas?|pieza|pzas?|pz)\b", command_text)
    if match:
        quantity = _voice_parse_number(match.group(1), 1.0)
        return quantity if quantity > 0 else None
    match = re.search(
        r"\bcantidad(?:\s+de)?\s+(\d+(?:[\.,]\d+)?)\b",
        command_text,
        flags=re.IGNORECASE,
    )
    if match:
        quantity = _voice_parse_number(match.group(1), 1.0)
        return quantity if quantity > 0 else None
    match = re.search(
        r"\bcantidad(?:\s+de)?\s+(un|uno|una|dos|tres|cuatro|cinco|seis|siete|ocho|nueve|diez|once|doce|trece|catorce|quince|veinte)\b",
        command_text,
        flags=re.IGNORECASE,
    )
    if match:
        quantity = _voice_parse_number_word(match.group(1))
        return quantity if quantity and quantity > 0 else None
    match = re.search(
        r"\b(\d+(?:[\.,]\d+)?)\s*(?:hectareas?|hectáreas?|ha|m2|mt2|metros?\s+cuadrados?|ml|metros?\s+lineales?)\b",
        command_text,
        flags=re.IGNORECASE,
    )
    if match:
        quantity = _voice_parse_number(match.group(1), 1.0)
        return quantity if quantity > 0 else None
    match = re.search(
        r"\b(un|uno|una|dos|tres|cuatro|cinco|seis|siete|ocho|nueve|diez|once|doce|trece|catorce|quince|veinte)\s*"
        r"(?:hectareas?|hectáreas?|ha|m2|mt2|metros?\s+cuadrados?|ml|metros?\s+lineales?)\b",
        command_text,
        flags=re.IGNORECASE,
    )
    if match:
        quantity = _voice_parse_number_word(match.group(1))
        return quantity if quantity and quantity > 0 else None
    return None


def _voice_extract_price(command_text: str) -> Optional[float]:
    patterns = [
        r"(?:precio(?: unitario)?|a|en)\s+\$?\s*(\d+(?:[\.,]\d+)?)",
        r"(?:cada\s+uno|cada\s+una|c/u|cu)\s+\$?\s*(\d+(?:[\.,]\d+)?)",
        r"(\d+(?:[\.,]\d+)?)\s*(?:pesos|mxn)\b",
        r"\$+\s*(\d+(?:[\.,]\d+)?)",
    ]
    for pattern in patterns:
        match = re.search(pattern, command_text, flags=re.IGNORECASE)
        if match:
            price = _voice_parse_number(match.group(1))
            if price > 0:
                return price
    return None


def _voice_extract_unit(command_text: str) -> str:
    if re.search(r"\bhectareas?\b|\bhectáreas?\b|\bha\b", command_text):
        return "ha"
    if re.search(r"\bm2\b|\bmetro(?:s)? cuadrados?\b|\bmt2\b", command_text):
        return "m2"
    if re.search(r"\bmetro(?:s)? lineales?\b|\bml\b", command_text):
        return "ml"
    if re.search(r"\bpiezas?\b|\bpzas?\b|\bpz\b", command_text):
        return "pza"
    return ""


def _voice_extract_system(command_text: str) -> str:
    patterns = [
        r"(?:sistema)\s+([a-z0-9áéíóúñ.\-/ ]+)",
        r"\b(sfrm|cementicio|intumescente|monokote|cafco|promat|vermiculita)\b",
    ]
    for pattern in patterns:
        match = re.search(pattern, command_text, flags=re.IGNORECASE)
        if match:
            value = match.group(1)
            value = re.split(r"\b(?:precio|cantidad|descripcion|descripción|correo|telefono|teléfono|direccion|dirección|ciudad)\b", value, maxsplit=1)[0]
            return _voice_clean_field(value).title()
    return ""


def _voice_extract_color_or_finish(command_text: str) -> str:
    patterns = [
        r"\bcolor\s+([a-z0-9\s-]+)",
        r"\bacabado\s+([a-z0-9\s-]+)",
        r"\ben\s+(blanco|negro|gris|natural|bronce|mate|brillante)\b",
    ]
    for pattern in patterns:
        match = re.search(pattern, command_text, flags=re.IGNORECASE)
        if match:
            return match.group(1).strip(" ,.-").title()
    return ""


def _voice_build_search_text(command_text: str, client_name: str) -> str:
    text = command_text
    for piece in [client_name, "cliente", "para cliente", "a nombre de"]:
        if piece:
            text = re.sub(re.escape(piece), " ", text, flags=re.IGNORECASE)
    text = re.sub(r"\d+(?:[\.,]\d+)?", " ", text)
    text = re.sub(
        r"\b(?:x|por|color|acabado|precio|medida|medidas|de|del|la|el|los|las|con|en|incluye|incluyan|incluido|incluida|pesos|mxn|cada|uno|una)\b",
        " ",
        text,
        flags=re.IGNORECASE,
    )
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _voice_match_concept(search_text: str) -> Optional[Concepto]:
    tokens = [
        token for token in _voice_normalize_text(search_text).split()
        if len(token) > 2 and token not in VOICE_STOPWORDS and not token.isdigit()
    ]
    if not tokens:
        return None

    best_score = 0
    best_concept = None
    for concept in Concepto.query.all():
        name = _voice_normalize_text(concept.nombre_concepto or "")
        if not name:
            continue
        score = sum(4 for token in tokens if token in name)
        if tokens and all(token in name for token in tokens):
            score += 3
        if score > best_score:
            best_score = score
            best_concept = concept
    return best_concept if best_score >= 4 else None


def _voice_split_segments(command_text: str) -> list[str]:
    base = _voice_strip_client_phrase(command_text)
    base = re.sub(r"\b(?:en otro concepto|otro concepto|siguiente concepto)\b", " | ", base, flags=re.IGNORECASE)
    base = re.sub(r"\s+(?:ademas|más|mas)\s+", " | ", base, flags=re.IGNORECASE)
    base = re.sub(
        r"\s+y\s+(?=(?:\d+(?:[\.,]\d+)?|un|uno|una|dos|tres|cuatro|cinco|seis|siete|ocho|nueve|diez)\b)",
        " | ",
        base,
        flags=re.IGNORECASE,
    )
    base = base.replace(";", " | ").replace(",", " | ")
    items = [part.strip(" ,.-") for part in base.split("|") if part.strip(" ,.-")]
    return items or [command_text.strip()]


def _voice_build_item_payload(segment_raw: str, client_name: str, index: int) -> dict:
    segment_text = _voice_normalize_text(segment_raw)
    width, height = _voice_extract_dimensions(segment_text)
    quantity = _voice_extract_quantity(segment_text)
    explicit_price = _voice_extract_price(segment_text)
    explicit_unit = _voice_extract_unit(segment_text)
    explicit_system = _voice_extract_system(segment_text)
    finish = _voice_extract_color_or_finish(segment_text)
    search_text = _voice_build_search_text(segment_text, client_name)
    concept = _voice_match_concept(search_text)

    concept_name = (segment_raw or "").strip()
    if not concept_name:
        concept_name = (search_text or "").strip() or f"Concepto por voz {index}"
    unit = explicit_unit or (getattr(concept, "unidad", "") or "").strip() or ""
    unit_price = explicit_price if explicit_price is not None else float(getattr(concept, "precio_unitario", 0) or 0)
    if explicit_price is None and unit_price <= 0:
        unit_price = 0.0
    system = explicit_system or (getattr(concept, "sistema", "") or "").strip()
    area = fmt(width * height) if width and height else 0.0
    effective_quantity = quantity
    if area > 0 and quantity is not None and unit.lower() in {"m2", "mt2", "metro cuadrado", "metros cuadrados"}:
        effective_quantity = fmt(quantity * area)
    subtotal = fmt((effective_quantity or 0) * unit_price) if effective_quantity is not None and unit_price > 0 else 0.0

    warnings = []
    if not concept:
        warnings.append(f"Partida {index}: no encontré un concepto exacto en catálogo; usaré el texto dictado.")
    if quantity is None:
        warnings.append(f"Partida {index}: la cantidad no se detectó y quedó en blanco.")
    if not unit:
        warnings.append(f"Partida {index}: la unidad no se detectó y quedó en blanco.")
    if unit_price <= 0:
        warnings.append(f"Partida {index}: el precio unitario quedó en 0.")

    description_parts = []
    if area > 0:
        description_parts.append(
            f"Medidas detectadas: {fmt(width)} x {fmt(height)} m ({area} m2 por pieza)."
        )
    if finish:
        description_parts.append(f"Acabado/color: {finish}.")

    return {
        "id": concept.id if concept else None,
        "nombre": concept_name,
        "unidad": unit,
        "cantidad": fmt(effective_quantity) if effective_quantity is not None else "",
        "cantidad_capturada": fmt(quantity) if quantity is not None else "",
        "precio_unitario": fmt(unit_price) if unit_price > 0 else "",
        "sistema": system,
        "subtotal": subtotal if subtotal > 0 else "",
        "ancho": fmt(width) if width else 0.0,
        "alto": fmt(height) if height else 0.0,
        "area_por_pieza": area,
        "acabado": finish,
        "descripcion": "\n".join(part for part in description_parts if part).strip(),
        "origen_segmento": segment_raw.strip(),
        "warnings": warnings,
    }


def _voice_log_command(user: Usuario, preview: dict, status: str, cotizacion: Optional[Cotizacion] = None) -> None:
    try:
        row = VoiceCommandLog(
            usuario_id=getattr(user, "id", None),
            cotizacion_id=getattr(cotizacion, "id", None) if cotizacion else None,
            cliente=(preview.get("cliente") or "").strip() or None,
            comando_raw=(preview.get("comando_original") or "").strip(),
            comando_normalizado=_voice_normalize_text(preview.get("comando_original") or ""),
            preview_json=json.dumps(preview, ensure_ascii=False),
            status=status,
        )
        db.session.add(row)
        db.session.commit()
    except Exception:
        try:
            db.session.rollback()
        except Exception:
            pass


def _voice_parse_conditions(conditions_raw: str) -> list[str]:
    raw = str(conditions_raw or "").strip()
    if not raw:
        return []
    normalized = re.sub(
        r"\b(?:otra condicion es que|otra condición es que|condicion es que|condición es que)\b",
        "|",
        raw,
        flags=re.IGNORECASE,
    )
    parts = [part.strip(" ,.-") for part in normalized.split("|") if part.strip(" ,.-")]
    return parts


def _voice_transcribe_audio_bytes(audio_bytes: bytes, filename: str = "voz.m4a", mime_type: str = "audio/mp4") -> str:
    if not OPENAI_API_KEY:
        raise RuntimeError("Falta configurar OPENAI_API_KEY en el servidor.")
    if not audio_bytes:
        raise ValueError("El audio llegó vacío.")
    if len(audio_bytes) > 25 * 1024 * 1024:
        raise ValueError("El audio supera el límite de 25 MB.")

    safe_name = Path(filename or "voz.m4a").name or "voz.m4a"
    guessed_type = mime_type or mimetypes.guess_type(safe_name)[0] or "application/octet-stream"
    response = requests.post(
        "https://api.openai.com/v1/audio/transcriptions",
        headers={
            "Authorization": f"Bearer {OPENAI_API_KEY}",
        },
        data={
            "model": OPENAI_TRANSCRIBE_MODEL,
            "language": "es",
            "prompt": VOICE_TRANSCRIPTION_PROMPT,
        },
        files={
            "file": (safe_name, audio_bytes, guessed_type),
        },
        timeout=120,
    )
    if response.status_code >= 400:
        detail = ""
        try:
            detail = response.json().get("error", {}).get("message", "")
        except Exception:
            detail = response.text[:300]
        raise RuntimeError(detail or f"OpenAI devolvió HTTP {response.status_code}.")
    payload = response.json()
    transcript = str(payload.get("text") or "").strip()
    if not transcript:
        raise RuntimeError("La transcripción llegó vacía.")
    return transcript


VOICE_GUIDED_HEADER_LABELS = [
    ("cliente", "cliente"),
    ("empresa", "empresa"),
    ("esa", "empresa"),
    ("correo", "correo"),
    ("telefono", "telefono"),
    ("teléfono", "telefono"),
    ("ciudad", "ciudad"),
]

VOICE_GUIDED_ITEM_LABELS = [
    ("concepto", "concepto"),
    ("otro concepto", "concepto"),
    ("unidad", "unidad"),
    ("cantidad", "cantidad"),
    ("precio", "precio"),
    ("sistema", "sistema"),
    ("tema", "sistema"),
]


def _voice_is_guided_script(command_raw: str) -> bool:
    text = str(command_raw or "")
    labels = ["CLIENTE", "EMPRESA", "CORREO", "CONCEPTO", "OTRO CONCEPTO", "CANTIDAD", "PRECIO"]
    matches = sum(1 for label in labels if re.search(rf"\b{re.escape(label)}\s*:?", text, flags=re.IGNORECASE))
    return matches >= 4


def _voice_extract_labeled_sections(
    text: str,
    labels: list[tuple[str, str]],
    stop_labels: Optional[list[tuple[str, str]]] = None,
) -> list[tuple[str, str]]:
    if not text:
        return []
    combined = []
    seen = set()
    for label, key in (labels + (stop_labels or [])):
        norm = (label.lower(), key)
        if norm in seen:
            continue
        seen.add(norm)
        combined.append((label, key))
    combined.sort(key=lambda item: len(item[0]), reverse=True)
    pattern = "|".join(
        rf"(?P<label_{idx}>{re.escape(label)})\s*:?"
        for idx, (label, _) in enumerate(combined)
    )
    matches = list(re.finditer(pattern, text, flags=re.IGNORECASE))
    sections: list[tuple[str, str]] = []
    for idx, match in enumerate(matches):
        canonical = None
        source_key = None
        for group_idx, (_, key) in enumerate(combined):
            if match.group(f"label_{group_idx}"):
                canonical = key
                source_key = group_idx
                break
        if canonical is None or source_key is None:
            continue
        matched_label = combined[source_key][0].lower()
        allowed = any(matched_label == label.lower() for label, _ in labels)
        if not allowed:
            continue
        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        value = text[start:end].strip(" \r\n\t:-")
        sections.append((canonical, value))
    return sections


def _voice_parse_guided_quantity(value: str) -> Optional[float]:
    raw = _voice_clean_field(value)
    if not raw:
        return None
    number_match = re.search(r"\d+(?:[\.,]\d+)?", raw)
    if number_match:
        quantity = _voice_parse_number(number_match.group(0), 0.0)
        return quantity if quantity > 0 else None
    for token in _voice_normalize_text(raw).split():
        parsed = _voice_parse_number_word(token)
        if parsed is not None and parsed > 0:
            return parsed
    return None


def _voice_parse_guided_price(value: str) -> Optional[float]:
    raw = _voice_clean_field(value)
    if not raw:
        return None
    number_match = re.search(r"\d+(?:[\.,]\d+)?", raw)
    if not number_match:
        return None
    price = _voice_parse_number(number_match.group(0), 0.0)
    return price if price > 0 else None


def _voice_parse_guided_email(value: str) -> str:
    raw = _voice_clean_field(value).lower()
    if not raw:
        return ""
    raw = re.split(
        r"\b(?:telefono|teléfono|responsable|ciudad|concepto|otro concepto|unidad|cantidad|precio|sistema|descripcion|descripción)\b",
        raw,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    normalized = f" {raw} "
    replacements = {
        " arroba ": "@",
        " arrova ": "@",
        " punto com ": ".com",
        " punto mx ": ".mx",
        " punto net ": ".net",
        " punto org ": ".org",
        " punto ": ".",
        " guion bajo ": "_",
        " guion medio ": "-",
    }
    for source, target in replacements.items():
        normalized = normalized.replace(source, target)
    normalized = normalized.replace(" ", "").strip()
    normalized = normalized.strip(".,;:-")
    match = re.search(r"[^@\s]+@[^@\s]+\.[^@\s]+", normalized)
    if match:
        return match.group(0)
    return ""


def _voice_strip_guided_label_echo(value: str, field_name: str) -> str:
    raw = _voice_clean_field(value)
    if not raw:
        return ""
    aliases = {
        "empresa": ["empresa", "esa"],
        "correo": ["correo"],
        "telefono": ["telefono", "teléfono"],
        "ciudad": ["ciudad"],
        "concepto": ["concepto", "otro concepto"],
        "unidad": ["unidad"],
        "cantidad": ["cantidad"],
        "precio": ["precio"],
        "sistema": ["sistema", "tema"],
    }
    changed = True
    while changed:
        changed = False
        for alias in aliases.get(field_name, [field_name]):
            updated = re.sub(rf"^\s*{re.escape(alias)}\s*:?\s*", "", raw, flags=re.IGNORECASE)
            updated = _voice_clean_field(updated)
            if updated != raw:
                raw = updated
                changed = True
    return raw


def _voice_split_guided_unit_and_quantity(unit_raw: str) -> tuple[str, Optional[float]]:
    raw = _voice_strip_guided_label_echo(unit_raw, "unidad")
    if not raw:
        return "", None
    quantity = None
    number_match = re.search(r"(\d+(?:[\.,]\d+)?)", raw)
    if number_match:
        quantity = _voice_parse_number(number_match.group(1), 0.0)
        quantity = quantity if quantity > 0 else None
        raw = re.sub(r"\d+(?:[\.,]\d+)?", " ", raw)
        raw = re.sub(r"\s+", " ", raw).strip(" ,.-")
    normalized = _voice_normalize_text(raw)
    if normalized in {"metro lineal", "metros lineales", "lineal", "lineales", "ml"}:
        raw = "ml"
    elif normalized in {"metro cuadrado", "metros cuadrados", "m2", "mt2"}:
        raw = "m2"
    elif normalized in {"hectarea", "hectareas", "hectárea", "hectáreas", "ha"}:
        raw = "ha"
    elif normalized in {"pieza", "piezas", "pza", "pz"}:
        raw = "pza"
    return raw, quantity


def _voice_split_guided_system_and_tail(system_raw: str) -> tuple[str, str]:
    raw = _voice_clean_field(system_raw)
    if not raw:
        return "", ""
    brand_aliases = {
        "comex": "Comex",
        "ppg": "PPG",
        "sherwin": "Sherwin",
        "sika": "Sika",
        "promat": "Promat",
        "cafco": "Cafco",
        "monokote": "Monokote",
        "nullifire": "Nullifire",
        "international": "International",
    }
    for alias, canonical in brand_aliases.items():
        match = re.match(rf"^{re.escape(alias)}\b[\s:,-]*(.*)$", raw, flags=re.IGNORECASE)
        if match:
            return canonical, _voice_clean_field(match.group(1))
    return raw, ""


def _voice_rescue_unlabeled_first_item(command_raw: str, city_value: str) -> tuple[str, dict[str, str]]:
    text = str(command_raw or "")
    if not text:
        return city_value, {}
    match = re.search(r"\bciudad\b\s*:?\s*(.+)$", text, flags=re.IGNORECASE)
    if not match:
        return city_value, {}
    tail = _voice_clean_field(match.group(1))
    if not tail:
        return city_value, {}

    next_field = re.search(
        r"\b(?:otro concepto|concepto|cantidad|precio|sistema|tema|descripcion|descripción)\b\s*:?",
        tail,
        flags=re.IGNORECASE,
    )
    prelude = tail[:next_field.start()] if next_field else tail
    prelude = _voice_strip_guided_label_echo(prelude, "ciudad")
    current_city = _voice_strip_guided_label_echo(city_value, "ciudad")
    if current_city:
        city_pattern = rf"^\s*{re.escape(current_city)}\b"
        stripped = re.sub(city_pattern, "", prelude, count=1, flags=re.IGNORECASE)
        if stripped != prelude:
            prelude = _voice_clean_field(stripped)
    tokens = prelude.split()
    rescued_city = current_city
    if not rescued_city and tokens:
        rescued_city = tokens[0].title()
        prelude = _voice_clean_field(" ".join(tokens[1:]))
    elif rescued_city and len(tokens) > 1 and _voice_normalize_text(prelude).startswith(_voice_normalize_text(rescued_city)):
        stripped = prelude[len(rescued_city):]
        prelude = _voice_clean_field(stripped)

    if not prelude:
        return rescued_city, {}

    concept_raw = prelude
    unit_raw = ""
    unit_match = re.search(
        r"\b(metro cuadrado|metros cuadrados|m2|mt2|metro lineal|metros lineales|lineal|lineales|ml|pieza|piezas|pza|pz|hectarea|hectareas|hectárea|hectáreas|ha)\b(?:\s+\1\b)?\s*$",
        prelude,
        flags=re.IGNORECASE,
    )
    if unit_match:
        unit_raw = _voice_clean_field(unit_match.group(0))
        concept_raw = _voice_clean_field(prelude[:unit_match.start()])

    item = {}
    if concept_raw:
        item["concepto"] = concept_raw
    if unit_raw:
        item["unidad"] = unit_raw
    return rescued_city, item


def _voice_build_guided_item_payload(item_fields: dict, index: int) -> dict:
    concept_name = _voice_strip_guided_label_echo(item_fields.get("concepto") or "", "concepto")
    unit, quantity_from_unit = _voice_split_guided_unit_and_quantity(item_fields.get("unidad") or "")
    quantity_value = _voice_parse_guided_quantity(_voice_strip_guided_label_echo(item_fields.get("cantidad") or "", "cantidad"))
    price_value = _voice_parse_guided_price(_voice_strip_guided_label_echo(item_fields.get("precio") or "", "precio"))
    system, system_tail = _voice_split_guided_system_and_tail(_voice_strip_guided_label_echo(item_fields.get("sistema") or "", "sistema"))
    description = _voice_strip_guided_label_echo(item_fields.get("descripcion") or "", "descripcion")
    if quantity_value is None and quantity_from_unit is not None:
        quantity_value = quantity_from_unit
    if system_tail:
        if description:
            description = f"{system_tail}. {description}"
        else:
            description = system_tail
    if not concept_name and description:
        concept_name = description
        description = ""
    if not concept_name and system:
        concept_name = system
        system = ""
    subtotal = fmt((quantity_value or 0) * (price_value or 0)) if quantity_value and price_value else 0.0

    warnings = []
    if not concept_name:
        warnings.append(f"Partida {index}: el concepto no se detectó y quedó en blanco.")
    if not unit:
        warnings.append(f"Partida {index}: la unidad no se detectó y quedó en blanco.")
    if quantity_value is None:
        warnings.append(f"Partida {index}: la cantidad no se detectó y quedó en blanco.")
    if price_value is None:
        warnings.append(f"Partida {index}: el precio unitario no se detectó y quedó en blanco.")

    return {
        "id": None,
        "nombre": concept_name,
        "unidad": unit,
        "cantidad": fmt(quantity_value) if quantity_value is not None else "",
        "cantidad_capturada": fmt(quantity_value) if quantity_value is not None else "",
        "precio_unitario": fmt(price_value) if price_value is not None else "",
        "sistema": system,
        "subtotal": subtotal if subtotal > 0 else "",
        "ancho": 0.0,
        "alto": 0.0,
        "area_por_pieza": 0.0,
        "acabado": "",
        "descripcion": description,
        "origen_segmento": concept_name,
        "warnings": warnings,
    }


def _voice_parse_guided_script(command_raw: str) -> dict:
    text = str(command_raw or "").replace("\r", "\n")
    header_sections = _voice_extract_labeled_sections(
        text,
        VOICE_GUIDED_HEADER_LABELS,
        stop_labels=VOICE_GUIDED_ITEM_LABELS,
    )
    header_data = {key: _voice_clean_field(value) for key, value in header_sections}
    combined_labels = sorted(
        {label for label, _ in (VOICE_GUIDED_HEADER_LABELS + VOICE_GUIDED_ITEM_LABELS)},
        key=len,
        reverse=True,
    )
    if combined_labels:
        first_match = re.search(
            "|".join(rf"\b{re.escape(label)}\b\s*:?" for label in combined_labels),
            text,
            flags=re.IGNORECASE,
        )
        if first_match:
            prefix = _voice_clean_field(text[:first_match.start()])
            if prefix and not header_data.get("cliente"):
                header_data["cliente"] = prefix

    item_sections = _voice_extract_labeled_sections(
        text,
        VOICE_GUIDED_ITEM_LABELS,
        stop_labels=VOICE_GUIDED_HEADER_LABELS,
    )
    items = []
    current_item: dict[str, str] = {}
    rescued_city, rescued_item = _voice_rescue_unlabeled_first_item(text, header_data.get("ciudad", ""))
    if rescued_city:
        header_data["ciudad"] = rescued_city
    if rescued_item and (not item_sections or item_sections[0][0] != "concepto"):
        current_item.update(rescued_item)
    for key, value in item_sections:
        if key == "concepto":
            if current_item.get("concepto"):
                items.append(_voice_build_guided_item_payload(current_item, len(items) + 1))
            current_item = {"concepto": value}
        else:
            if not current_item:
                continue
            current_item[key] = value
    if current_item.get("concepto"):
        items.append(_voice_build_guided_item_payload(current_item, len(items) + 1))

    return {
        "cliente": _voice_strip_guided_label_echo(header_data.get("cliente", ""), "cliente"),
        "empresa": _voice_strip_guided_label_echo(header_data.get("empresa", ""), "empresa"),
        "correo": _voice_parse_guided_email(header_data.get("correo", "")),
        "telefono": _voice_strip_guided_label_echo(header_data.get("telefono", ""), "telefono"),
        "responsable_contacto": "",
        "ciudad": _voice_strip_guided_label_echo(header_data.get("ciudad", ""), "ciudad"),
        "items": items,
    }


def _voice_preview_payload_for_mobile(
    command_raw: str,
    user: Usuario,
    client_override: str = "",
    notes: str = "",
    conditions_raw: str = "",
) -> dict:
    command_text = _voice_normalize_text(command_raw)
    if not command_text:
        raise ValueError("No se recibió ningún comando de voz.")

    if _voice_is_guided_script(command_raw):
        guided = _voice_parse_guided_script(command_raw)
        client_name = (client_override or "").strip() or guided.get("cliente", "")
        company = guided.get("empresa", "")
        email = guided.get("correo", "")
        phone = guided.get("telefono", "")
        address = ""
        city = guided.get("ciudad", "")
        contact_responsible = guided.get("responsable_contacto", "")
        items = guided.get("items", [])
    else:
        client_name = (client_override or "").strip() or _voice_extract_client(command_text)
        company = _voice_extract_company(command_text)
        email = _voice_extract_email(command_text)
        phone = _voice_extract_phone(command_text)
        address = ""
        city = _voice_extract_city(command_text)
        contact_responsible = _voice_extract_contact_responsible(command_text)
        segments = _voice_split_segments(command_raw)
        items = [_voice_build_item_payload(segment, client_name, idx) for idx, segment in enumerate(segments, start=1)]
    conditions = _voice_parse_conditions(conditions_raw)
    subtotal = fmt(sum(float(item.get("subtotal") or 0) for item in items))
    iva = fmt(subtotal * 0.16)
    total = fmt(subtotal + iva)
    warnings = []
    if not client_name:
        warnings.append("No se detectó el cliente. Puedes escribirlo antes de guardar.")
    if len(items) > 1:
        warnings.append(f"Se detectaron {len(items)} partidas dentro del mismo comando.")
    for item in items:
        warnings.extend(item.get("warnings") or [])

    preview = {
        "cliente": client_name,
        "responsable": _mobile_user_responsable(user),
        "datos_encabezado": {
            "cliente": client_name,
            "empresa": company,
            "correo": email,
            "telefono": phone,
            "proyecto": "",
            "responsable_contacto": contact_responsible,
            "direccion": address,
            "ciudad": city,
        },
        "items": items,
        "concepto_detectado": items[0] if items else {},
        "resumen": {
            "partidas": len(items),
            "subtotal": subtotal,
            "iva": iva,
            "total": total,
        },
        "condiciones": conditions,
        "condiciones_raw": (conditions_raw or "").strip(),
        "notas": (notes or "").strip(),
        "comando_original": command_raw.strip(),
        "warnings": warnings,
    }
    _voice_log_command(user, preview, status="PREVIEW")
    return preview


def _create_mobile_voice_quote(preview: dict, user: Usuario) -> Cotizacion:
    cliente_nombre = (preview.get("cliente") or "").strip()
    responsible = _mobile_user_responsable(user)
    header_data = preview.get("datos_encabezado") or {}
    cliente = None
    if cliente_nombre:
        query = Cliente.query.filter(db.func.lower(Cliente.nombre_cliente) == cliente_nombre.lower())
        if not _mobile_user_is_admin(user):
            query = query.filter(Cliente.responsable == responsible)
        cliente = query.first()
        if not cliente:
            cliente = Cliente(
                nombre_cliente=cliente_nombre,
                empresa=(header_data.get("empresa") or "").strip() or None,
                responsable=responsible,
                correo=(header_data.get("correo") or "").strip() or None,
                telefono=(header_data.get("telefono") or "").strip() or None,
                direccion=(header_data.get("direccion") or "").strip() or None,
            )
            db.session.add(cliente)
            db.session.flush()
        else:
            if (header_data.get("empresa") or "").strip():
                cliente.empresa = (header_data.get("empresa") or "").strip()
            if (header_data.get("correo") or "").strip():
                cliente.correo = (header_data.get("correo") or "").strip()
            if (header_data.get("telefono") or "").strip():
                cliente.telefono = (header_data.get("telefono") or "").strip()
            if (header_data.get("direccion") or "").strip():
                cliente.direccion = (header_data.get("direccion") or "").strip()

    notes_parts = []
    if preview.get("notas"):
        notes_parts.append(str(preview["notas"]).strip())
    for condition in preview.get("condiciones") or []:
        notes_parts.append(str(condition).strip())
    if (header_data.get("responsable_contacto") or "").strip():
        notes_parts.append(f"Responsable contacto: {(header_data.get('responsable_contacto') or '').strip()}")

    subtotal = fmt(sum(fmt(item.get("subtotal")) for item in (preview.get("items") or [])))
    iva = fmt(subtotal * 0.16)
    total = fmt(subtotal + iva)

    especialidad = (header_data.get("especialidad") or preview.get("especialidad") or "").strip()
    cot = Cotizacion(
        folio=generar_folio(especialidad),
        fecha=now_cdmx_naive(),
        cliente_id=cliente.id if cliente else None,
        estatus="0%",
        estatus_aprobacion="EN REVISIÓN",
        especialidad=especialidad or None,
        notas="\n".join(part for part in notes_parts if part).strip() or None,
        responsable=responsible,
        region=normalize_region(header_data.get("region")),
        proyecto=(header_data.get("proyecto") or preview.get("proyecto") or "").strip() or None,
        ciudad_trabajo=(header_data.get("ciudad") or "").strip().upper() or None,
    )
    cot.subtotal = subtotal
    cot.descuento_total = 0.0
    cot.iva_porc = 16.0
    cot.iva_monto = iva
    cot.total = total
    db.session.add(cot)
    db.session.flush()

    for item in preview.get("items") or []:
        unit_price = fmt(item.get("precio_unitario"))
        quantity = fmt(item.get("cantidad"))
        item_subtotal = fmt(item.get("subtotal"))
        concept_name = (item.get("nombre") or "Concepto por voz").strip()
        concept = Concepto.query.filter(db.func.lower(Concepto.nombre_concepto) == concept_name.lower()).first()
        if not concept:
            concept = Concepto(
                nombre_concepto=concept_name,
                unidad=(item.get("unidad") or "").strip() or None,
                precio_unitario=unit_price,
                sistema=(item.get("sistema") or "").strip() or None,
                descripcion=(item.get("descripcion") or "").strip() or None,
            )
            db.session.add(concept)
            db.session.flush()

        det = CotizacionDetalle(**_safe_detalle_kwargs(
            cotizacion_id=cot.id,
            concepto_id=concept.id if concept else None,
            nombre_concepto=concept_name,
            unidad=(item.get("unidad") or "").strip(),
            cantidad=quantity,
            precio_unitario=unit_price,
            sistema=(item.get("sistema") or "").strip() or None,
            descripcion=(item.get("descripcion") or "").strip(),
            subtotal=item_subtotal,
            origen="voz",
        ))
        db.session.add(det)
    db.session.commit()
    _voice_log_command(user, preview, status="CREATED", cotizacion=cot)
    _send_quote_created_notification(cot)
    _send_quote_review_email_safely(cot)
    return cot


def _firebase_is_configured() -> bool:
    return PUSH_NOTIFICATIONS_ENABLED and firebase_admin is not None and bool(FIREBASE_CREDENTIALS_FILE or FIREBASE_CREDENTIALS_JSON)


def _get_firebase_app():
    if not _firebase_is_configured():
        return None
    try:
        return firebase_admin.get_app()
    except Exception:
        pass

    try:
        if FIREBASE_CREDENTIALS_JSON:
            cred = firebase_credentials.Certificate(json.loads(FIREBASE_CREDENTIALS_JSON))
        elif FIREBASE_CREDENTIALS_FILE:
            cred = firebase_credentials.Certificate(FIREBASE_CREDENTIALS_FILE)
        else:
            return None
        return firebase_admin.initialize_app(cred)
    except Exception as exc:
        logger.warning("Firebase no se pudo inicializar: %s", exc)
        return None


def _upsert_mobile_device(user: Usuario, token: str, plataforma: str = "android", device_name: str = "", app_version: str = "") -> MobileDevice:
    existing = MobileDevice.query.filter_by(token=token).first()
    if existing:
        existing.usuario_id = user.id
        existing.plataforma = (plataforma or "android").strip().lower()[:30]
        existing.device_name = (device_name or "").strip()[:120]
        existing.app_version = (app_version or "").strip()[:40]
        existing.is_active = True
        existing.last_seen_at = now_cdmx_naive()
        db.session.add(existing)
        db.session.commit()
        return existing

    device = MobileDevice(
        usuario_id=user.id,
        token=token,
        plataforma=(plataforma or "android").strip().lower()[:30] or "android",
        device_name=(device_name or "").strip()[:120],
        app_version=(app_version or "").strip()[:40],
        is_active=True,
        last_seen_at=now_cdmx_naive(),
    )
    db.session.add(device)
    db.session.commit()
    return device


def _deactivate_mobile_device(token: str) -> None:
    if not token:
        return
    device = MobileDevice.query.filter_by(token=token).first()
    if not device:
        return
    device.is_active = False
    device.updated_at = now_cdmx_naive()
    db.session.add(device)
    db.session.commit()


def _mobile_push_tokens_for_users(user_ids: list[int]) -> list[str]:
    if not user_ids:
        return []
    rows = (
        MobileDevice.query
        .filter(MobileDevice.usuario_id.in_(user_ids), MobileDevice.is_active.is_(True))
        .all()
    )
    unique_tokens: list[str] = []
    seen: set[str] = set()
    for row in rows:
        token = (row.token or "").strip()
        if not token or token in seen:
            continue
        seen.add(token)
        unique_tokens.append(token)
    return unique_tokens


def _mobile_all_active_push_tokens() -> list[str]:
    rows = MobileDevice.query.filter(MobileDevice.is_active.is_(True)).all()
    unique_tokens: list[str] = []
    seen: set[str] = set()
    for row in rows:
        token = (row.token or "").strip()
        if not token or token in seen:
            continue
        seen.add(token)
        unique_tokens.append(token)
    return unique_tokens


def _mobile_push_user_ids_for_approval_reviewer() -> list[int]:
    review_emails = {email.lower() for email in _parse_email_list(COTIZACION_REVIEW_EMAIL)}
    review_emails.add("hjaramillo@poliutech.com")
    review_emails.add("mescalera@poliutech.com")
    hansel_aliases = {"hansel", "hansel alejandro", "hansel angel", "hansel ángel"}
    mescalera_aliases = {"mescalera", "mesacalera"}
    fixed_reviewer_ids = {18}
    users = Usuario.query.all()
    user_ids: set[int] = set()
    for user in users:
        user_name = (getattr(user, "nombre", "") or "").strip().lower()
        visible_name = (_mobile_user_responsable(user) or "").strip().lower()
        raw_visible_name = (getattr(user, "nombre_visible", "") or "").strip().lower()
        user_email = (getattr(user, "correo", "") or "").strip().lower()
        identity_parts = {user_name, visible_name, raw_visible_name, user_email}
        if (
            user.id in fixed_reviewer_ids
            or any(part in hansel_aliases or part.startswith("hansel ") for part in identity_parts if part)
            or any(part in mescalera_aliases or part.startswith("mescalera ") or part.startswith("mesacalera ") for part in identity_parts if part)
            or user_email in review_emails
        ):
            if user.id:
                user_ids.add(user.id)
    result = list(user_ids)
    if not result:
        logger.warning("Push aprobación: no se encontró usuario revisor Hansel/Mescalera ni correo %s.", sorted(review_emails))
    return result


def _mobile_push_user_ids_for_quote_owner(cot: Cotizacion) -> list[int]:
    user_ids: set[int] = set()
    responsable = (cot.responsable or "").strip().lower()
    if responsable:
        owner = Usuario.query.filter(
            or_(
                db.func.lower(Usuario.nombre) == responsable,
                db.func.lower(db.func.coalesce(Usuario.nombre_visible, "")) == responsable,
            )
        ).first()
        if owner and owner.id:
            user_ids.add(owner.id)
        else:
            users = Usuario.query.all()
            for user in users:
                first_name = _mobile_user_responsable(user).strip().lower()
                if first_name and first_name == responsable and user.id:
                    user_ids.add(user.id)
    return list(user_ids)


def _mobile_push_user_ids_for_aazcona() -> list[int]:
    aliases = {"aazcona", "azcona"}
    target_email = COTIZACION_REVIEW_RESULT_AAZCONA_EMAIL.lower()
    user_ids: set[int] = set()
    for user in Usuario.query.all():
        user_name = (getattr(user, "nombre", "") or "").strip().lower()
        visible_name = (_mobile_user_responsable(user) or "").strip().lower()
        raw_visible_name = (getattr(user, "nombre_visible", "") or "").strip().lower()
        user_email = (getattr(user, "correo", "") or "").strip().lower()
        identity_parts = {user_name, visible_name, raw_visible_name}
        if (
            user_email == target_email
            or any(part in aliases or part.startswith("aazcona ") or part.startswith("azcona ") for part in identity_parts if part)
        ):
            if user.id:
                user_ids.add(user.id)
    if not user_ids:
        logger.warning("Push resultado cotizacion: no se encontro usuario Aazcona con correo %s.", target_email)
    return list(user_ids)


def _send_quote_status_push(cot: Cotizacion, previous_status: str, new_status: str) -> dict[str, int]:
    if (new_status or "").strip().upper() == "100%":
        return {"sent": 0, "failed": 0}
    pdf_url = _mobile_quote_pdf_url(cot.id)
    owner_ids = _mobile_push_user_ids_for_quote_owner(cot)
    tokens = _mobile_push_tokens_for_users(owner_ids)
    return _send_push_notification(
        tokens,
        title=f"Cotización {new_status}",
        body=f"{cot.folio or 'Sin folio'} · {money(cot.total)}",
        data={
            "type": "quote_status",
            "cotizacion_id": str(cot.id or ""),
            "folio": str(cot.folio or ""),
            "previous_status": str(previous_status or ""),
            "estatus": str(new_status or ""),
            "pdf_url": pdf_url,
            "target_user_id": str(owner_ids[0]) if len(owner_ids) == 1 else "",
        },
        recipient_user_ids=owner_ids,
    )


def _send_quote_review_result_push(cot: Cotizacion, selected_status: str, reason: str = "") -> dict[str, int]:
    normalized = (selected_status or "").strip().upper()
    target_ids = notification_targets("cotizacion_resultado", "push") or list(dict.fromkeys([
        *_mobile_push_user_ids_for_quote_owner(cot),
        *_mobile_push_user_ids_for_aazcona(),
    ]))
    tokens = _mobile_push_tokens_for_users(target_ids)
    if normalized in {"APROBADO", "APROBADA", "AUTORIZADO"}:
        title = "Cotización aprobada"
        body = f"{cot.folio or 'Sin folio'} fue aprobada."
    elif normalized in {"RECHAZADO", "RECHAZADA"}:
        title = "Cotización rechazada"
        reason_text = " ".join((reason or "").split())
        body = f"{cot.folio or 'Sin folio'} fue rechazada."
        if reason_text:
            body = f"{body} Motivo: {reason_text}"
    else:
        title = "Cotización en revisión"
        body = f"{cot.folio or 'Sin folio'} quedó en revisión."
    return _send_push_notification(
        tokens,
        title=title,
        body=body,
        data={
            "type": "quote_review_result",
            "cotizacion_id": str(cot.id or ""),
            "folio": str(cot.folio or ""),
            "estatus": normalized,
            "reason": str(reason or ""),
            "pdf_url": _mobile_quote_pdf_url(cot.id),
            "target_user_id": str(target_ids[0]) if len(target_ids) == 1 else "",
        },
        recipient_user_ids=target_ids,
    )


def _send_quote_updated_push(cot: Cotizacion) -> dict[str, int]:
    target_ids = notification_targets("cotizacion_actualizada", "push") or list(dict.fromkeys([
        *_mobile_push_user_ids_for_quote_owner(cot),
        *_mobile_push_user_ids_for_approval_reviewer(),
        *_mobile_push_user_ids_for_aazcona(),
    ]))
    tokens = _mobile_push_tokens_for_users(target_ids)
    if not tokens:
        logger.warning("Push edición %s: destinatarios configurados sin token móvil activo.", cot.folio or cot.id)
        tokens = _mobile_all_active_push_tokens()
    ya_aprobada = (cot.estatus_aprobacion or "").strip().upper() == "APROBADA"
    approve_url = "" if ya_aprobada else url_for("cotizacion_revision_decidir", cot_id=cot.id, action="approve", token=_quote_review_token(cot, "approve"), _external=True)
    reject_url = "" if ya_aprobada else url_for("cotizacion_revision_decidir", cot_id=cot.id, action="reject", token=_quote_review_token(cot, "reject"), _external=True)
    return _send_push_notification(
        tokens,
        title="Cotización aprobada actualizada" if ya_aprobada else "Cotización editada pendiente de aprobación",
        body=(
            f"{cot.folio or 'Sin folio'} · {money(cot.total)} · Conserva su aprobación"
            if ya_aprobada
            else f"{cot.folio or 'Sin folio'} · {money(cot.total)} · Aprobar o rechazar"
        ),
        data={
            "type": "quote_updated" if ya_aprobada else "quote_pending_approval",
            "cotizacion_id": str(cot.id or ""),
            "folio": str(cot.folio or ""),
            "estatus": str(cot.estatus or ""),
            "estatus_aprobacion": str(cot.estatus_aprobacion or ""),
            "pdf_url": _mobile_quote_pdf_url(cot.id),
            "approve_url": approve_url,
            "reject_url": reject_url,
            "target_user": "Hansel",
            "target_user_name": "Hansel",
            "recipient_user_name": "Hansel",
            "approval_reviewer": "Hansel",
            "requires_decision": "false" if ya_aprobada else "true",
            "source": "quote_updated",
            "target_user_id": str(target_ids[0]) if len(target_ids) == 1 else "",
        },
        recipient_user_ids=target_ids,
    )


def _send_quote_approval_request_push(cot: Cotizacion) -> dict[str, int]:
    reviewer_ids = notification_targets("cotizacion_revision", "push") or _mobile_push_user_ids_for_approval_reviewer()
    hansel_ids = [18]
    tokens = _mobile_push_tokens_for_users(reviewer_ids)
    using_active_device_fallback = False
    if not reviewer_ids:
        logger.warning("Push aprobación %s: no hay usuario Hansel/Mescalera/revisor configurado.", cot.folio or cot.id)
    if not tokens:
        logger.warning("Push aprobación %s: Hansel/Mescalera/revisor %s no tiene token móvil activo.", cot.folio or cot.id, reviewer_ids)
        tokens = _mobile_all_active_push_tokens()
        using_active_device_fallback = bool(tokens)
        if using_active_device_fallback:
            logger.warning(
                "Push aprobación %s: usando respaldo a todos los dispositivos activos (%s tokens).",
                cot.folio or cot.id,
                len(tokens),
            )
    result = _send_push_notification(
        tokens,
        title="Cotización pendiente de aprobación",
        body=f"{cot.folio or 'Sin folio'} · {money(cot.total)}",
        data={
            "type": "quote_pending_approval",
            "cotizacion_id": str(cot.id or ""),
            "folio": str(cot.folio or ""),
            "estatus": str(cot.estatus_aprobacion or "EN REVISIÓN"),
            "pdf_url": _mobile_quote_pdf_url(cot.id),
            "target_user": "Hansel/Mescalera",
            "target_user_name": "Hansel/Mescalera",
            "recipient_user_name": "Hansel/Mescalera",
            "approval_reviewer": "Hansel/Mescalera",
            "requires_decision": "true",
        },
        recipient_user_ids=reviewer_ids,
    )
    logger.info(
        "Push aprobación %s: hansel_ids=%s reviewers=%s tokens=%s fallback=%s sent=%s failed=%s",
        cot.folio or cot.id,
        hansel_ids,
        reviewer_ids,
        len(tokens),
        using_active_device_fallback,
        result.get("sent", 0),
        result.get("failed", 0),
    )
    return result


def _send_quote_created_notification(cot: Cotizacion) -> None:
    estatus_actual = (cot.estatus or "").strip().upper()
    aprobacion_actual = (cot.estatus_aprobacion or "EN REVISIÓN").strip().upper()
    try:
        msg = (
            "🧾 *Nueva Cotización Creada*\\n"
            f"Folio: *{cot.folio or 'Sin folio'}*\\n"
            f"Estatus seguimiento: *{estatus_actual or 'SIN ESTATUS'}*\\n"
            f"Estatus aprobación: *{aprobacion_actual}*\\n"
            f"Fecha (CDMX): {cot.fecha.strftime('%d/%m/%Y %H:%M') if cot.fecha else ''}\\n"
            f"Total: {money(cot.total)}"
        )
        send_whatsapp_multi(notification_targets("cotizacion_nueva", "whatsapp") or ADMIN_LIST, msg)
        _send_configured_sms("cotizacion_nueva", re.sub(r"[*\\\\]", "", msg))
    except Exception as exc:
        logger.warning("WhatsApp de creación falló: %s", exc)

    try:
        _send_quote_approval_request_push(cot)
    except Exception as exc:
        logger.warning("Push de aprobación pendiente falló: %s", exc)


def _send_quote_followup_push(cot: Cotizacion, seg: CotizacionSeguimiento) -> dict[str, int]:
    user_ids = notification_targets("cotizacion_seguimiento", "push") or _mobile_push_user_ids_for_quote_owner(cot)
    tokens = _mobile_push_tokens_for_users(user_ids)
    preview = " ".join((seg.comentario or "").split())
    if len(preview) > 120:
        preview = preview[:117] + "..."
    return _send_push_notification(
        tokens,
        title=f"Nuevo seguimiento · {cot.folio or 'Sin folio'}",
        body=preview or f"{seg.autor} agregó un seguimiento.",
        data={
            "type": "quote_followup",
            "cotizacion_id": str(cot.id or ""),
            "seguimiento_id": str(seg.id or ""),
            "folio": str(cot.folio or ""),
            "estatus": str(cot.estatus or ""),
            "autor": str(seg.autor or ""),
            "pdf_url": _mobile_quote_pdf_url(cot.id),
        },
        recipient_user_ids=user_ids,
    )


def _send_daily_status_reminder(cot: Cotizacion, ahora: datetime) -> None:
    estatus_actual = (cot.estatus or "").strip().upper()
    if not estatus_actual or estatus_actual == "100%":
        return

    body = (
        "🔔 *Recordatorio diario de cotización*\\n"
        f"Folio: *{cot.folio or 'Sin folio'}*\\n"
        f"Estatus: *{estatus_actual}*\\n"
        f"Fecha (CDMX): {cot.fecha.strftime('%d/%m/%Y %H:%M') if cot.fecha else ''}\\n"
        f"Total: {money(cot.total)}"
    )
    send_whatsapp_multi(ADMIN_LIST, body)
    _send_quote_status_push(cot, estatus_actual, estatus_actual)
    cot.last_whatsapp_at = ahora
    db.session.commit()


def _send_due_quote_followup_reminders() -> None:
    ahora = now_cdmx_naive()
    inicio_hoy = ahora.replace(hour=0, minute=0, second=0, microsecond=0)
    limite = inicio_hoy + timedelta(days=1)
    pendientes = (
        _cotizaciones_activas_query()
        .filter(
            Cotizacion.responsable_usuario_id.isnot(None),
            Cotizacion.proximo_seguimiento.isnot(None),
            Cotizacion.proximo_seguimiento < limite,
            db.or_(
                Cotizacion.recordatorio_seguimiento_en.is_(None),
                Cotizacion.recordatorio_seguimiento_en < inicio_hoy,
            ),
        )
        .order_by(Cotizacion.proximo_seguimiento.asc())
        .limit(100)
        .all()
    )
    for cot in pendientes:
        tokens = _mobile_push_tokens_for_users([cot.responsable_usuario_id])
        vencida = cot.proximo_seguimiento < inicio_hoy
        _send_push_notification(
            tokens,
            title=("Seguimiento vencido" if vencida else "Seguimiento para hoy"),
            body=f"{cot.folio or 'Cotización'} · {cot.cliente.nombre_cliente if cot.cliente else 'Cliente'}",
            data={
                "type": "quote_followup_due",
                "cotizacion_id": str(cot.id),
                "folio": str(cot.folio or ""),
            },
            recipient_user_ids=[cot.responsable_usuario_id],
        )
        cot.recordatorio_seguimiento_en = ahora
    if pendientes:
        db.session.commit()


def _quote_assignment_notification_users(asignado: Usuario) -> list[Usuario]:
    users = Usuario.query.filter(
        db.or_(
            db.func.upper(Usuario.rol) == "ADMIN",
            Usuario.id == 18,
            db.func.lower(db.func.coalesce(Usuario.correo, "")) == "hjaramillo@poliutech.com",
            db.func.lower(db.func.coalesce(Usuario.nombre, "")).like("hansel%"),
            db.func.lower(db.func.coalesce(Usuario.nombre_visible, "")).like("hansel%"),
        )
    ).all()
    users.append(asignado)
    return list({user.id: user for user in users if user and user.id}.values())


def _send_quote_assignment_notifications(
    cotizaciones: list[Cotizacion],
    asignado: Usuario,
    asignado_por: Usuario,
    proximo_seguimiento: Optional[datetime] = None,
    prioridad: str = "",
    instruccion: str = "",
    include_watchers: bool = True,
) -> dict[str, dict[str, int]]:
    recipients = _quote_assignment_notification_users(asignado) if include_watchers else [asignado]
    folios = [str(cot.folio or f"#{cot.id}") for cot in cotizaciones]
    shown_folios = ", ".join(folios[:10])
    if len(folios) > 10:
        shown_folios += f" y {len(folios) - 10} más"
    detalle_url = url_for("index", bandeja="mis", _external=True)
    subject = f"Seguimiento asignado · {len(cotizaciones)} cotización(es)"
    body_lines = [
        f"Asesor asignado: {asignado.nombre_representante}",
        f"Asignó: {asignado_por.nombre_representante}",
        f"Cotizaciones: {shown_folios}",
    ]
    if proximo_seguimiento:
        body_lines.append(f"Próximo seguimiento: {proximo_seguimiento.strftime('%d/%m/%Y %H:%M')}")
    if prioridad:
        body_lines.append(f"Prioridad: {prioridad}")
    if instruccion:
        body_lines.append(f"Instrucción: {instruccion}")
    body_lines.extend(["", f"Abrir seguimiento: {detalle_url}"])
    body = "\n".join(body_lines)
    results = {
        "email": {"sent": 0, "failed": 0, "missing": 0},
        "whatsapp": {"sent": 0, "failed": 0},
        "push": {"sent": 0, "failed": 0},
    }

    emails = list(dict.fromkeys(
        (user.correo or "").strip().lower()
        for user in recipients
        if (user.correo or "").strip()
    ))
    if not emails:
        results["email"]["missing"] = 1
    if emails:
        try:
            msg = EmailMessage()
            msg["Subject"] = subject
            msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
            msg["To"] = ", ".join(emails)
            msg.set_content(body)
            refused = _send_smtp_message(
                msg, to_addrs=emails, starttls=True, transport=_SMTP_EMAIL_TRANSPORT
            )
            results["email"]["failed"] = len(refused)
            results["email"]["sent"] = len(emails) - len(refused)
        except Exception:
            results["email"]["failed"] = len(emails)
            logger.exception("No se pudo enviar correo de asignación de cotización")

    phones = list(dict.fromkeys(
        (user.telefono or "").strip()
        for user in recipients
        if (user.telefono or "").strip()
    ))
    for admin_phone in ADMIN_LIST:
        if admin_phone and admin_phone not in phones:
            phones.append(admin_phone)
    if phones:
        try:
            send_whatsapp_multi(phones, f"*{subject}*\n\n{body}")
            results["whatsapp"]["sent"] = len(phones)
        except Exception:
            results["whatsapp"]["failed"] = len(phones)
            logger.exception("No se pudo enviar WhatsApp de asignación de cotización")

    user_ids = [user.id for user in recipients]
    tokens = _mobile_push_tokens_for_users(user_ids)
    try:
        results["push"] = _send_push_notification(
            tokens,
            title=subject,
            body=" · ".join(filter(None, [asignado.nombre_representante, shown_folios, prioridad])),
            data={
                "type": "quote_assignment",
                "usuario_id": str(asignado.id),
                "cotizacion_id": str(cotizaciones[0].id if len(cotizaciones) == 1 else ""),
                "folios": shown_folios,
            },
            recipient_user_ids=user_ids,
        )
    except Exception:
        results["push"]["failed"] = len(tokens)
        logger.exception("No se pudo enviar push de asignación de cotización")
    return results


def _internal_notification_url(data: Optional[dict[str, str]]) -> str:
    """Convierte el destino de un aviso en una ruta interna segura para el buzón."""
    payload = data or {}
    raw_url = str(payload.get("url") or "").strip()
    if raw_url:
        parsed = urlparse(raw_url)
        if parsed.path.startswith("/"):
            result = parsed.path
            if parsed.query:
                result += f"?{parsed.query}"
            if parsed.fragment:
                result += f"#{parsed.fragment}"
            return result[:1200]

    try:
        if payload.get("cotizacion_id"):
            return f"/cotizaciones/{int(payload['cotizacion_id'])}/ver"
        if payload.get("gasto_id"):
            return f"/gastos-viaticos/{int(payload['gasto_id'])}/detalle"
        if payload.get("solicitud_id"):
            return f"/solicitudes-recursos/{int(payload['solicitud_id'])}"
        if payload.get("reporte_id"):
            return f"/reportes-semanales/{int(payload['reporte_id'])}"
        if payload.get("ticket_id"):
            return f"/soporte/{int(payload['ticket_id'])}"
        if payload.get("rrhh_id"):
            return f"/recursos-humanos/{int(payload['rrhh_id'])}"
    except (TypeError, ValueError):
        pass
    return "/notificaciones"


def _admin_user_ids() -> list[int]:
    return [
        int(row.id)
        for row in Usuario.query.filter(
            or_(
                db.func.lower(db.func.trim(Usuario.nombre)) == "admin",
                db.func.upper(db.func.trim(Usuario.rol)) == "ADMIN",
            )
        ).all()
        if row.id
    ]


def _create_in_app_notifications(
    user_ids: Iterable[int],
    *,
    title: str,
    body: str,
    data: Optional[dict[str, str]] = None,
    include_admin: bool = False,
) -> int:
    """Guarda un aviso por usuario; un fallo del buzón no bloquea el proceso origen."""
    normalized_ids: set[int] = set()
    for value in user_ids or []:
        try:
            if int(value) > 0:
                normalized_ids.add(int(value))
        except (TypeError, ValueError):
            continue
    if include_admin:
        normalized_ids.update(_admin_user_ids())
    if not normalized_ids:
        return 0

    payload = {str(key): str(value) for key, value in (data or {}).items()}
    destination = _internal_notification_url(payload)
    created_at = now_cdmx_naive()
    try:
        valid_ids = {
            int(row[0])
            for row in db.session.query(Usuario.id).filter(Usuario.id.in_(normalized_ids)).all()
        }
        for user_id in valid_ids:
            db.session.add(InAppNotification(
                usuario_id=user_id,
                tipo=(payload.get("type") or "general")[:80],
                titulo=(str(title or "Notificación").strip() or "Notificación")[:180],
                mensaje=(str(body or "Tienes una actualización pendiente.").strip() or "Tienes una actualización pendiente."),
                destino_url=destination,
                creada_en=created_at,
            ))
        db.session.commit()
        return len(valid_ids)
    except Exception as exc:
        db.session.rollback()
        logger.warning("No se pudo guardar la notificación interna '%s': %s", title, exc)
        return 0


def _user_ids_for_emails(emails: Iterable[str]) -> list[int]:
    normalized = {str(email or "").strip().lower() for email in emails or [] if str(email or "").strip()}
    if not normalized:
        return []
    return [
        int(user.id)
        for user in Usuario.query.filter(db.func.lower(db.func.trim(Usuario.correo)).in_(normalized)).all()
        if user.id
    ]


def _send_push_notification(
    tokens: list[str],
    title: str,
    body: str,
    data: Optional[dict[str, str]] = None,
    recipient_user_ids: Optional[Iterable[int]] = None,
) -> dict[str, int]:
    requested_tokens = list(dict.fromkeys(
        (token or "").strip() for token in (tokens or []) if (token or "").strip()
    ))
    inbox_user_ids: set[int] = set()
    for value in recipient_user_ids or []:
        try:
            if int(value) > 0:
                inbox_user_ids.add(int(value))
        except (TypeError, ValueError):
            continue
    if requested_tokens:
        inbox_user_ids.update(
            int(row.usuario_id)
            for row in MobileDevice.query.filter(MobileDevice.token.in_(requested_tokens)).all()
            if row.usuario_id
        )
    _create_in_app_notifications(inbox_user_ids, title=title, body=body, data=data)

    if is_demo_user():
        logger.info("Push simulado en cuenta demo: %s", title)
        return {"sent": 0, "failed": 0}
    tokens = requested_tokens
    if not tokens:
        return {"sent": 0, "failed": 0}
    app_instance = _get_firebase_app()
    if app_instance is None or firebase_messaging is None:
        logger.warning("Push no enviado: Firebase no está configurado o firebase_messaging no está disponible.")
        return {"sent": 0, "failed": len(tokens)}

    sent = 0
    failed = 0
    payload_data = {str(k): str(v) for k, v in (data or {}).items()}
    payload_data["title"] = str(title)
    payload_data["body"] = str(body)
    for token in tokens:
        try:
            message = firebase_messaging.Message(
                token=token,
                data=payload_data,
                android=firebase_messaging.AndroidConfig(priority="high"),
            )
            firebase_messaging.send(message, app=app_instance)
            sent += 1
        except Exception as exc:
            failed += 1
            logger.warning("Push fallido para token móvil: %s", exc)
            err = str(exc).lower()
            if any(fragment in err for fragment in ["registration-token", "not registered", "invalid argument", "requested entity was not found"]):
                _deactivate_mobile_device(token)
    return {"sent": sent, "failed": failed}


def _send_push_notification_debug(tokens: list[str], title: str, body: str, data: Optional[dict[str, str]] = None) -> dict:
    if not tokens:
        return {"sent": 0, "failed": 0, "errors": []}
    app_instance = _get_firebase_app()
    if app_instance is None or firebase_messaging is None:
        return {
            "sent": 0,
            "failed": len(tokens),
            "errors": [{"error": "Firebase no está configurado o firebase_messaging no está disponible."}],
        }

    sent = 0
    failed = 0
    errors = []
    payload_data = {str(k): str(v) for k, v in (data or {}).items()}
    payload_data["title"] = str(title)
    payload_data["body"] = str(body)
    for token in tokens:
        try:
            message = firebase_messaging.Message(
                token=token,
                data=payload_data,
                android=firebase_messaging.AndroidConfig(priority="high"),
            )
            firebase_messaging.send(message, app=app_instance)
            sent += 1
        except Exception as exc:
            failed += 1
            err = str(exc)
            errors.append({
                "token_prefix": token[:18],
                "error_type": exc.__class__.__name__,
                "error": err,
            })
            if any(fragment in err.lower() for fragment in ["registration-token", "not registered", "invalid argument", "requested entity was not found"]):
                _deactivate_mobile_device(token)
    return {"sent": sent, "failed": failed, "errors": errors}


def _filter_registro_obras_for_mobile(rows: list[dict], user: Usuario, obra: str = "", responsable: str = "") -> list[dict]:
    obra_filter = (obra or "").strip().lower()
    responsable_filter = (responsable or "").strip().lower()
    out = []
    for row in rows:
        obra_value = (row.get("obra") or "").strip().lower()
        responsable_value = (row.get("responsable") or "").strip().lower()
        if obra_filter and obra_filter not in obra_value:
            continue
        if responsable_filter and responsable_filter not in responsable_value:
            continue
        if not _mobile_user_is_admin(user):
            if responsable_value != _mobile_user_responsable(user).lower():
                continue
        out.append(row)
    return out


def _provider_filters_from_request() -> dict[str, str]:
    return {
        "razon_social_poliutech": (request.args.get("razon_social_poliutech") or "").strip().lower(),
        "relacion": (request.args.get("relacion") or "").strip().upper(),
    }


def _provider_row_matches_filters(row: dict, filters: dict[str, str]) -> bool:
    for field, needle in filters.items():
        value = str(row.get(field, "")).strip()
        if field == "relacion":
            if needle and value.upper() != needle:
                return False
        elif needle and needle not in value.lower():
            return False
    return True


def _filter_provider_rows(rows: list[dict], filters: dict[str, str]) -> list[dict]:
    return [row for row in rows if _provider_row_matches_filters(row, filters)]


def _normalize_prospecto_status(value: object) -> str:
    status = str(value or "").strip().upper()
    return status if status in PROSPECT_STATUS_OPTIONS else "PENDIENTE"


def _prospecto_to_row(item: "Prospecto", idx: Optional[int] = None) -> dict:
    position = idx if idx is not None else (item.id or 0)
    return {
        "id": item.id,
        "numero": position,
        "titulo": (item.titulo or "").strip(),
        "descripcion": (item.descripcion or "").strip(),
        "contacto": (item.contacto or "").strip(),
        "telefono": (item.telefono or "").strip(),
        "correo": (item.correo or "").strip(),
        "status": _normalize_prospecto_status(item.status),
        "responsable": (item.responsable or "").strip(),
        "seguimiento_count": len(item.seguimientos or []),
    }


def _load_prospectos() -> list[dict]:
    query = Prospecto.query.order_by(Prospecto.id.desc())
    items = query.all()
    return [_prospecto_to_row(item, idx) for idx, item in enumerate(items, start=1)]


def _prospectos_filters_from_request() -> dict[str, str]:
    status_raw = (request.args.get("status") or "").strip()
    return {
        "titulo": (request.args.get("titulo") or "").strip().lower(),
        "status": _normalize_prospecto_status(status_raw) if status_raw else "",
        "contacto": (request.args.get("contacto") or "").strip().lower(),
    }


def _prospecto_matches_filters(row: dict, filters: dict[str, str]) -> bool:
    titulo = filters.get("titulo") or ""
    status = filters.get("status") or ""
    contacto = filters.get("contacto") or ""

    if titulo and titulo not in str(row.get("titulo", "")).strip().lower():
        return False
    if status and status != _normalize_prospecto_status(row.get("status")):
        return False
    if contacto and contacto not in str(row.get("contacto", "")).strip().lower():
        return False
    return True


def _filter_prospectos(rows: list[dict], filters: dict[str, str]) -> list[dict]:
    return [row for row in rows if _prospecto_matches_filters(row, filters)]


def _normalize_ticket_status(value: object) -> str:
    status = str(value or "").strip().upper()
    aliases = {
        "NUEVO": "EN REVISION",
        "ABIERTO": "EN REVISION",
        "EN PROCESO": "EN REVISION",
        "PENDIENTE": "EN REVISION",
        "ESPERANDO RESPUESTA": "RESUELTO",
    }
    status = aliases.get(status, status)
    return status if status in TICKET_STATUS_OPTIONS else "EN REVISION"


def _normalize_ticket_priority(value: object) -> str:
    priority = str(value or "").strip().upper()
    return priority if priority in TICKET_PRIORITY_OPTIONS else "MEDIA"


def _normalize_ticket_category(value: object) -> str:
    category = str(value or "").strip().upper()
    return category if category in TICKET_CATEGORY_OPTIONS else "GENERAL"


def _ticket_is_closed(status: str) -> bool:
    return _normalize_ticket_status(status) == "CERRADO"


def _ticket_upload_root(ticket_id: int) -> Path:
    base = Path(app.static_folder or "static") / "uploads" / "tickets" / str(ticket_id)
    base.mkdir(parents=True, exist_ok=True)
    return base


def _ticket_file_is_allowed(filename: str) -> bool:
    ext = Path(filename or "").suffix.lower()
    return bool(ext and ext in TICKET_ALLOWED_EXTENSIONS)


def _ticket_public_url(adjunto: "TicketAdjunto") -> str:
    return url_for("static", filename=(adjunto.ruta_relativa or "").replace("\\", "/"))


def _save_ticket_attachments(ticket: "TicketSoporte", files, comentario: Optional["TicketComentario"] = None) -> int:
    saved = 0
    for uploaded in list(files or [])[:TICKET_MAX_ATTACHMENTS]:
        original = (uploaded.filename or "").strip()
        if not original:
            continue
        if not _ticket_file_is_allowed(original):
            raise ValueError(f"El archivo '{original}' no tiene un formato permitido.")

        safe_original = secure_filename(original) or "adjunto"
        ext = Path(safe_original).suffix.lower()
        unique_name = f"{datetime.utcnow().strftime('%Y%m%d%H%M%S%f')}_{saved + 1}{ext}"
        dest_dir = _ticket_upload_root(ticket.id)
        dest_path = dest_dir / unique_name
        uploaded.save(dest_path)

        rel_path = Path("uploads") / "tickets" / str(ticket.id) / unique_name
        size = dest_path.stat().st_size if dest_path.exists() else 0
        db.session.add(TicketAdjunto(
            ticket_id=ticket.id,
            comentario_id=getattr(comentario, "id", None),
            usuario_id=getattr(current_user, "id", None),
            nombre_original=original[:260],
            nombre_archivo=unique_name,
            ruta_relativa=str(rel_path).replace("\\", "/"),
            mime_type=uploaded.mimetype or mimetypes.guess_type(original)[0],
            tamano_bytes=int(size or 0),
        ))
        saved += 1
    return saved


def _ticket_to_row(ticket: "TicketSoporte") -> dict:
    return {
        "id": ticket.id,
        "folio": ticket.folio or f"TCK-{ticket.id:06d}",
        "asunto": ticket.asunto or "",
        "solicitante": ticket.solicitante or "",
        "empresa": ticket.empresa or "",
        "categoria": _normalize_ticket_category(ticket.categoria),
        "prioridad": _normalize_ticket_priority(ticket.prioridad),
        "estado": _normalize_ticket_status(ticket.estado),
        "responsable": ticket.responsable or "",
        "creado_en": ticket.creado_en,
        "actualizado_en": ticket.actualizado_en,
        "comentarios_count": len(ticket.comentarios or []),
        "adjuntos_count": len(ticket.adjuntos or []),
    }


def _ticket_filters_from_request() -> dict[str, str]:
    estado_raw = (request.args.get("estado") or "").strip()
    prioridad_raw = (request.args.get("prioridad") or "").strip()
    return {
        "q": (request.args.get("q") or "").strip().lower(),
        "estado": _normalize_ticket_status(estado_raw) if estado_raw else "",
        "prioridad": _normalize_ticket_priority(prioridad_raw) if prioridad_raw else "",
        "responsable": (request.args.get("responsable") or "").strip().lower(),
    }


def _tickets_base_query():
    query = TicketSoporte.query
    if not is_admin():
        ra = responsable_actual()
        query = query.filter(or_(TicketSoporte.responsable == ra, TicketSoporte.creado_por_id == getattr(current_user, "id", None)))
    return query


def _load_ticket_rows(filters: dict[str, str]) -> list[dict]:
    query = _tickets_base_query().order_by(TicketSoporte.creado_en.desc())
    if filters.get("estado"):
        query = query.filter(TicketSoporte.estado == filters["estado"])
    if filters.get("prioridad"):
        query = query.filter(TicketSoporte.prioridad == filters["prioridad"])
    if filters.get("responsable"):
        query = query.filter(db.func.lower(db.func.coalesce(TicketSoporte.responsable, "")).contains(filters["responsable"]))
    if filters.get("q"):
        q = f"%{filters['q']}%"
        query = query.filter(or_(
            db.func.lower(db.func.coalesce(TicketSoporte.folio, "")).like(q),
            db.func.lower(db.func.coalesce(TicketSoporte.asunto, "")).like(q),
            db.func.lower(db.func.coalesce(TicketSoporte.solicitante, "")).like(q),
        ))
    return [_ticket_to_row(ticket) for ticket in query.limit(300).all()]


def require_ticket_owner_or_admin(ticket: "TicketSoporte") -> None:
    if is_admin():
        return
    ra = responsable_actual()
    current_user_id = getattr(current_user, "id", None)
    if current_user_id and ticket.creado_por_id == current_user_id:
        return
    if ra and (ticket.responsable or "").strip().lower() == ra.strip().lower():
        return
    abort(403)


def _support_ticket_email_html(ticket: "TicketSoporte", detail_url: str) -> str:
    folio = escape(ticket.folio or f"TCK-{ticket.id:06d}")
    asunto = escape(ticket.asunto or "")
    descripcion = escape(ticket.descripcion or "")
    solicitante = escape(ticket.solicitante or "")
    correo = escape(ticket.correo or "Sin correo")
    categoria = escape(ticket.categoria or "GENERAL")
    prioridad = escape(ticket.prioridad or "MEDIA")
    responsable = escape(ticket.responsable or "Sin asignar")
    button_style = (
        "display:inline-block;min-width:150px;text-align:center;padding:14px 22px;"
        "border-radius:8px;text-decoration:none;font-weight:700;font-size:15px;"
        "background:#0C3C78;color:#ffffff;border:1px solid #0C3C78;"
    )
    return f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:760px;margin:0 auto;padding:30px 16px;">
          <div style="background:#ffffff;border:1px solid #d9e2ec;border-radius:10px;overflow:hidden;box-shadow:0 8px 24px rgba(15,45,80,.08);">
            <div style="background:#0C3C78;color:#ffffff;padding:22px 26px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;opacity:.9;">MAR · Soporte</div>
              <div style="font-size:23px;font-weight:800;margin-top:5px;">Nuevo ticket de soporte</div>
              <div style="font-size:14px;opacity:.92;margin-top:6px;">{folio}</div>
            </div>
            <div style="padding:26px;">
              <table style="border-collapse:collapse;width:100%;background:#ffffff;margin-bottom:20px;">
                <tr><td style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;width:34%;font-weight:700;color:#64748b;">Asunto</td><td style="padding:10px 12px;border:1px solid #dde3ea;font-weight:700;">{asunto}</td></tr>
                <tr><td style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;font-weight:700;color:#64748b;">Solicitante</td><td style="padding:10px 12px;border:1px solid #dde3ea;">{solicitante}</td></tr>
                <tr><td style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;font-weight:700;color:#64748b;">Correo</td><td style="padding:10px 12px;border:1px solid #dde3ea;">{correo}</td></tr>
                <tr><td style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;font-weight:700;color:#64748b;">Categoria</td><td style="padding:10px 12px;border:1px solid #dde3ea;">{categoria}</td></tr>
                <tr><td style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;font-weight:700;color:#64748b;">Prioridad</td><td style="padding:10px 12px;border:1px solid #dde3ea;">{prioridad}</td></tr>
                <tr><td style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;font-weight:700;color:#64748b;">Responsable</td><td style="padding:10px 12px;border:1px solid #dde3ea;">{responsable}</td></tr>
              </table>
              <div style="background:#f8fafc;border:1px solid #dbe4ef;border-radius:10px;padding:16px 18px;margin-bottom:22px;">
                <div style="font-size:12px;text-transform:uppercase;letter-spacing:.7px;color:#64748b;font-weight:800;margin-bottom:8px;">Descripcion del problema</div>
                <div style="white-space:pre-wrap;line-height:1.5;">{descripcion}</div>
              </div>
              <a href="{detail_url}" style="{button_style}">Ver Ticket</a>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _send_support_ticket_email(ticket: "TicketSoporte") -> None:
    recipients = notification_targets("ticket_soporte", "email") or _parse_email_list(SUPPORT_TICKET_EMAIL)
    if not recipients:
        raise ValueError("No hay correo configurado para soporte.")
    detail_url = url_for("soporte_ticket_detalle", ticket_id=ticket.id, _external=True)
    _create_in_app_notifications(
        _user_ids_for_emails(recipients),
        title=f"Nuevo ticket de soporte {ticket.folio or ticket.id}",
        body=f"{ticket.asunto or 'Sin asunto'} · Prioridad {ticket.prioridad or 'MEDIA'}",
        data={"type": "ticket_soporte", "ticket_id": str(ticket.id), "url": detail_url},
        include_admin=True,
    )
    msg = EmailMessage()
    msg["Subject"] = f"Nuevo ticket de soporte {ticket.folio or ticket.id}"
    msg["From"] = f"SISTEMA MAR DE TICKETS <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Nuevo ticket de soporte {ticket.folio or ticket.id}\n"
        f"Asunto: {ticket.asunto or ''}\n"
        f"Solicitante: {ticket.solicitante or ''}\n"
        f"Correo: {ticket.correo or ''}\n"
        f"Categoria: {ticket.categoria or ''}\n"
        f"Prioridad: {ticket.prioridad or ''}\n"
        f"Responsable: {ticket.responsable or ''}\n\n"
        f"Descripcion:\n{ticket.descripcion or ''}\n\n"
        f"Ver ticket: {detail_url}\n"
    )
    msg.add_alternative(_support_ticket_email_html(ticket, detail_url), subtype="html")

    _send_smtp_message(msg, to_addrs=recipients)
    _send_configured_sms(
        "ticket_soporte",
        f"Nuevo ticket {ticket.folio or ticket.id}: {ticket.asunto or 'Soporte'} ({ticket.prioridad or 'MEDIA'}).",
    )


def _support_ticket_update_recipients(
    ticket: "TicketSoporte", *, include_requester: bool = True
) -> list[str]:
    support_recipients = notification_targets("ticket_soporte", "email") or _parse_email_list(
        SUPPORT_TICKET_EMAIL
    )
    requester_recipients: list[str] = []
    if include_requester:
        requester_recipients.extend(_parse_email_list(ticket.correo))
        creator = getattr(ticket, "creado_por", None)
        requester_recipients.extend(_parse_email_list(getattr(creator, "correo", None)))
    return _unique_emails(requester_recipients, support_recipients)


def _support_ticket_update_email_html(
    ticket: "TicketSoporte",
    *,
    author: str,
    detail_url: str,
    changes: list[str],
    comment: str,
    internal: bool,
) -> str:
    status = _normalize_ticket_status(ticket.estado)
    status_meta = TICKET_STATUS_META[status]
    status_colors = {
        "primary": "#0d6efd",
        "warning": "#f59f00",
        "success": "#198754",
    }
    status_color = status_colors.get(status_meta["color"], "#0d6efd")
    changes_html = "".join(
        f'<li style="margin:0 0 7px;">{escape(change)}</li>' for change in changes
    )
    if changes_html:
        changes_block = f"""
          <div style="margin:20px 0;padding:16px 18px;border:1px solid #dbe4ef;border-radius:8px;background:#f8fafc;">
            <div style="font-size:12px;text-transform:uppercase;letter-spacing:.6px;color:#64748b;font-weight:800;margin-bottom:10px;">Cambios</div>
            <ul style="margin:0;padding-left:20px;">{changes_html}</ul>
          </div>
        """
    else:
        changes_block = ""

    comment_block = ""
    if comment:
        comment_label = "Comentario interno" if internal else "Nueva respuesta"
        comment_block = f"""
          <div style="margin:20px 0;padding:16px 18px;border-left:6px solid {status_color};background:#f8fafc;">
            <div style="font-size:12px;text-transform:uppercase;letter-spacing:.6px;color:#64748b;font-weight:800;margin-bottom:8px;">{comment_label}</div>
            <div style="white-space:pre-wrap;line-height:1.55;">{escape(comment)}</div>
          </div>
        """

    return f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:720px;margin:0 auto;padding:28px 14px;">
          <div style="background:#ffffff;border:1px solid #d9e2ec;border-radius:10px;overflow:hidden;">
            <div style="background:#0c3c78;color:#ffffff;padding:22px 26px;">
              <div style="font-size:12px;letter-spacing:.8px;text-transform:uppercase;font-weight:800;opacity:.85;">Ticket actualizado</div>
              <div style="font-size:24px;font-weight:800;margin-top:5px;">{escape(ticket.folio or f'TCK-{ticket.id:06d}')}</div>
              <div style="font-size:15px;margin-top:5px;opacity:.92;">{escape(ticket.asunto or '')}</div>
            </div>
            <div style="padding:24px 26px;">
              <div style="display:inline-block;background:{status_color};color:#ffffff;border-radius:6px;padding:8px 12px;font-weight:800;">{escape(status_meta['label'])}</div>
              <p style="margin:18px 0 0;color:#475569;">Actualizado por <strong>{escape(author or 'Sistema')}</strong>.</p>
              {changes_block}
              {comment_block}
              <table style="width:100%;border-collapse:collapse;margin:20px 0;">
                <tr><td style="padding:9px;border:1px solid #dbe4ef;color:#64748b;font-weight:700;width:34%;">Prioridad</td><td style="padding:9px;border:1px solid #dbe4ef;">{escape(ticket.prioridad or 'MEDIA')}</td></tr>
                <tr><td style="padding:9px;border:1px solid #dbe4ef;color:#64748b;font-weight:700;">Categoría</td><td style="padding:9px;border:1px solid #dbe4ef;">{escape(ticket.categoria or 'GENERAL')}</td></tr>
                <tr><td style="padding:9px;border:1px solid #dbe4ef;color:#64748b;font-weight:700;">Responsable</td><td style="padding:9px;border:1px solid #dbe4ef;">{escape(ticket.responsable or 'Sin asignar')}</td></tr>
              </table>
              <a href="{escape(detail_url)}" style="display:inline-block;background:#0c3c78;color:#ffffff;text-decoration:none;padding:12px 18px;border-radius:7px;font-weight:800;">Ver ticket</a>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _send_support_ticket_update_email(
    ticket: "TicketSoporte",
    *,
    author: str,
    changes: Optional[list[str]] = None,
    comment: str = "",
    internal: bool = False,
) -> list[str]:
    changes = changes or []
    recipients = _support_ticket_update_recipients(ticket, include_requester=not internal)
    if not recipients:
        raise ValueError("No hay correos configurados para avisos del ticket.")

    folio = ticket.folio or f"TCK-{ticket.id:06d}"
    detail_url = url_for("soporte_ticket_detalle", ticket_id=ticket.id, _external=True)
    update_label = "Comentario interno" if internal else "Actualización"
    lines = [
        f"{update_label} del ticket {folio}",
        f"Asunto: {ticket.asunto or ''}",
        f"Estado: {TICKET_STATUS_META[_normalize_ticket_status(ticket.estado)]['label']}",
        f"Prioridad: {ticket.prioridad or 'MEDIA'}",
        f"Responsable: {ticket.responsable or 'Sin asignar'}",
        f"Actualizado por: {author or 'Sistema'}",
    ]
    if changes:
        lines.extend(["", "Cambios:", *[f"- {change}" for change in changes]])
    if comment:
        lines.extend(["", "Comentario:", comment])
    lines.extend(["", f"Ver ticket: {detail_url}"])

    msg = EmailMessage()
    msg["Subject"] = f"{update_label} de ticket {folio}: {ticket.asunto or 'Soporte'}"
    msg["From"] = f"SISTEMA MAR DE TICKETS <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content("\n".join(lines))
    msg.add_alternative(
        _support_ticket_update_email_html(
            ticket,
            author=author,
            detail_url=detail_url,
            changes=changes,
            comment=comment,
            internal=internal,
        ),
        subtype="html",
    )
    _send_smtp_message(msg, to_addrs=recipients)
    return recipients


def _build_simple_xls(sheet_name: str, headers: list[str], rows: list[list[str]]) -> bytes:
    def html_cell(value: object) -> str:
        text = "" if value is None else str(value)
        text = text.replace("\r\n", "\n").replace("\r", "\n")
        return escape(text).replace("\n", "<br>")

    parts = [
        "<html>",
        "<head>",
        '<meta http-equiv="Content-Type" content="text/html; charset=utf-8" />',
        f"<title>{escape(sheet_name)}</title>",
        "</head>",
        "<body>",
        "<table border='1'>",
        "<thead><tr>",
    ]
    for header in headers:
        parts.append(f"<th>{html_cell(header)}</th>")
    parts.append("</tr></thead><tbody>")
    for row in rows:
        parts.append("<tr>")
        for cell in row:
            parts.append(f"<td>{html_cell(cell)}</td>")
        parts.append("</tr>")
    parts.append("</tbody></table></body></html>")
    return "".join(parts).encode("utf-8")


def _normalize_import_header(value: object) -> str:
    raw = str(value or "").strip().lower()
    normalized = unicodedata.normalize("NFKD", raw)
    normalized = "".join(ch for ch in normalized if not unicodedata.combining(ch))
    return normalized


def _load_prospectos_from_xlsx(file_bytes: bytes) -> list[dict]:
    with zipfile.ZipFile(io.BytesIO(file_bytes)) as workbook_zip:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in workbook_zip.namelist():
            shared_root = ET.fromstring(workbook_zip.read("xl/sharedStrings.xml"))
            for item in shared_root.findall("a:si", XLSX_NS):
                shared_strings.append(
                    "".join((node.text or "") for node in item.findall(".//a:t", XLSX_NS)).strip()
                )

        workbook_root = ET.fromstring(workbook_zip.read("xl/workbook.xml"))
        rels_root = ET.fromstring(workbook_zip.read("xl/_rels/workbook.xml.rels"))
        rel_map = {
            rel.attrib.get("Id"): rel.attrib.get("Target", "")
            for rel in rels_root.findall("p:Relationship", XLSX_NS)
        }

        target_sheet = None
        for sheet in workbook_root.findall("a:sheets/a:sheet", XLSX_NS):
            rel_id = sheet.attrib.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
            if rel_id:
                target = rel_map.get(rel_id, "")
                if target:
                    target_sheet = f"xl/{target.lstrip('/')}"
                    break

        if not target_sheet or target_sheet not in workbook_zip.namelist():
            return []

        sheet_root = ET.fromstring(workbook_zip.read(target_sheet))
        parsed_rows: list[list[str]] = []
        for row in sheet_root.findall("a:sheetData/a:row", XLSX_NS):
            values_by_col: dict[int, str] = {}
            for cell in row.findall("a:c", XLSX_NS):
                ref = cell.attrib.get("r", "")
                values_by_col[_excel_col_to_index(ref)] = _xlsx_cell_text(cell, shared_strings)
            if not values_by_col:
                continue
            max_col = max(values_by_col)
            parsed_rows.append([values_by_col.get(col, "").strip() for col in range(max_col + 1)])

        if len(parsed_rows) < 2:
            return []

        header_map = {
            _normalize_import_header(name): idx
            for idx, name in enumerate(parsed_rows[0])
            if str(name or "").strip()
        }

        required = ["titulo", "descripcion", "contacto", "telefono", "correo"]
        if any(col not in header_map for col in required):
            raise ValueError("El Excel debe incluir las columnas: Título, Descripción, Contacto, Teléfono y Correo.")

        rows: list[dict] = []
        for row in parsed_rows[1:]:
            titulo = row[header_map["titulo"]].strip() if len(row) > header_map["titulo"] else ""
            descripcion = row[header_map["descripcion"]].strip() if len(row) > header_map["descripcion"] else ""
            contacto = row[header_map["contacto"]].strip() if len(row) > header_map["contacto"] else ""
            telefono = row[header_map["telefono"]].strip() if len(row) > header_map["telefono"] else ""
            correo = row[header_map["correo"]].strip() if len(row) > header_map["correo"] else ""
            if not any([titulo, descripcion, contacto, telefono, correo]):
                continue
            rows.append({
                "titulo": titulo,
                "descripcion": descripcion,
                "contacto": contacto,
                "telefono": telefono,
                "correo": correo,
                "status": "PENDIENTE",
            })
        return rows


def _build_simple_xlsx(sheet_name: str, headers: list[str], rows: list[list[str]], column_widths: Optional[list[int]] = None) -> bytes:
    def cell_ref(row_idx: int, col_idx: int) -> str:
        label = ""
        num = col_idx
        while num > 0:
            num, rem = divmod(num - 1, 26)
            label = chr(65 + rem) + label
        return f"{label}{row_idx}"

    def inline_cell(row_idx: int, col_idx: int, value: object) -> str:
        text = escape("" if value is None else str(value))
        return (
            f'<c r="{cell_ref(row_idx, col_idx)}" t="inlineStr">'
            f"<is><t>{text}</t></is></c>"
        )

    cols_xml = ""
    if column_widths:
        cols_parts = []
        for idx, width in enumerate(column_widths, start=1):
            cols_parts.append(
                f'<col min="{idx}" max="{idx}" width="{width}" customWidth="1"/>'
            )
        cols_xml = f"<cols>{''.join(cols_parts)}</cols>"

    sheet_rows = []
    header_cells = "".join(inline_cell(1, idx, value) for idx, value in enumerate(headers, start=1))
    sheet_rows.append(f'<row r="1" s="1">{header_cells}</row>')

    for row_idx, row in enumerate(rows, start=2):
        cells = "".join(inline_cell(row_idx, col_idx, value) for col_idx, value in enumerate(row, start=1))
        sheet_rows.append(f'<row r="{row_idx}">{cells}</row>')

    sheet_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f"{cols_xml}"
        f"<sheetData>{''.join(sheet_rows)}</sheetData>"
        "</worksheet>"
    )

    workbook_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<sheets><sheet name="{escape(sheet_name)}" sheetId="1" r:id="rId1"/></sheets>'
        "</workbook>"
    )

    workbook_rels_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
        'Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" '
        'Target="styles.xml"/>'
        "</Relationships>"
    )

    root_rels_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
        'Target="xl/workbook.xml"/>'
        "</Relationships>"
    )

    content_types_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/styles.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        "</Types>"
    )

    styles_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<fonts count="2">'
        '<font><sz val="11"/><name val="Calibri"/></font>'
        '<font><b/><sz val="11"/><name val="Calibri"/></font>'
        '</fonts>'
        '<fills count="2">'
        '<fill><patternFill patternType="none"/></fill>'
        '<fill><patternFill patternType="gray125"/></fill>'
        '</fills>'
        '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        '<cellXfs count="2">'
        '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
        '<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1"/>'
        '</cellXfs>'
        '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
        "</styleSheet>"
    )

    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types_xml)
        zf.writestr("_rels/.rels", root_rels_xml)
        zf.writestr("xl/workbook.xml", workbook_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", workbook_rels_xml)
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)
        zf.writestr("xl/styles.xml", styles_xml)
    return output.getvalue()


def _build_matrix_xlsx(sheet_name: str, rows: list[list[str]], column_widths: Optional[list[int]] = None) -> bytes:
    def cell_ref(row_idx: int, col_idx: int) -> str:
        label = ""
        num = col_idx
        while num > 0:
            num, rem = divmod(num - 1, 26)
            label = chr(65 + rem) + label
        return f"{label}{row_idx}"

    def inline_cell(row_idx: int, col_idx: int, value: object) -> str:
        text = escape("" if value is None else str(value))
        return f'<c r="{cell_ref(row_idx, col_idx)}" t="inlineStr"><is><t>{text}</t></is></c>'

    cols_xml = ""
    if column_widths:
        cols_xml = "<cols>" + "".join(
            f'<col min="{idx}" max="{idx}" width="{width}" customWidth="1"/>'
            for idx, width in enumerate(column_widths, start=1)
        ) + "</cols>"

    sheet_rows = []
    for row_idx, row in enumerate(rows, start=1):
        cells = "".join(inline_cell(row_idx, col_idx, value) for col_idx, value in enumerate(row, start=1))
        sheet_rows.append(f'<row r="{row_idx}">{cells}</row>')

    sheet_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f"{cols_xml}<sheetData>{''.join(sheet_rows)}</sheetData></worksheet>"
    )
    workbook_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<sheets><sheet name="{escape(sheet_name)}" sheetId="1" r:id="rId1"/></sheets></workbook>'
    )
    workbook_rels_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        "</Relationships>"
    )
    root_rels_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        "</Relationships>"
    )
    content_types_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        "</Types>"
    )
    styles_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>'
        '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>'
        '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        '<cellXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/></cellXfs>'
        '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
        "</styleSheet>"
    )
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types_xml)
        zf.writestr("_rels/.rels", root_rels_xml)
        zf.writestr("xl/workbook.xml", workbook_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", workbook_rels_xml)
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)
        zf.writestr("xl/styles.xml", styles_xml)
    return output.getvalue()

from flask import (
    Flask, render_template, render_template_string, request, redirect, url_for,
    flash, jsonify, Response, abort, g, current_app, send_file
)

from sqlalchemy import text, or_, and_, case
from sqlalchemy.exc import IntegrityError

# ReportLab (PDF)
from reportlab.lib.pagesizes import A4, landscape
from reportlab.platypus import Table, TableStyle, Paragraph, SimpleDocTemplate, Spacer, KeepTogether
from reportlab.lib import colors
from reportlab.lib.units import mm
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.lib.enums import TA_JUSTIFY

# Excel
try:
    from openpyxl import Workbook
    from openpyxl.chart import BarChart, LineChart, PieChart, Reference
    from openpyxl.chart.label import DataLabelList
    from openpyxl.utils import get_column_letter
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
except Exception:
    Workbook = None  # la app sigue arrancando aunque falte openpyxl
    get_column_letter = None

# WhatsApp Cloud API (Meta)
from apscheduler.schedulers.background import BackgroundScheduler

# Auth (Flask-Login)
from flask_login import LoginManager, login_user, login_required, logout_user, current_user

# ---------------------------------------------------------
# Config
# ---------------------------------------------------------
TZ_CDMX = ZoneInfo("America/Mexico_City")

def now_cdmx_naive() -> datetime:
    """Hora CDMX (naive). Úsala para timestamps en DB/UX sin desfases."""
    return datetime.now(TZ_CDMX).replace(tzinfo=None)

DEFAULT_SECRET_KEY = "poliutech_mar_checkpoint_superseguro"
DEFAULT_DATABASE_URL = "sqlite:///mar3.db"
MAR_BLUE = "#0C3C78"
MAR_BLUE_XLSX = "0C3C78"

META_WHATSAPP_ACCESS_TOKEN = os.getenv("META_WHATSAPP_ACCESS_TOKEN", "").strip()
META_WHATSAPP_PHONE_NUMBER_ID = os.getenv("META_WHATSAPP_PHONE_NUMBER_ID", "").strip()
META_WHATSAPP_TEMPLATE_NAME = os.getenv("META_WHATSAPP_TEMPLATE_NAME", "mar_notificacion").strip()
META_WHATSAPP_TEMPLATE_LANGUAGE = os.getenv("META_WHATSAPP_TEMPLATE_LANGUAGE", "es_MX").strip()
META_GRAPH_API_VERSION = os.getenv("META_GRAPH_API_VERSION", "v23.0").strip()
WHATSAPP_PROVIDER = os.getenv("WHATSAPP_PROVIDER", "meta").strip().lower()
GREEN_API_ID_INSTANCE = os.getenv("GREEN_API_ID_INSTANCE", "").strip()
GREEN_API_TOKEN_INSTANCE = os.getenv("GREEN_API_TOKEN_INSTANCE", "").strip()
GREEN_API_API_URL = os.getenv("GREEN_API_API_URL", "https://api.greenapi.com").strip().rstrip("/")
WHATSAPP_DAILY_LIMIT = max(1, int(os.getenv("WHATSAPP_DAILY_LIMIT", "20")))
_WHATSAPP_SEND_TIMESTAMPS: list[datetime] = []
_WHATSAPP_SEND_LOCK = threading.Lock()
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID", "").strip()
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN", "").strip()
TWILIO_SMS_FROM = os.getenv("TWILIO_SMS_FROM", "").strip()
TWILIO_MESSAGING_SERVICE_SID = os.getenv("TWILIO_MESSAGING_SERVICE_SID", "").strip()

DEFAULT_ADMIN_WHATSAPP_RECIPIENTS = (
    "whatsapp:+5215521323076,whatsapp:+5215610035643,whatsapp:+14055619808"
)
ADMIN_WHATSAPP_RECIPIENTS = os.getenv(
    "ADMIN_WHATSAPP_RECIPIENTS",
    DEFAULT_ADMIN_WHATSAPP_RECIPIENTS
).strip()
ADMIN_LIST: List[str] = [x.strip() for x in ADMIN_WHATSAPP_RECIPIENTS.split(",") if x.strip()]

SMTP_HOST = os.getenv("SMTP_HOST", "servidor15.escala.net.mx").strip()
SMTP_PORT = int(os.getenv("SMTP_PORT", "26"))
SMTP_USERNAME = os.getenv("SMTP_USERNAME", "cotizaciones@poliutech.com").strip()
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "Cotizaciones#2025@").strip()
SMTP_FROM = os.getenv("SMTP_FROM", SMTP_USERNAME).strip()
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID", "").strip()
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN", "").strip()
TWILIO_SMS_FROM = os.getenv("TWILIO_SMS_FROM", "").strip()
TWILIO_MESSAGING_SERVICE_SID = os.getenv("TWILIO_MESSAGING_SERVICE_SID", "").strip()
COTIZACION_REVIEW_EMAIL = "hjaramillo@poliutech.com,mescalera@poliutech.com"
COTIZACION_REVIEW_BCC_EMAIL = "sistemas@poliutech.com"
COTIZACION_RESPONSE_EMAIL = (os.getenv("COTIZACION_RESPONSE_EMAIL") or "umorales@poliutech.com").strip()
COTIZACION_APPROVALS_EMAIL = "aprobaciones@poliutech.com,mescalera@poliutech.com"
COTIZACION_REVIEW_RESULT_AAZCONA_EMAIL = "aazcona@poliutech.com"
GASTOS_REVIEW_EMAIL = "hjaramillo@poliutech.com,sistemas@poliutech.com"
GASTOS_REVIEW_BCC_EMAIL = ""
FINANZAS_AUTH_NOTIFY_EMAILS = "mescalera@poliutech.com,miguele@poliutech.com"
SUPPORT_TICKET_EMAIL = (os.getenv("SUPPORT_TICKET_EMAIL") or "sistemas@poliutech.com").strip()
USER_CREATION_EMAIL = "sistemas@poliutech.com"
RH_APPROVAL_EMAILS = "mescalera@poliutech.com,hjaramillo@poliutech.com"
RH_AUDIT_EMAIL = "sistemas@poliutech.com"
RH_ALLOWED_EXTENSIONS = {".pdf", ".png", ".jpg", ".jpeg", ".webp", ".doc", ".docx"}
COTIZACION_TRASH_RETENTION_DAYS = 30
REGISTRO_MAIL_HOST = os.getenv("REGISTRO_MAIL_HOST", "servidor15.escala.net.mx").strip()
REGISTRO_MAIL_PORT = int(os.getenv("REGISTRO_MAIL_PORT", "26"))
REGISTRO_MAIL_USERNAME = os.getenv("REGISTRO_MAIL_USERNAME", "info@poliutech.com").strip()
REGISTRO_MAIL_PASSWORD = os.getenv("REGISTRO_MAIL_PASSWORD", "Info@2025?").strip()
REGISTRO_MAIL_FROM = os.getenv("REGISTRO_MAIL_FROM", REGISTRO_MAIL_USERNAME).strip()
REGISTRO_MAIL_ATTACHMENT = Path(__file__).resolve().parent / "portafolio.pdf"


def _smtp_quota_rejected(exc: Exception) -> bool:
    if not isinstance(exc, smtplib.SMTPDataError):
        return False
    message = (exc.smtp_error or b"").decode("utf-8", errors="ignore").lower()
    return exc.smtp_code in {452, 550, 552, 554} and any(
        marker in message
        for marker in ("limit", "quota", "too many", "outgoing messages", "rate")
    )


def _send_smtp_message(
    msg: EmailMessage,
    *,
    to_addrs=None,
    starttls: bool = False,
    prefer_registration: bool = False,
    transport=None,
) -> dict:
    """Send mail and retry with the alternate Poliutech mailbox on quota rejection."""
    audit_email = "sistemas@poliutech.com"
    raw_envelope = []
    if to_addrs:
        raw_envelope.extend([to_addrs] if isinstance(to_addrs, str) else list(to_addrs))
    else:
        raw_envelope.extend(msg.get_all("To", []))
        raw_envelope.extend(msg.get_all("Cc", []))
        raw_envelope.extend(msg.get_all("Bcc", []))
    envelope = []
    seen_recipients = set()
    for _, address in getaddresses([str(value) for value in raw_envelope]):
        key = address.strip().lower()
        if key and key not in seen_recipients:
            seen_recipients.add(key)
            envelope.append(address.strip())
    if audit_email not in seen_recipients:
        envelope.append(audit_email)

    primary = (SMTP_HOST, SMTP_PORT, SMTP_USERNAME, SMTP_PASSWORD)
    registration = (REGISTRO_MAIL_HOST, REGISTRO_MAIL_PORT, REGISTRO_MAIL_USERNAME, REGISTRO_MAIL_PASSWORD)
    accounts = [registration, primary] if prefer_registration else [primary, registration]
    unique_accounts = []
    seen = set()
    for account in accounts:
        key = (account[0].lower(), account[1], account[2].lower())
        if account[2] and key not in seen:
            seen.add(key)
            unique_accounts.append(account)

    original_from = msg.get("From", "")
    display_name, _ = parseaddr(original_from)
    smtp_transport = transport or smtplib.SMTP
    first_error = None
    for index, (host, port, username, password) in enumerate(unique_accounts):
        if index:
            if "From" in msg:
                msg.replace_header("From", formataddr((display_name or "SISTEMA MAR", username)))
            else:
                msg["From"] = formataddr((display_name or "SISTEMA MAR", username))
            logger.warning("SMTP principal sin cuota; reintentando correo con %s.", username)
        try:
            with smtp_transport(host, port, timeout=30) as smtp:
                smtp.ehlo()
                if starttls:
                    smtp.starttls()
                    smtp.ehlo()
                smtp.login(username, password)
                refused = smtp.send_message(msg, to_addrs=envelope) or {}
            return refused
        except Exception as exc:
            if index == 0 and len(unique_accounts) > 1 and _smtp_quota_rejected(exc):
                first_error = exc
                continue
            if first_error is not None:
                raise RuntimeError(
                    f"La cuenta principal alcanzó su cuota y el respaldo {username} también falló: {exc}"
                ) from exc
            raise
FIREBASE_CREDENTIALS_FILE = os.getenv("FIREBASE_CREDENTIALS_FILE", "").strip()
FIREBASE_CREDENTIALS_JSON = os.getenv("FIREBASE_CREDENTIALS_JSON", "").strip()
PUSH_NOTIFICATIONS_ENABLED = os.getenv("PUSH_NOTIFICATIONS_ENABLED", "1").strip().lower() not in {"0", "false", "no"}
POLIUTECH_MESSENGER_URL = (
    os.getenv("POLIUTECH_MESSENGER_URL", "https://connect.poliutech.com").strip().rstrip("/")
)
MAR_MESSENGER_SHARED_SECRET = os.getenv("MAR_MESSENGER_SHARED_SECRET", "").strip()
MESSENGER_REQUEST_TIMEOUT_SECONDS = max(
    2.0,
    min(30.0, float(os.getenv("MESSENGER_REQUEST_TIMEOUT_SECONDS", "8"))),
)

NOTIFICATION_EVENT_CATALOG = {
    "rrhh_solicitud": ("Recursos Humanos", "Nueva solicitud o justificante"),
    "rrhh_resultado": ("Recursos Humanos", "Resultado de solicitud"),
    "cotizacion_nueva": ("Cotizaciones", "Nueva cotización"),
    "cotizacion_revision": ("Cotizaciones", "Solicitud de revisión o aprobación"),
    "cotizacion_actualizada": ("Cotizaciones", "Cotización modificada"),
    "cotizacion_resultado": ("Cotizaciones", "Aprobación o rechazo"),
    "cotizacion_seguimiento": ("Cotizaciones", "Seguimiento pendiente"),
    "ticket_soporte": ("Soporte", "Nuevo ticket de soporte"),
    "usuario_alta_cambio": ("Administración", "Alta o modificación de usuario"),
    # La clave se conserva por compatibilidad con destinatarios ya configurados.
    "reporte_diario": ("Operación", "Nuevo reporte semanal"),
    "solicitud_fondos": ("Finanzas", "Nueva solicitud de fondos"),
    "solicitud_fondos_resultado": ("Finanzas", "Resultado de solicitud de fondos"),
    "finanzas_autorizacion": ("Finanzas", "Partida autorizada para finanzas"),
    "gastos_revision": ("Gastos", "Comprobación enviada a revisión"),
    "gastos_autorizados": ("Gastos", "Gastos autorizados"),
    "gastos_resultado": ("Gastos", "Aprobación o rechazo de gastos"),
    "prospecto_etiqueta": ("Prospectos", "Usuario etiquetado en prospecto"),
    "cotizacion_etiqueta": ("Cotizaciones", "Usuario etiquetado en seguimiento"),
}
NOTIFICATION_CHANNEL_CATALOG = {
    "email": "Correo",
    "sms": "SMS",
    "whatsapp": "WhatsApp",
    "push": "App móvil",
}

# Usa SIEMPRE los modelos desde models.py para evitar duplicados
from models import (
    db,
    Cliente,
    Concepto,
    Cotizacion,
    CotizacionDetalle,
    CotizacionSeguimiento,
    ObraBitacora,
    ObraCronogramaActividad,
    CotizacionAsignacion,
    CotizacionVersion,
    Factura,
    ProyectoAsignacion,
    VoiceCommandLog,
    Usuario,
    MobileDevice,
    NotificationRecipient,
    NotificationSubscription,
    InAppNotification,
    MessengerNotificationOutbox,
    CompanyBranding,
    DemoEnvironment,
    DemoInvitation,
    RegistroObra,
    RegistroObraSeguimiento,
    Prospecto,
    ProspectoSeguimiento,
    TicketSoporte,
    TicketComentario,
    TicketAdjunto,
    ActivityLog,
    SolicitudRH,
    InventarioProducto,
    InventarioMovimiento,
    OrdenCompra,
    OrdenCompraPartida,
    SolicitudRecurso,
    SolicitudRecursoPartida,
    ReporteDiario,
    MovimientoFinanciero,
    ComprobacionGasto,
    ComprobacionAdjunto,
)

try:
    from models import MovimientoFinancieroPago
except ImportError:
    class MovimientoFinancieroPago(db.Model):
        __tablename__ = "movimiento_financiero_pago"

        id = db.Column(db.Integer, primary_key=True)
        movimiento_id = db.Column(db.Integer, db.ForeignKey("movimiento_financiero.id"), nullable=False, index=True)
        fecha = db.Column(db.DateTime, default=datetime.utcnow, nullable=False, index=True)
        monto = db.Column(db.Float, default=0.0, nullable=False)
        referencia = db.Column(db.String(120))
        notas = db.Column(db.Text)
        responsable = db.Column(db.String(120))
        usuario_id = db.Column(db.Integer, db.ForeignKey("usuario.id"), nullable=True)
        creado_en = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)

        movimiento = db.relationship("MovimientoFinanciero")
        usuario = db.relationship("Usuario", backref=db.backref("pagos_creditos_financieros_fallback", lazy=True))

# ---------------------------------------------------------
# Flask + DB + Login
# ---------------------------------------------------------
app = Flask(__name__)
MIGRATION_TARGET_URL = os.getenv("MIGRATION_TARGET_URL", "").strip().rstrip("/")

@app.before_request
def redirect_migrated_service():
    if not MIGRATION_TARGET_URL:
        return None
    suffix = request.full_path if request.query_string else request.path
    return redirect(f"{MIGRATION_TARGET_URL}{suffix}", code=308)

app.secret_key = os.getenv("FLASK_SECRET_KEY", DEFAULT_SECRET_KEY)
app.config["SQLALCHEMY_DATABASE_URI"] = os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
app.config.update(
    SMTP_HOST=SMTP_HOST,
    SMTP_PORT=SMTP_PORT,
    SMTP_USERNAME=SMTP_USERNAME,
    SMTP_PASSWORD=SMTP_PASSWORD,
    SMTP_FROM=SMTP_FROM,
    REGISTRO_MAIL_HOST=REGISTRO_MAIL_HOST,
    REGISTRO_MAIL_PORT=REGISTRO_MAIL_PORT,
    REGISTRO_MAIL_USERNAME=REGISTRO_MAIL_USERNAME,
    REGISTRO_MAIL_PASSWORD=REGISTRO_MAIL_PASSWORD,
)

# Render monta el disco persistente de este servicio en /data. En desarrollo se
# conserva static/uploads para no exigir una ruta especial en cada equipo.
_configured_upload_root = (os.getenv("UPLOAD_STORAGE_ROOT") or "").strip()
if _configured_upload_root:
    UPLOAD_STORAGE_ROOT = Path(_configured_upload_root).expanduser().resolve()
elif Path("/data").is_dir():
    UPLOAD_STORAGE_ROOT = Path("/data/uploads")
else:
    UPLOAD_STORAGE_ROOT = Path(app.static_folder or "static").resolve() / "uploads"

logger = logging.getLogger(__name__)

db.init_app(app)


@app.context_processor
def inject_endpoint_helpers():
    def endpoint_exists(endpoint: str) -> bool:
        return endpoint in current_app.view_functions

    return {
        "endpoint_exists": endpoint_exists,
        "contabilidad_can_view": lambda: can_access_contabilidad(current_user),
        "facturas_recibidas_can_view": lambda: can_access_facturas_recibidas(current_user),
        "gastos_admin_can_view": lambda: _gastos_admin_can_view(),
        "estado_cuenta_recursos_can_view": lambda: _estado_cuenta_recursos_can_view(),
        "evaluacion_departamental_can_view": lambda: _evaluacion_departamental_can_view(),
        "altas_can_view": lambda: _altas_can_view(),
    }


login_manager = LoginManager()
login_manager.init_app(app)
login_manager.login_view = "login"

@login_manager.user_loader
def load_user(user_id):
    try:
        return Usuario.query.get(int(user_id))
    except Exception:
        return None


@app.context_processor
def inject_in_app_notification_count():
    unread_count = 0
    if getattr(current_user, "is_authenticated", False):
        try:
            unread_count = InAppNotification.query.filter_by(
                usuario_id=current_user.id,
                leida_en=None,
            ).count()
        except Exception:
            db.session.rollback()
    return {
        "notification_unread_count": unread_count,
        "notification_unread_label": "99+" if unread_count > 99 else str(unread_count),
    }


@app.get("/notificaciones")
@login_required
def notificaciones():
    estado = (request.args.get("estado") or "todas").strip().lower()
    query = InAppNotification.query.filter_by(usuario_id=current_user.id)
    if estado == "no-leidas":
        query = query.filter(InAppNotification.leida_en.is_(None))
    elif estado == "leidas":
        query = query.filter(InAppNotification.leida_en.is_not(None))
    else:
        estado = "todas"

    rows = query.order_by(InAppNotification.creada_en.desc(), InAppNotification.id.desc()).limit(300).all()
    unread_count = InAppNotification.query.filter_by(usuario_id=current_user.id, leida_en=None).count()
    total_count = InAppNotification.query.filter_by(usuario_id=current_user.id).count()
    return render_template(
        "notificaciones.html",
        title="Mis notificaciones",
        notifications=rows,
        estado=estado,
        unread_count=unread_count,
        total_count=total_count,
    )


@app.get("/notificaciones/<int:notification_id>/abrir")
@login_required
def notificacion_abrir(notification_id: int):
    notification = InAppNotification.query.filter_by(
        id=notification_id,
        usuario_id=current_user.id,
    ).first_or_404()
    if notification.leida_en is None:
        notification.leida_en = now_cdmx_naive()
        db.session.commit()
    destination = (notification.destino_url or "").strip()
    if not destination.startswith("/") or destination.startswith("//"):
        destination = url_for("notificaciones")
    return redirect(destination)


@app.post("/notificaciones/marcar-leidas")
@login_required
def notificaciones_marcar_leidas():
    updated = InAppNotification.query.filter_by(
        usuario_id=current_user.id,
        leida_en=None,
    ).update({InAppNotification.leida_en: now_cdmx_naive()}, synchronize_session=False)
    db.session.commit()
    flash(f"Se marcaron {updated} notificación(es) como leídas.", "success")
    return redirect(url_for("notificaciones"))


@app.post("/notificaciones/<int:notification_id>/eliminar")
@login_required
def notificacion_eliminar(notification_id: int):
    notification = InAppNotification.query.filter_by(
        id=notification_id,
        usuario_id=current_user.id,
    ).first_or_404()
    db.session.delete(notification)
    db.session.commit()
    flash("Notificación eliminada.", "success")
    return redirect(url_for("notificaciones"))


@app.post("/notificaciones/eliminar-todas")
@login_required
def notificaciones_eliminar_todas():
    deleted = InAppNotification.query.filter_by(usuario_id=current_user.id).delete(synchronize_session=False)
    db.session.commit()
    flash(f"Se eliminaron {deleted} notificación(es).", "success")
    return redirect(url_for("notificaciones"))

# ---------------------------------------------------------
# 🔒 Enforce login for ALL pages (except /login + static)
# ---------------------------------------------------------
@app.before_request
def _require_login_everywhere():
    """Protege TODAS las páginas del sistema.

    Si el usuario NO está autenticado, lo mandamos a /login.
    Esto cubre cualquier ruta/HTML aunque olvides poner @login_required.
    """
    # Permitir estáticos
    if request.path.startswith("/static/") or request.endpoint == "static":
        return

    # Permitir autenticación y recuperación de acceso
    if request.endpoint in {"login", "forgot_password", "reset_password", "preventa_demo"}:
        return
    # El portal externo usa una sesión aislada para proveedores. Sus rutas de
    # Finanzas conservan la autenticación interna de MARWHATS.
    if (
        request.endpoint
        and request.endpoint.startswith("portal_facturas.")
        and not request.endpoint.startswith("portal_facturas.finanzas")
    ):
        return
    if request.path in ("/health", "/ping"):
        return
    if request.path.startswith("/gastos-viaticos/revision/"):
        return
    if request.path.startswith("/cotizaciones/revision/"):
        return
    if request.path.startswith("/api/mobile/"):
        return
    if request.path.startswith("/cotizaciones/") and request.path.endswith("/export.pdf"):
        auth_header = (request.headers.get("Authorization") or "").strip()
        if auth_header.lower().startswith("bearer "):
            return

    # Si ya está logueado, ok
    if current_user.is_authenticated:
        return

    # Redirigir a login, preservando a dónde quería ir
    nxt = request.full_path
    if nxt.endswith("?"):
        nxt = nxt[:-1]
    return redirect(url_for("login", next=nxt))


DEMO_MODULE_META = {
    "cotizaciones": {"label": "Cotizaciones y clientes", "icon": "💰", "endpoint": "list_cotizaciones", "group": "Comercial", "description": "Cotiza, administra clientes y da seguimiento comercial."},
    "proyectos": {"label": "Proyectos", "icon": "📁", "endpoint": "proyectos", "group": "General", "description": "Concentra cotizaciones y avances por proyecto."},
    "crm": {"label": "Leads y prospectos", "icon": "🤝", "endpoint": "prospectos", "group": "Comercial", "description": "Organiza oportunidades, obras y seguimientos."},
    "compras": {"label": "Compras y proveedores", "icon": "🧾", "endpoint": "ordenes_compra_index", "group": "Operación", "description": "Controla órdenes de compra y proveedores."},
    "inventario": {"label": "Inventario", "icon": "📦", "endpoint": "inventario_index", "group": "Operación", "description": "Consulta existencias, movimientos y kardex."},
    "precios_unitarios": {"label": "Precios unitarios", "icon": "🧮", "endpoint": "pu.obras_index", "group": "Operación", "description": "Integra análisis de precios y presupuestos de obra."},
    "fondos": {"label": "Fondos", "icon": "💵", "endpoint": "solicitudes_recursos_index", "group": "Finanzas", "description": "Pide dinero, sigue la autorización y comprueba gastos."},
    "finanzas": {"label": "Panel financiero", "icon": "🏦", "endpoint": "finanzas_index", "group": "Finanzas", "description": "Visualiza movimientos y estado financiero."},
    "facturacion": {"label": "Facturación", "icon": "🧾", "endpoint": "facturacion.index", "group": "Finanzas", "description": "Administra facturas y configuración fiscal."},
    "contabilidad": {"label": "Contabilidad", "icon": "📒", "endpoint": "contabilidad.index", "group": "Contabilidad", "description": "Controla saldos, abonos, expedientes, personal y activos."},
    "gastos": {"label": "Gastos y viáticos", "icon": "💸", "endpoint": "gastos_viaticos_index", "group": "Finanzas", "description": "Registra comprobantes, viáticos y revisiones."},
    "reportes": {"label": "Reportes semanales", "icon": "🗓️", "endpoint": "reportes_diarios_index", "group": "Gestión", "description": "Documenta actividades y avance semanal."},
    "rrhh": {"label": "Recursos Humanos", "icon": "👥", "endpoint": "rrhh_index", "group": "Gestión", "description": "Gestiona solicitudes y justificantes del personal."},
    "soporte": {"label": "Soporte", "icon": "🎫", "endpoint": "soporte_tickets", "group": "Gestión", "description": "Registra y consulta solicitudes de soporte."},
}
DEMO_MODULE_CATALOG = {key: value["label"] for key, value in DEMO_MODULE_META.items()}


def _demo_for_user(usuario=None) -> DemoEnvironment | None:
    usuario = usuario or current_user
    user_id = getattr(usuario, "id", None)
    if not user_id:
        return None
    return DemoEnvironment.query.filter(
        DemoEnvironment.usuario_id == user_id,
        DemoEnvironment.estado != "CONVERTIDA",
    ).first()


def _demo_modules(demo: DemoEnvironment | None) -> set[str]:
    if not demo:
        return set()
    try:
        return {str(value) for value in json.loads(demo.modulos or "[]")}
    except (TypeError, ValueError):
        return set()


def _demo_module_order(demo: DemoEnvironment | None) -> list[str]:
    if not demo:
        return []
    try:
        values = json.loads(demo.modulos or "[]")
    except (TypeError, ValueError):
        values = []
    result = []
    for value in values:
        key = str(value)
        if key in DEMO_MODULE_META and key not in result:
            result.append(key)
    return result


def _demo_module_items(demo: DemoEnvironment | None) -> list[dict]:
    return [dict(key=key, **DEMO_MODULE_META[key]) for key in _demo_module_order(demo)]


def _demo_logo_src(demo: DemoEnvironment | None) -> str | None:
    if not demo or not demo.logo_data or not demo.logo_mime:
        return None
    return f"data:{demo.logo_mime};base64,{demo.logo_data}"


def _read_demo_logo(uploaded) -> tuple[str, str] | None:
    if not uploaded or not (uploaded.filename or "").strip():
        return None
    extension = Path(secure_filename(uploaded.filename)).suffix.lower()
    mime_by_extension = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".webp": "image/webp"}
    if extension not in mime_by_extension:
        raise ValueError("El logo de la demo debe ser PNG, JPG o WEBP.")
    content = uploaded.read(2 * 1024 * 1024 + 1)
    if not content:
        raise ValueError("El archivo del logo está vacío.")
    if len(content) > 2 * 1024 * 1024:
        raise ValueError("El logo de la demo no debe pesar más de 2 MB.")
    return base64.b64encode(content).decode("ascii"), mime_by_extension[extension]


def is_demo_user() -> bool:
    try:
        return bool(getattr(current_user, "is_authenticated", False) and _demo_for_user())
    except Exception:
        return False


def _demo_module_for_path(path: str) -> str | None:
    path = (path or "").lower()
    for prefix, module in (
        ("/api/dashboard", "cotizaciones"),
        ("/api/cotizaciones", "cotizaciones"),
        ("/api/clientes", "cotizaciones"),
        ("/cotiz", "cotizaciones"),
        ("/clientes", "cotizaciones"),
        ("/catalog", "cotizaciones"),
        ("/proyectos", "proyectos"),
        ("/prospectos", "crm"),
        ("/registro-obras", "crm"),
        ("/ordenes-compra", "compras"),
        ("/proveedor", "compras"),
        ("/altas", "compras"),
        ("/inventario", "inventario"),
        ("/pu", "precios_unitarios"),
        ("/gastos", "gastos"),
        ("/comprobar-gastos-fondos", "gastos"),
        ("/solicitudes-recursos", "fondos"),
        ("/estado-cuenta-recursos", "fondos"),
        ("/finanzas", "finanzas"),
        ("/facturacion", "facturacion"),
        ("/contabilidad", "contabilidad"),
        ("/reportes-semanales", "reportes"),
        ("/reportes-diarios", "reportes"),
        ("/recursos-humanos", "rrhh"),
        ("/soporte", "soporte"),
    ):
        if path.startswith(prefix):
            return module
    return None


@app.before_request
def _enforce_demo_access():
    if not getattr(current_user, "is_authenticated", False):
        return
    demo = _demo_for_user()
    if not demo:
        return
    if request.path.startswith("/admin/"):
        flash("Las herramientas administrativas no están disponibles en la demostración.", "warning")
        return redirect(url_for("demo_inicio"))
    now = now_cdmx_naive()
    if demo.estado != "ACTIVA" or demo.fecha_vencimiento < now:
        if demo.estado == "ACTIVA":
            demo.estado = "VENCIDA"
            db.session.commit()
        logout_user()
        flash("El acceso de demostración terminó. Contacta a MAR para ampliarlo.", "warning")
        return redirect(url_for("login"))
    if not demo.onboarding_completed and request.endpoint not in {"demo_onboarding", "download_demo_app", "logout", "static"}:
        return redirect(url_for("demo_onboarding"))
    if not demo.ultimo_acceso or (now - demo.ultimo_acceso) > timedelta(minutes=15):
        demo.ultimo_acceso = now
        db.session.commit()
    required_module = _demo_module_for_path(request.path)
    if required_module and required_module not in _demo_modules(demo):
        flash("Este módulo no está habilitado en la demostración.", "warning")
        return redirect(url_for("index"))


@app.context_processor
def inject_demo_context():
    try:
        demo = _demo_for_user() if getattr(current_user, "is_authenticated", False) else None
        return {
            "active_demo": demo,
            "is_demo_account": bool(demo),
            "demo_modules": _demo_modules(demo),
            "demo_module_items": _demo_module_items(demo),
            "demo_logo_src": _demo_logo_src(demo),
        }
    except Exception:
        return {"active_demo": None, "is_demo_account": False, "demo_modules": set(), "demo_module_items": [], "demo_logo_src": None}

# ---------------------------------------------------------
# Bitácora de actividad (Audit Log)
# ---------------------------------------------------------
def _safe_join_keys(keys, limit=60):
    try:
        if not keys:
            return None
        out = []
        for k in list(keys)[:limit]:
            # evitamos guardar cosas sensibles por nombre
            lk = str(k).lower()
            if any(x in lk for x in ["pass", "password", "clave", "token", "secret"]):
                out.append(f"{k}=<hidden>")
            else:
                out.append(str(k))
        s = ", ".join(out)
        return s[:780]
    except Exception:
        return None

def _get_client_ip():
    # Render / proxies: X-Forwarded-For suele venir
    xf = request.headers.get("X-Forwarded-For", "")
    if xf:
        return xf.split(",")[0].strip()[:60]
    return (request.remote_addr or "")[:60]


AUDIT_SENSITIVE_KEYS = {
    "password", "pass", "passwd", "clave", "contrasena", "contraseña",
    "token", "secret", "authorization", "cookie", "csrf", "api_key",
}
AUDIT_DETAIL_KEYS = {
    "action", "accion", "estado", "estatus", "prioridad", "categoria", "tipo",
    "responsable", "asignado_a", "folio", "proyecto", "cliente_id", "cotizacion_id",
    "ticket_id", "solicitud_id", "prospecto_id", "gasto_id", "producto_id", "usuario_id",
    "metodo", "vista", "bandeja", "page", "per", "q", "resultado", "motivo",
}


def _audit_is_sensitive_key(key: object) -> bool:
    normalized = str(key or "").strip().lower()
    return any(marker in normalized for marker in AUDIT_SENSITIVE_KEYS)


def _audit_safe_value(value: object, limit: int = 160) -> str:
    clean = re.sub(r"[\x00-\x1f\x7f]+", " ", str(value or "")).strip()
    return clean[:limit]


def _audit_safe_query_string() -> str | None:
    parts = []
    try:
        for key, values in request.args.lists():
            if _audit_is_sensitive_key(key):
                parts.append(f"{key}=<hidden>")
                continue
            for value in values[:5]:
                parts.append(f"{key}={_audit_safe_value(value)}")
    except Exception:
        return None
    return "&".join(parts)[:780] or None


def _audit_safe_details(payload: object = None) -> str | None:
    details: dict[str, object] = {}
    try:
        for key, value in (request.view_args or {}).items():
            if not _audit_is_sensitive_key(key):
                details[str(key)] = _audit_safe_value(value)

        sources = [request.args, request.form]
        if isinstance(payload, dict):
            sources.append(payload)
        for source in sources:
            for key in source.keys():
                normalized = str(key).strip().lower().removesuffix("[]")
                if normalized not in AUDIT_DETAIL_KEYS or _audit_is_sensitive_key(key):
                    continue
                values = source.getlist(key) if hasattr(source, "getlist") else [source.get(key)]
                clean_values = [_audit_safe_value(value) for value in values[:5] if value not in (None, "")]
                if clean_values:
                    details[str(key)] = clean_values if len(clean_values) > 1 else clean_values[0]

        uploads = []
        for key, files in request.files.lists():
            for uploaded in files[:5]:
                filename = _audit_safe_value(getattr(uploaded, "filename", ""), 120)
                if filename:
                    uploads.append({"campo": str(key)[:60], "archivo": filename})
        if uploads:
            details["archivos"] = uploads[:10]
    except Exception:
        pass
    return json.dumps(details, ensure_ascii=False, separators=(",", ":"))[:3000] if details else None


def _audit_parse_user_agent(
    ua: str,
    *,
    platform_hint: str = "",
    mobile_hint: str = "",
    reported_name: str = "",
) -> dict[str, str]:
    ua = (ua or "")[:300]
    platform_hint = (platform_hint or "").strip('" ')[:80]
    browser = "Navegador desconocido"
    browser_patterns = (
        ("Microsoft Edge", r"Edg(?:A|iOS)?/([\d.]+)"),
        ("Opera", r"(?:OPR|Opera)/([\d.]+)"),
        ("Google Chrome", r"(?:Chrome|CriOS)/([\d.]+)"),
        ("Mozilla Firefox", r"(?:Firefox|FxiOS)/([\d.]+)"),
        ("Safari", r"Version/([\d.]+).*Safari/"),
    )
    for name, pattern in browser_patterns:
        match = re.search(pattern, ua, flags=re.IGNORECASE)
        if match:
            browser = f"{name} {match.group(1)}"
            break

    os_name = platform_hint or "Sistema desconocido"
    if re.search(r"Windows NT 10\.0", ua, re.IGNORECASE):
        os_name = "Windows 10/11"
    elif re.search(r"Windows NT 6\.3", ua, re.IGNORECASE):
        os_name = "Windows 8.1"
    elif re.search(r"Windows NT 6\.1", ua, re.IGNORECASE):
        os_name = "Windows 7"
    elif (match := re.search(r"Android\s+([\d.]+)", ua, re.IGNORECASE)):
        os_name = f"Android {match.group(1)}"
    elif (match := re.search(r"(?:iPhone OS|CPU OS)\s+([\d_]+)", ua, re.IGNORECASE)):
        os_name = f"iOS {match.group(1).replace('_', '.')}"
    elif (match := re.search(r"Mac OS X\s+([\d_]+)", ua, re.IGNORECASE)):
        os_name = f"macOS {match.group(1).replace('_', '.')}"
    elif "CrOS" in ua:
        os_name = "ChromeOS"
    elif "Linux" in ua:
        os_name = "Linux"

    if mobile_hint == "?1" or re.search(r"Mobile|iPhone|Android.*Mobile", ua, re.IGNORECASE):
        device_type = "Teléfono"
    elif re.search(r"iPad|Tablet|Android", ua, re.IGNORECASE):
        device_type = "Tableta"
    else:
        device_type = "Computadora"

    reported_name = (reported_name or "").strip()[:120]
    device = f"{reported_name} · {device_type}" if reported_name else device_type
    return {
        "user_agent": ua,
        "browser": browser,
        "os": os_name,
        "device": device,
    }


def _audit_client_context() -> dict[str, str]:
    return _audit_parse_user_agent(
        request.headers.get("User-Agent") or "",
        platform_hint=request.headers.get("Sec-CH-UA-Platform") or "",
        mobile_hint=request.headers.get("Sec-CH-UA-Mobile") or "",
        reported_name=(
            request.headers.get("X-Device-Name")
            or request.headers.get("X-Computer-Name")
            or ""
        ),
    )


def _audit_module() -> str:
    source = f"{request.endpoint or ''} {request.path or ''}".lower()
    rules = (
        (("bitacora",), "Bitácora"),
        (("soporte", "ticket"), "Soporte"),
        (("cotizacion",), "Cotizaciones"),
        (("cliente",), "Clientes"),
        (("prospect",), "Prospectos"),
        (("inventario",), "Inventario"),
        (("orden_compra", "compras"), "Compras"),
        (("gasto", "viatico"), "Gastos"),
        (("solicitud_recurso", "fondos"), "Fondos"),
        (("finanz",), "Finanzas"),
        (("factur",), "Facturación"),
        (("contabil",), "Contabilidad"),
        (("reporte",), "Reportes"),
        (("rrhh", "recursos-humanos"), "Recursos Humanos"),
        (("usuario", "permis"), "Usuarios y permisos"),
        (("demo", "preventa"), "Demos"),
        (("pu_", "/pu/"), "Precios unitarios"),
        (("catalog",), "Catálogos"),
        (("login", "logout"), "Seguridad"),
        (("dashboard",), "Dashboard"),
    )
    for markers, label in rules:
        if any(marker in source for marker in markers):
            return label
    return "Sistema"


def _audit_resource_label() -> str:
    source = f"{request.endpoint or ''} {request.path or ''}".lower()
    resource_rules = (
        (("soporte", "ticket"), "el ticket"),
        (("cotizacion",), "la cotización"),
        (("cliente",), "el cliente"),
        (("prospect",), "el prospecto"),
        (("inventario", "producto"), "el artículo de inventario"),
        (("orden_compra",), "la orden de compra"),
        (("gasto",), "el gasto"),
        (("solicitud_recurso",), "la solicitud de recursos"),
        (("reporte",), "el reporte"),
        (("rrhh", "recursos-humanos"), "el expediente de Recursos Humanos"),
        (("usuario",), "el usuario"),
        (("demo", "preventa"), "la demostración"),
        (("bitacora",), "la bitácora"),
        (("login",), "su sesión"),
    )
    label = "el sistema"
    for markers, candidate in resource_rules:
        if any(marker in source for marker in markers):
            label = candidate
            break
    view_args = request.view_args or {}
    object_id = next((value for key, value in view_args.items() if key == "id" or key.endswith("_id")), None)
    return f"{label} #{object_id}" if object_id is not None else label



# ---------------------------------------------------------
# Audit retention / cleanup (keep DB from growing forever)
# ---------------------------------------------------------
AUDIT_LOG_RETENTION_DAYS = int(os.getenv("AUDIT_LOG_RETENTION_DAYS", "365"))
AUDIT_CLEANUP_EVERY_HOURS = int(os.getenv("AUDIT_CLEANUP_EVERY_HOURS", "24"))

def _audit_cleanup_stamp_path() -> str:
    try:
        os.makedirs(app.instance_path, exist_ok=True)
    except Exception:
        pass
    return os.path.join(app.instance_path, "audit_cleanup_stamp.txt")

def _should_run_audit_cleanup(now: datetime) -> bool:
    # Run cleanup at most once per AUDIT_CLEANUP_EVERY_HOURS (best-effort).
    try:
        stamp_path = _audit_cleanup_stamp_path()
        if not os.path.exists(stamp_path):
            return True
        raw = Path(stamp_path).read_text(encoding="utf-8", errors="ignore").strip()
        if not raw:
            return True
        try:
            last = datetime.fromisoformat(raw)
        except Exception:
            return True
        delta = now - last
        return delta.total_seconds() >= AUDIT_CLEANUP_EVERY_HOURS * 3600
    except Exception:
        # If anything weird, skip (never break requests)
        return False

def _mark_audit_cleanup(now: datetime) -> None:
    try:
        Path(_audit_cleanup_stamp_path()).write_text(now.isoformat(), encoding="utf-8")
    except Exception:
        pass

def cleanup_audit_logs(retention_days: int | None = None) -> int:
    # Delete ActivityLog rows older than retention_days. Returns deleted count (best-effort).
    try:
        days = int(retention_days if retention_days is not None else AUDIT_LOG_RETENTION_DAYS)
        cutoff = now_cdmx_naive() - timedelta(days=days)
        deleted = ActivityLog.query.filter(ActivityLog.fecha < cutoff).delete(synchronize_session=False)
        db.session.commit()
        return int(deleted or 0)
    except Exception:
        try:
            db.session.rollback()
        except Exception:
            pass
        return 0

def maybe_cleanup_audit_logs() -> None:
    # Best-effort periodic cleanup.
    try:
        now = now_cdmx_naive()
        if _should_run_audit_cleanup(now):
            cleanup_audit_logs()
            _mark_audit_cleanup(now)
    except Exception:
        pass
def _describe_action(status_code: int = 200):
    """Produce una frase de auditoría comprensible sin guardar secretos."""
    try:
        endpoint = (request.endpoint or "").strip().lower()
        method = request.method.upper()
        resource = _audit_resource_label()
        json_payload = request.get_json(silent=True)
        requested_action = (
            request.form.get("action")
            or request.form.get("accion")
            or (json_payload.get("action") if isinstance(json_payload, dict) else "")
            or (json_payload.get("accion") if isinstance(json_payload, dict) else "")
            or ""
        ).strip().lower()
        action_source = f"{endpoint} {requested_action}"

        if endpoint == "login" and method == "POST":
            username = _audit_safe_value(
                request.form.get("nombre")
                or request.form.get("username")
                or request.form.get("usuario")
                or request.form.get("user")
                or "usuario desconocido",
                60,
            )
            if getattr(current_user, "is_authenticated", False):
                return f"inició sesión como {username}"
            return f"intentó iniciar sesión como {username} sin éxito"
        if endpoint == "logout":
            return "cerró su sesión"
        if status_code >= 400:
            return f"intentó acceder a {resource}; el servidor respondió {status_code}"
        if method == "GET":
            if any(token in action_source for token in ("export", "download", "descargar", "pdf", "xlsx", "adjunto")):
                return f"descargó o exportó {resource}"
            return f"consultó {resource}"

        if method == "DELETE" or any(token in action_source for token in ("eliminar", "delete", "borrar")):
            return f"eliminó {resource}"
        if any(token in action_source for token in ("enviar", "send", "email", "notificar")):
            return f"envió una notificación desde {resource}"
        if any(token in action_source for token in ("comment", "coment", "seguimiento")):
            return f"registró seguimiento en {resource}"
        if any(token in action_source for token in ("crear", "nuevo", "create", "registrar", "alta")):
            return f"creó {resource}"
        if any(token in action_source for token in ("actualizar", "editar", "update", "revisar", "aprobar", "rechazar", "estado")):
            return f"actualizó {resource}"
        if method in {"POST", "PUT", "PATCH"}:
            return f"guardó cambios en {resource}"
        return f"realizó una acción en {resource}"
    except Exception:
        return f"realizó {request.method} en {request.path}"

@app.before_request
def _audit_before_request():
    try:
        # Ignorar estáticos y healthchecks
        if request.path.startswith("/static/") or request.path == "/favicon.ico":
            g._skip_audit = True
            return
        g._skip_audit = False

        g._audit_started_at = now_cdmx_naive()
        g._audit_request_id = (request.headers.get("X-Request-ID") or secrets.token_hex(8))[:40]

        actor = {"usuario": "ANON", "usuario_id": None, "rol": None, "email": None}
        try:
            if current_user and getattr(current_user, "is_authenticated", False):
                actor = {
                    "usuario": (_usuario_nombre_representante(current_user) or "ANON")[:60],
                    "usuario_id": getattr(current_user, "id", None),
                    "rol": getattr(current_user, "rol", None),
                    "email": (getattr(current_user, "correo", None) or "")[:160] or None,
                }
        except Exception:
            pass
        g._audit_actor = actor

        # Captura nombres de campos y un subconjunto seguro de valores útiles.
        form_keys = None
        json_keys = None
        json_payload = None
        if request.method in ("POST", "PUT", "PATCH", "DELETE"):
            if request.form:
                form_keys = _safe_join_keys(request.form.keys())
            json_payload = request.get_json(silent=True)
            if isinstance(json_payload, dict):
                json_keys = _safe_join_keys(json_payload.keys())

        g._audit_payload = {
            "form_keys": form_keys,
            "json_keys": json_keys,
            "query_string": _audit_safe_query_string(),
            "detalles": _audit_safe_details(json_payload),
        }
    except Exception:
        # no rompemos request por falla de bitácora
        g._skip_audit = True

@app.after_request
def _audit_after_request(response):
    try:
        if getattr(g, "_skip_audit", False):
            return response

        actor = getattr(g, "_audit_actor", None) or {
            "usuario": "ANON", "usuario_id": None, "rol": None, "email": None,
        }
        # En el login el usuario se autentica durante la petición; capturamos el resultado real.
        if actor["usuario"] == "ANON":
            try:
                if current_user and getattr(current_user, "is_authenticated", False):
                    actor = {
                        "usuario": (_usuario_nombre_representante(current_user) or "ANON")[:60],
                        "usuario_id": getattr(current_user, "id", None),
                        "rol": getattr(current_user, "rol", None),
                        "email": (getattr(current_user, "correo", None) or "")[:160] or None,
                    }
            except Exception:
                pass

        status_code = int(getattr(response, "status_code", 0) or 0)
        accion = getattr(g, "_audit_action", None) or _describe_action(status_code)
        client = _audit_client_context()
        device_id = (request.cookies.get("mar_device_id") or secrets.token_hex(8))[:40]
        started_at = getattr(g, "_audit_started_at", None)
        duration_ms = None
        if started_at:
            duration_ms = max(0, int((now_cdmx_naive() - started_at).total_seconds() * 1000))
        response_bytes = response.calculate_content_length()

        log = ActivityLog(
            fecha=now_cdmx_naive(),
            usuario_id=actor["usuario_id"],
            usuario=actor["usuario"],
            rol=actor["rol"],
            usuario_email=actor["email"],
            metodo=request.method,
            ruta=(request.path or "")[:300],
            endpoint=(request.endpoint or "")[:120] if request.endpoint else None,
            status_code=status_code,
            ip=_get_client_ip(),
            user_agent=client["user_agent"] or None,
            forwarded_for=(request.headers.get("X-Forwarded-For", "")[:300] or None),
            navegador=client["browser"],
            sistema_operativo=client["os"],
            dispositivo=client["device"],
            device_id=device_id,
            idioma=(request.headers.get("Accept-Language", "")[:80] or None),
            referer=(request.headers.get("Referer", "")[:500] or None),
            host=(request.host or "")[:180] or None,
            scheme=(request.scheme or "")[:12] or None,
            query_string=(g._audit_payload.get("query_string") if hasattr(g, "_audit_payload") else None),
            form_keys=(g._audit_payload.get("form_keys") if hasattr(g, "_audit_payload") else None),
            json_keys=(g._audit_payload.get("json_keys") if hasattr(g, "_audit_payload") else None),
            detalles=(g._audit_payload.get("detalles") if hasattr(g, "_audit_payload") else None),
            modulo=_audit_module(),
            request_id=getattr(g, "_audit_request_id", None),
            duracion_ms=duration_ms,
            response_bytes=int(response_bytes) if response_bytes is not None else None,
            accion=accion[:500],
        )
        db.session.add(log)
        db.session.commit()
        response.headers.setdefault("X-Request-ID", getattr(g, "_audit_request_id", ""))
        if not request.cookies.get("mar_device_id"):
            response.set_cookie(
                "mar_device_id",
                device_id,
                max_age=60 * 60 * 24 * 365 * 2,
                secure=request.is_secure,
                httponly=True,
                samesite="Lax",
            )
    except Exception:
        try:
            db.session.rollback()
        except Exception:
            pass
    return response

# ---------------------------------------------------------
# Meta WhatsApp Cloud API init (Render)
# ---------------------------------------------------------
def init_meta_whatsapp():
    if META_WHATSAPP_ACCESS_TOKEN and META_WHATSAPP_PHONE_NUMBER_ID and META_WHATSAPP_TEMPLATE_NAME:
        print("[Meta WhatsApp] Cloud API configurada.")
        print(f"[Meta WhatsApp] Phone Number ID: {META_WHATSAPP_PHONE_NUMBER_ID}")
        print(f"[Meta WhatsApp] Plantilla: {META_WHATSAPP_TEMPLATE_NAME} ({META_WHATSAPP_TEMPLATE_LANGUAGE})")
    else:
        print("[Meta WhatsApp] Configuración incompleta. WhatsApp deshabilitado.")
    if (
        TWILIO_ACCOUNT_SID
        and TWILIO_AUTH_TOKEN
        and (TWILIO_SMS_FROM or TWILIO_MESSAGING_SERVICE_SID)
    ):
        print("[SMS] Respaldo Twilio configurado.")
    else:
        print("[SMS] Respaldo Twilio no configurado.")

with app.app_context():
    init_meta_whatsapp()

# ---------------------------------------------------------
# Migraciones mínimas (SQLite)
# ---------------------------------------------------------
def _table_columns(table_name: str) -> set[str]:
    rows = db.session.execute(text(f"PRAGMA table_info('{table_name}')")).mappings().all()
    return {r["name"] for r in rows}

def ensure_schema():
    """Crea tablas si no existen y agrega/normaliza columnas clave."""
    print("🔍 Verificando estructura de la base de datos...")
    db.create_all()

    # --- PORTAL DE FACTURAS: expediente fiscal y bancario del proveedor ---
    try:
        provider_columns = _table_columns("portal_proveedor_usuario")
        provider_document_columns = {
            "csf_path": "VARCHAR(420)",
            "csf_nombre_original": "VARCHAR(260)",
            "csf_tamano": "INTEGER NOT NULL DEFAULT 0",
            "caratula_bancaria_path": "VARCHAR(420)",
            "caratula_bancaria_nombre_original": "VARCHAR(260)",
            "caratula_bancaria_tamano": "INTEGER NOT NULL DEFAULT 0",
        }
        for column_name, column_type in provider_document_columns.items():
            if column_name not in provider_columns:
                db.session.execute(text(
                    f"ALTER TABLE portal_proveedor_usuario ADD COLUMN {column_name} {column_type}"
                ))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(portal_proveedor_usuario.documentos):", e)

    # --- TICKETS: flujo unico de tres estados ---
    try:
        db.session.execute(text("""
            UPDATE ticket_soporte
            SET estado = CASE
                WHEN UPPER(TRIM(COALESCE(estado, ''))) = 'CERRADO' THEN 'CERRADO'
                WHEN UPPER(TRIM(COALESCE(estado, ''))) IN ('RESUELTO', 'ESPERANDO RESPUESTA') THEN 'RESUELTO'
                ELSE 'EN REVISION'
            END
        """))
        db.session.execute(text("""
            UPDATE ticket_soporte
            SET cerrado_en = NULL
            WHERE estado <> 'CERRADO'
        """))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(ticket_soporte.estados):", e)

    # --- TICKETS: retiro unico de registros usados como prueba ---
    try:
        migration_key = "cleanup_ticket_tests_20260917"
        db.session.execute(text("""
            CREATE TABLE IF NOT EXISTS app_data_migration (
                clave VARCHAR(120) PRIMARY KEY,
                ejecutado_en TIMESTAMP NOT NULL
            )
        """))
        cleanup_done = db.session.execute(
            text("SELECT 1 FROM app_data_migration WHERE clave = :clave"),
            {"clave": migration_key},
        ).first()

        if not cleanup_done:
            test_values = (
                "prueba",
                "pruebas",
                "test",
                "testing",
                "demo",
                "ticket de prueba",
                "ticket prueba",
                "prueba de ticket",
                "test ticket",
            )
            asunto_normalizado = db.func.lower(db.func.trim(db.func.coalesce(TicketSoporte.asunto, "")))
            solicitante_normalizado = db.func.lower(db.func.trim(db.func.coalesce(TicketSoporte.solicitante, "")))
            descripcion_normalizada = db.func.lower(db.func.trim(db.func.coalesce(TicketSoporte.descripcion, "")))
            test_tickets = TicketSoporte.query.filter(or_(
                asunto_normalizado.in_(test_values),
                asunto_normalizado.like("prueba %"),
                asunto_normalizado.like("test %"),
                solicitante_normalizado.in_(test_values),
                descripcion_normalizada.in_(test_values),
            )).all()

            uploads_root = (Path(app.static_folder or "static") / "uploads" / "tickets").resolve()
            for ticket in test_tickets:
                ticket_dir = (uploads_root / str(ticket.id)).resolve()
                if ticket_dir.parent == uploads_root and ticket_dir.is_dir():
                    shutil.rmtree(ticket_dir)
                db.session.delete(ticket)

            db.session.execute(
                text("INSERT INTO app_data_migration (clave, ejecutado_en) VALUES (:clave, :ejecutado_en)"),
                {"clave": migration_key, "ejecutado_en": now_cdmx_naive()},
            )
            db.session.commit()
            print(f"✅ Tickets de prueba eliminados: {len(test_tickets)}")
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(ticket_soporte.pruebas):", e)

    # --- BITÁCORA: contexto útil de usuario, equipo y petición ---
    try:
        audit_columns = _table_columns("activity_log")
        audit_column_definitions = {
            "usuario_email": "VARCHAR(160)",
            "forwarded_for": "VARCHAR(300)",
            "navegador": "VARCHAR(100)",
            "sistema_operativo": "VARCHAR(100)",
            "dispositivo": "VARCHAR(180)",
            "device_id": "VARCHAR(40)",
            "idioma": "VARCHAR(80)",
            "referer": "VARCHAR(500)",
            "host": "VARCHAR(180)",
            "scheme": "VARCHAR(12)",
            "detalles": "TEXT",
            "modulo": "VARCHAR(80)",
            "request_id": "VARCHAR(40)",
            "duracion_ms": "INTEGER",
            "response_bytes": "INTEGER",
        }
        for column_name, column_type in audit_column_definitions.items():
            if column_name not in audit_columns:
                db.session.execute(text(
                    f"ALTER TABLE activity_log ADD COLUMN {column_name} {column_type}"
                ))
        db.session.execute(text("""
            UPDATE activity_log
            SET modulo = CASE
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%bitacora%' THEN 'Bitácora'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%soporte%'
                  OR LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%ticket%' THEN 'Soporte'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%cotizacion%' THEN 'Cotizaciones'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%cliente%' THEN 'Clientes'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%prospect%' THEN 'Prospectos'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%inventario%' THEN 'Inventario'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%gasto%' THEN 'Gastos'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%finanz%' THEN 'Finanzas'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%factur%' THEN 'Facturación'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%contabil%' THEN 'Contabilidad'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%reporte%' THEN 'Reportes'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%usuario%'
                  OR LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%permis%' THEN 'Usuarios y permisos'
                WHEN LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%login%'
                  OR LOWER(COALESCE(endpoint, '') || ' ' || COALESCE(ruta, '')) LIKE '%logout%' THEN 'Seguridad'
                ELSE 'Sistema'
            END
            WHERE modulo IS NULL OR TRIM(modulo) = ''
        """))
        db.session.execute(text("CREATE INDEX IF NOT EXISTS ix_activity_log_fecha ON activity_log (fecha)"))
        db.session.execute(text("CREATE INDEX IF NOT EXISTS ix_activity_log_device_id ON activity_log (device_id)"))
        db.session.execute(text("CREATE INDEX IF NOT EXISTS ix_activity_log_modulo ON activity_log (modulo)"))
        db.session.execute(text("CREATE INDEX IF NOT EXISTS ix_activity_log_request_id ON activity_log (request_id)"))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(activity_log.contexto):", e)

    # --- REPORTE SEMANAL: periodo elegido por el colaborador ---
    try:
        cols_reporte = _table_columns("reporte_diario")
        if "fecha_fin" not in cols_reporte:
            db.session.execute(text("ALTER TABLE reporte_diario ADD COLUMN fecha_fin TIMESTAMP NULL"))
        db.session.execute(text("CREATE INDEX IF NOT EXISTS ix_reporte_diario_fecha_fin ON reporte_diario (fecha_fin)"))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(reporte_diario.fecha_fin):", e)

    # --- DEMO_ENVIRONMENT: identidad visual propia por prospecto ---
    try:
        cols_demo = _table_columns("demo_environment")
        if "logo_data" not in cols_demo:
            db.session.execute(text("ALTER TABLE demo_environment ADD COLUMN logo_data TEXT"))
        if "logo_mime" not in cols_demo:
            db.session.execute(text("ALTER TABLE demo_environment ADD COLUMN logo_mime VARCHAR(60)"))
        if "notification_emails" not in cols_demo:
            db.session.execute(text("ALTER TABLE demo_environment ADD COLUMN notification_emails TEXT"))
        if "whatsapp_numbers" not in cols_demo:
            db.session.execute(text("ALTER TABLE demo_environment ADD COLUMN whatsapp_numbers TEXT"))
        if "onboarding_completed" not in cols_demo:
            db.session.execute(text("ALTER TABLE demo_environment ADD COLUMN onboarding_completed BOOLEAN NOT NULL DEFAULT 0"))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(demo_environment.logo):", e)

    # --- DEMO_INVITATION: empresa destinataria de cada enlace de Preventa ---
    try:
        cols_invitation = _table_columns("demo_invitation")
        if "empresa" not in cols_invitation:
            db.session.execute(text("ALTER TABLE demo_invitation ADD COLUMN empresa VARCHAR(180)"))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(demo_invitation.empresa):", e)

    # --- CLIENTE.responsable ---
    try:
        cols_cli = _table_columns("cliente")
        if "responsable" not in cols_cli:
            db.session.execute(text("ALTER TABLE cliente ADD COLUMN responsable VARCHAR(120)"))
            db.session.commit()
            print("✅ Campo 'responsable' agregado en 'cliente'.")
    except Exception as e:
        print("⚠️ ensure_schema(cliente.responsable):", e)

    # --- CLIENTE.sistema (si existía en tu proyecto) ---
    try:
        cols_cli = _table_columns("cliente")
        if "sistema" not in cols_cli:
            db.session.execute(text("ALTER TABLE cliente ADD COLUMN sistema VARCHAR(120)"))
            db.session.commit()
            print("✅ Campo 'sistema' agregado en 'cliente'.")
    except Exception as e:
        print("⚠️ ensure_schema(cliente.sistema):", e)

    # --- USUARIO.nombre_visible ---
    try:
        cols_user = _table_columns("usuario")
        if "nombre_visible" not in cols_user:
            db.session.execute(text("ALTER TABLE usuario ADD COLUMN nombre_visible VARCHAR(120)"))
            db.session.execute(text("UPDATE usuario SET nombre_visible = nombre WHERE nombre_visible IS NULL OR TRIM(nombre_visible) = ''"))
            db.session.commit()
            print("✅ Campo 'nombre_visible' agregado en 'usuario'.")
    except Exception as e:
        print("⚠️ ensure_schema(usuario.nombre_visible):", e)

    # --- USUARIO.permisos ---
    try:
        cols_user = _table_columns("usuario")
        if "permisos" not in cols_user:
            db.session.execute(text("ALTER TABLE usuario ADD COLUMN permisos TEXT NOT NULL DEFAULT '[]'"))
            # Conserva los accesos especiales existentes al activar el nuevo módulo.
            db.session.execute(text("""
                UPDATE usuario
                SET permisos = :miguel_permisos
                WHERE LOWER(COALESCE(correo, '')) = 'miguele@poliutech.com'
                   OR LOWER(COALESCE(nombre, '')) IN ('miguel', 'miguele')
                   OR LOWER(COALESCE(nombre, '')) LIKE 'miguel%'
                   OR LOWER(COALESCE(nombre_visible, '')) LIKE 'miguel%'
            """), {
                "miguel_permisos": json.dumps([
                    "gastos.ver_todos",
                    "gastos.panel_admin",
                    "fondos.estado_cuenta",
                ]),
            })
            db.session.execute(text("""
                UPDATE usuario
                SET permisos = :hansel_permisos
                WHERE LOWER(COALESCE(correo, '')) = 'hjaramillo@poliutech.com'
                   OR LOWER(COALESCE(nombre, '')) IN ('hansel', 'hjaramillo')
                   OR LOWER(COALESCE(nombre, '')) LIKE 'hansel%'
                   OR LOWER(COALESCE(nombre_visible, '')) LIKE 'hansel%'
            """), {
                "hansel_permisos": json.dumps([
                    "gastos.panel_admin",
                    "fondos.estado_cuenta",
                    "fondos.gestionar_solicitudes",
                    "reportes.ver_todos",
                    "reportes.evaluacion_departamental",
                ]),
            })
            db.session.commit()
            print("✅ Campo 'permisos' agregado en 'usuario'.")
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(usuario.permisos):", e)

    # --- COTIZACION.responsable ---
    try:
        cols_cot = _table_columns("cotizacion")
        if "responsable" not in cols_cot:
            if "representante" in cols_cot:
                db.session.execute(text("ALTER TABLE cotizacion ADD COLUMN responsable VARCHAR(120)"))
                try:
                    db.session.execute(text("UPDATE cotizacion SET responsable = representante WHERE responsable IS NULL"))
                except Exception:
                    pass
                db.session.commit()
                print("✅ Campo 'responsable' creado y poblado desde 'representante'.")
            else:
                db.session.execute(text("ALTER TABLE cotizacion ADD COLUMN responsable VARCHAR(120)"))
                db.session.commit()
                print("✅ Campo 'responsable' agregado en 'cotizacion'.")
        if "responsable_usuario_id" not in cols_cot:
            db.session.execute(text("ALTER TABLE cotizacion ADD COLUMN responsable_usuario_id INTEGER"))
            db.session.commit()
            print("✅ Campo 'responsable_usuario_id' agregado en 'cotizacion'.")
        for col, stmt in [
            ("asignado_en", "ALTER TABLE cotizacion ADD COLUMN asignado_en TIMESTAMP NULL"),
            ("asignado_por_id", "ALTER TABLE cotizacion ADD COLUMN asignado_por_id INTEGER"),
            ("proximo_seguimiento", "ALTER TABLE cotizacion ADD COLUMN proximo_seguimiento TIMESTAMP NULL"),
            ("ultimo_contacto", "ALTER TABLE cotizacion ADD COLUMN ultimo_contacto TIMESTAMP NULL"),
            ("prioridad", "ALTER TABLE cotizacion ADD COLUMN prioridad VARCHAR(20) DEFAULT 'MEDIA'"),
            ("instruccion_asignacion", "ALTER TABLE cotizacion ADD COLUMN instruccion_asignacion TEXT"),
            ("recordatorio_seguimiento_en", "ALTER TABLE cotizacion ADD COLUMN recordatorio_seguimiento_en TIMESTAMP NULL"),
        ]:
            if col not in cols_cot:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(cotizacion.responsable):", e)

    # --- Otros mínimos para estabilidad ---
    try:
        user_cols = _table_columns("usuario")
        if "correo" not in user_cols:
            db.session.execute(text("ALTER TABLE usuario ADD COLUMN correo VARCHAR(160)"))
            db.session.commit()
            print("✅ Campo 'correo' agregado en 'usuario'.")
        if "telefono" not in user_cols:
            db.session.execute(text("ALTER TABLE usuario ADD COLUMN telefono VARCHAR(20)"))
            db.session.commit()
            print("✅ Campo 'telefono' agregado en 'usuario'.")
    except Exception as e:
        print("⚠️ ensure_schema(usuario.correo):", e)

    # --- Otros mínimos para estabilidad ---
    try:
        cols = _table_columns("cotizacion")
        for col, stmt in [
            ("subtotal", "ALTER TABLE cotizacion ADD COLUMN subtotal FLOAT DEFAULT 0.0"),
            ("descuento_total", "ALTER TABLE cotizacion ADD COLUMN descuento_total FLOAT DEFAULT 0.0"),
            ("iva_porc", "ALTER TABLE cotizacion ADD COLUMN iva_porc FLOAT DEFAULT 16.0"),
            ("iva_monto", "ALTER TABLE cotizacion ADD COLUMN iva_monto FLOAT DEFAULT 0.0"),
            ("total", "ALTER TABLE cotizacion ADD COLUMN total FLOAT DEFAULT 0.0"),
            ("moneda", "ALTER TABLE cotizacion ADD COLUMN moneda VARCHAR(10) DEFAULT 'MXN'"),
            ("estatus_aprobacion", "ALTER TABLE cotizacion ADD COLUMN estatus_aprobacion VARCHAR(20) DEFAULT 'EN REVISIÓN'"),
            ("resultado", "ALTER TABLE cotizacion ADD COLUMN resultado VARCHAR(20)"),
            ("motivo_perdida", "ALTER TABLE cotizacion ADD COLUMN motivo_perdida TEXT"),
            ("especialidad", "ALTER TABLE cotizacion ADD COLUMN especialidad VARCHAR(160)"),
            ("especialidad_descripcion", "ALTER TABLE cotizacion ADD COLUMN especialidad_descripcion VARCHAR(500)"),
            ("notas", "ALTER TABLE cotizacion ADD COLUMN notas VARCHAR(3000)"),
            ("last_whatsapp_at", "ALTER TABLE cotizacion ADD COLUMN last_whatsapp_at TIMESTAMP NULL"),
            ("proyecto", "ALTER TABLE cotizacion ADD COLUMN proyecto VARCHAR(200)"),
            ("ciudad_trabajo", "ALTER TABLE cotizacion ADD COLUMN ciudad_trabajo VARCHAR(120)"),
            ("region", "ALTER TABLE cotizacion ADD COLUMN region VARCHAR(20) DEFAULT 'MÉXICO'"),
            ("eliminada_en", "ALTER TABLE cotizacion ADD COLUMN eliminada_en TIMESTAMP NULL"),
            ("eliminada_por", "ALTER TABLE cotizacion ADD COLUMN eliminada_por VARCHAR(120)"),
            ("eliminacion_definitiva_en", "ALTER TABLE cotizacion ADD COLUMN eliminacion_definitiva_en TIMESTAMP NULL"),
        ]:
            if col not in cols:
                try:
                    db.session.execute(text(stmt))
                except Exception:
                    pass
        db.session.commit()
        cols = _table_columns("cotizacion")
        if "region" in cols:
            db.session.execute(text("""
                UPDATE cotizacion
                SET region = CASE
                    WHEN UPPER(TRIM(COALESCE(region, ''))) IN ('USA', 'US', 'EEUU', 'EE UU', 'ESTADOS UNIDOS') THEN 'USA'
                    WHEN UPPER(TRIM(COALESCE(region, ''))) IN ('LATAM', 'LATAM 8', 'LATAM8', 'PANAMÁ', 'PANAMA', 'PA') THEN 'LATAM'
                    ELSE 'MÉXICO'
                END
            """))
            db.session.execute(text("CREATE INDEX IF NOT EXISTS ix_cotizacion_region ON cotizacion (region)"))
        if "estatus_aprobacion" in cols and "estatus" in cols:
            db.session.execute(text("""
                UPDATE cotizacion
                SET estatus_aprobacion = CASE
                    WHEN UPPER(COALESCE(estatus, '')) IN ('APROBADO', 'APROBADA', 'AUTORIZADO') THEN 'APROBADA'
                    WHEN UPPER(COALESCE(estatus, '')) IN ('RECHAZADO', 'RECHAZADA') THEN 'RECHAZADA'
                    WHEN UPPER(COALESCE(estatus, '')) IN ('EN REVISIÓN', 'EN REVISION') THEN 'EN REVISIÓN'
                    ELSE COALESCE(NULLIF(TRIM(estatus_aprobacion), ''), 'EN REVISIÓN')
                END
                WHERE estatus_aprobacion IS NULL OR TRIM(estatus_aprobacion) = ''
                   OR UPPER(COALESCE(estatus, '')) IN ('APROBADO', 'APROBADA', 'AUTORIZADO', 'RECHAZADO', 'RECHAZADA', 'EN REVISIÓN', 'EN REVISION')
            """))
            db.session.execute(text("""
                UPDATE cotizacion
                SET estatus = '0%'
                WHERE UPPER(COALESCE(estatus, '')) IN ('APROBADO', 'APROBADA', 'AUTORIZADO', 'RECHAZADO', 'RECHAZADA', 'EN REVISIÓN', 'EN REVISION')
                   OR estatus IS NULL OR TRIM(estatus) = ''
            """))
            db.session.execute(text("""
                UPDATE cotizacion
                SET estatus = CASE UPPER(TRIM(COALESCE(estatus, '')))
                    WHEN 'PENDIENTE' THEN '0%'
                    WHEN 'PERDIDA' THEN '0%'
                    WHEN 'ENVIADA' THEN '5%'
                    WHEN 'EN CURSO' THEN '50%'
                    WHEN 'O. TERMINADA' THEN '95%'
                    WHEN 'FINALIZADA' THEN '100%'
                    WHEN 'GANADA' THEN '100%'
                    ELSE estatus
                END
                WHERE UPPER(TRIM(COALESCE(estatus, ''))) IN (
                    'PENDIENTE', 'PERDIDA', 'ENVIADA', 'EN CURSO',
                    'O. TERMINADA', 'FINALIZADA', 'GANADA'
                )
            """))
            db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(cotizacion extras):", e)

    try:
        facturacion_cols = _table_columns("facturacion_config")
        for col, stmt in [
            ("csd_cer_data", "ALTER TABLE facturacion_config ADD COLUMN csd_cer_data BLOB"),
            ("csd_key_data", "ALTER TABLE facturacion_config ADD COLUMN csd_key_data BLOB"),
        ]:
            if col not in facturacion_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(facturacion CSD):", e)

    try:
        cliente_cols = _table_columns("cliente")
        for col, stmt in [
            ("razon_social", "ALTER TABLE cliente ADD COLUMN razon_social VARCHAR(180)"),
            ("regimen_fiscal", "ALTER TABLE cliente ADD COLUMN regimen_fiscal VARCHAR(10)"),
            ("codigo_postal_fiscal", "ALTER TABLE cliente ADD COLUMN codigo_postal_fiscal VARCHAR(10)"),
            ("uso_cfdi", "ALTER TABLE cliente ADD COLUMN uso_cfdi VARCHAR(10) DEFAULT 'G03'"),
        ]:
            if col not in cliente_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(cliente fiscal):", e)

    # --- CONTABILIDAD: cliente de origen, datos fiscales, plazo y factura ---
    try:
        contabilidad_cols = _table_columns("contabilidad_registro")
        for col, stmt in [
            ("cliente_id", "ALTER TABLE contabilidad_registro ADD COLUMN cliente_id INTEGER"),
            ("regimen_fiscal", "ALTER TABLE contabilidad_registro ADD COLUMN regimen_fiscal VARCHAR(10)"),
            ("codigo_postal_fiscal", "ALTER TABLE contabilidad_registro ADD COLUMN codigo_postal_fiscal VARCHAR(10)"),
            ("uso_cfdi", "ALTER TABLE contabilidad_registro ADD COLUMN uso_cfdi VARCHAR(10)"),
            ("folio_factura", "ALTER TABLE contabilidad_registro ADD COLUMN folio_factura VARCHAR(120)"),
            ("tiempo_credito_dias", "ALTER TABLE contabilidad_registro ADD COLUMN tiempo_credito_dias INTEGER"),
            ("fecha_vencimiento", "ALTER TABLE contabilidad_registro ADD COLUMN fecha_vencimiento DATE"),
        ]:
            if col not in contabilidad_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print("⚠️ ensure_schema(contabilidad_registro):", e)

    try:
        inv_cols = _table_columns("inventario_producto")
        for col, stmt in [
            ("stock_maximo", "ALTER TABLE inventario_producto ADD COLUMN stock_maximo FLOAT DEFAULT 0.0"),
        ]:
            if col not in inv_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(inventario_producto):", e)

    try:
        oc_cols = _table_columns("orden_compra")
        for col, stmt in [
            ("numero_cliente_proveedor", "ALTER TABLE orden_compra ADD COLUMN numero_cliente_proveedor VARCHAR(80)"),
            ("forma_pago", "ALTER TABLE orden_compra ADD COLUMN forma_pago VARCHAR(20) DEFAULT 'CONTADO'"),
            ("descuento_total", "ALTER TABLE orden_compra ADD COLUMN descuento_total FLOAT DEFAULT 0.0"),
            ("factura_folio", "ALTER TABLE orden_compra ADD COLUMN factura_folio VARCHAR(80)"),
            ("factura_monto", "ALTER TABLE orden_compra ADD COLUMN factura_monto FLOAT DEFAULT 0.0"),
            ("factura_archivo", "ALTER TABLE orden_compra ADD COLUMN factura_archivo VARCHAR(260)"),
            ("pago_referencia", "ALTER TABLE orden_compra ADD COLUMN pago_referencia VARCHAR(120)"),
            ("pago_monto", "ALTER TABLE orden_compra ADD COLUMN pago_monto FLOAT DEFAULT 0.0"),
            ("pago_archivo", "ALTER TABLE orden_compra ADD COLUMN pago_archivo VARCHAR(260)"),
            ("condiciones", "ALTER TABLE orden_compra ADD COLUMN condiciones TEXT"),
        ]:
            if col not in oc_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(orden_compra):", e)

    try:
        sr_cols = _table_columns("solicitud_recurso")
        for col, stmt in [
            ("nombre", "ALTER TABLE solicitud_recurso ADD COLUMN nombre VARCHAR(180)"),
            ("gasto_generado_id", "ALTER TABLE solicitud_recurso ADD COLUMN gasto_generado_id INTEGER"),
            ("gasto_generado_en", "ALTER TABLE solicitud_recurso ADD COLUMN gasto_generado_en TIMESTAMP"),
            ("motivo_rechazo", "ALTER TABLE solicitud_recurso ADD COLUMN motivo_rechazo TEXT"),
        ]:
            if col not in sr_cols:
                db.session.execute(text(stmt))
        db.session.execute(text("""
            UPDATE solicitud_recurso
            SET nombre = COALESCE(NULLIF(TRIM(folio), ''), 'Solicitud ' || id)
            WHERE nombre IS NULL OR TRIM(nombre) = ''
        """))
        db.session.execute(text("""
            CREATE UNIQUE INDEX IF NOT EXISTS uq_solicitud_recurso_nombre_lower
            ON solicitud_recurso (LOWER(nombre))
        """))
        db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(solicitud_recurso):", e)

    try:
        sr_partida_cols = _table_columns("solicitud_recurso_partida")
        if "total" not in sr_partida_cols:
            db.session.execute(text("ALTER TABLE solicitud_recurso_partida ADD COLUMN total FLOAT DEFAULT 0.0"))
            db.session.execute(text("""
                UPDATE solicitud_recurso_partida
                SET total = COALESCE(importe, 0.0)
                WHERE total IS NULL OR total = 0
            """))
            db.session.commit()
            print("✅ Campo 'total' agregado en 'solicitud_recurso_partida'.")
    except Exception as e:
        print("⚠️ ensure_schema(solicitud_recurso_partida):", e)

    try:
        comprobacion_cols = _table_columns("comprobacion_gasto")
        if "motivo_rechazo" not in comprobacion_cols:
            db.session.execute(text("ALTER TABLE comprobacion_gasto ADD COLUMN motivo_rechazo TEXT"))
        if "solicitud_recurso_id" not in comprobacion_cols:
            db.session.execute(text("ALTER TABLE comprobacion_gasto ADD COLUMN solicitud_recurso_id INTEGER"))
            db.session.execute(text("""
                UPDATE comprobacion_gasto
                SET solicitud_recurso_id = (
                    SELECT solicitud_recurso.id
                    FROM solicitud_recurso
                    WHERE comprobacion_gasto.referencia = 'SR:' || solicitud_recurso.folio
                    LIMIT 1
                )
                WHERE solicitud_recurso_id IS NULL
                  AND referencia LIKE 'SR:%'
            """))
            print("✅ Campo 'solicitud_recurso_id' agregado en 'comprobacion_gasto'.")
        db.session.commit()
    except Exception as e:
        print("⚠️ ensure_schema(comprobacion_gasto.solicitud_recurso_id):", e)

    try:
        dcols = _table_columns("cotizacion_detalle")
        if "sistema" not in dcols:
            db.session.execute(text("ALTER TABLE cotizacion_detalle ADD COLUMN sistema VARCHAR(200)"))
        if "descripcion" not in dcols:
            db.session.execute(text("ALTER TABLE cotizacion_detalle ADD COLUMN descripcion VARCHAR(1000)"))
        for col, stmt in [
            ("capitulo", "ALTER TABLE cotizacion_detalle ADD COLUMN capitulo VARCHAR(120)"),
            ("origen", "ALTER TABLE cotizacion_detalle ADD COLUMN origen VARCHAR(50)"),
        ]:
            if col not in dcols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("[WARN] ensure_schema(detalle extras):", e)

    # --- PRECIOS UNITARIOS: columnas nativas ---
    try:
        pu_obra_cols = _table_columns("pu_obra")
        for col, stmt in [
            ("cliente", "ALTER TABLE pu_obra ADD COLUMN cliente VARCHAR(180)"),
            ("ubicacion", "ALTER TABLE pu_obra ADD COLUMN ubicacion VARCHAR(220)"),
            ("descripcion", "ALTER TABLE pu_obra ADD COLUMN descripcion TEXT"),
            ("moneda", "ALTER TABLE pu_obra ADD COLUMN moneda VARCHAR(20) DEFAULT 'MXN'"),
            ("m2_proyecto", "ALTER TABLE pu_obra ADD COLUMN m2_proyecto FLOAT DEFAULT 0.0"),
            ("creado_en", "ALTER TABLE pu_obra ADD COLUMN creado_en TIMESTAMP"),
            ("actualizado_en", "ALTER TABLE pu_obra ADD COLUMN actualizado_en TIMESTAMP"),
        ]:
            if col not in pu_obra_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("[WARN] ensure_schema(pu_obra):", e)

    try:
        pu_sob_cols = _table_columns("pu_sobrecosto")
        for col, stmt in [
            ("indirecto_campo_pct", "ALTER TABLE pu_sobrecosto ADD COLUMN indirecto_campo_pct FLOAT DEFAULT 0.0"),
            ("indirecto_oficina_pct", "ALTER TABLE pu_sobrecosto ADD COLUMN indirecto_oficina_pct FLOAT DEFAULT 0.0"),
            ("financiamiento_pct", "ALTER TABLE pu_sobrecosto ADD COLUMN financiamiento_pct FLOAT DEFAULT 0.0"),
            ("utilidad_pct", "ALTER TABLE pu_sobrecosto ADD COLUMN utilidad_pct FLOAT DEFAULT 10.0"),
            ("cargos_adicionales_pct", "ALTER TABLE pu_sobrecosto ADD COLUMN cargos_adicionales_pct FLOAT DEFAULT 0.0"),
            ("creado_en", "ALTER TABLE pu_sobrecosto ADD COLUMN creado_en TIMESTAMP"),
            ("actualizado_en", "ALTER TABLE pu_sobrecosto ADD COLUMN actualizado_en TIMESTAMP"),
        ]:
            if col not in pu_sob_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("[WARN] ensure_schema(pu_sobrecosto):", e)

    try:
        pu_recurso_cols = _table_columns("pu_recurso")
        for col, stmt in [
            ("tipo", "ALTER TABLE pu_recurso ADD COLUMN tipo VARCHAR(30) DEFAULT 'material'"),
            ("codigo", "ALTER TABLE pu_recurso ADD COLUMN codigo VARCHAR(60)"),
            ("descripcion", "ALTER TABLE pu_recurso ADD COLUMN descripcion VARCHAR(300)"),
            ("unidad", "ALTER TABLE pu_recurso ADD COLUMN unidad VARCHAR(50)"),
            ("costo_unitario", "ALTER TABLE pu_recurso ADD COLUMN costo_unitario FLOAT DEFAULT 0.0"),
            ("creado_en", "ALTER TABLE pu_recurso ADD COLUMN creado_en TIMESTAMP"),
            ("actualizado_en", "ALTER TABLE pu_recurso ADD COLUMN actualizado_en TIMESTAMP"),
        ]:
            if col not in pu_recurso_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("[WARN] ensure_schema(pu_recurso):", e)

    try:
        pu_partida_cols = _table_columns("pu_partida")
        for col, stmt in [
            ("capitulo", "ALTER TABLE pu_partida ADD COLUMN capitulo VARCHAR(160) DEFAULT 'General'"),
            ("clave", "ALTER TABLE pu_partida ADD COLUMN clave VARCHAR(80)"),
            ("descripcion", "ALTER TABLE pu_partida ADD COLUMN descripcion VARCHAR(600)"),
            ("unidad", "ALTER TABLE pu_partida ADD COLUMN unidad VARCHAR(50) DEFAULT 'pza'"),
            ("cantidad", "ALTER TABLE pu_partida ADD COLUMN cantidad FLOAT DEFAULT 1.0"),
            ("costo_directo", "ALTER TABLE pu_partida ADD COLUMN costo_directo FLOAT DEFAULT 0.0"),
            ("precio_unitario", "ALTER TABLE pu_partida ADD COLUMN precio_unitario FLOAT DEFAULT 0.0"),
            ("importe", "ALTER TABLE pu_partida ADD COLUMN importe FLOAT DEFAULT 0.0"),
            ("creado_en", "ALTER TABLE pu_partida ADD COLUMN creado_en TIMESTAMP"),
            ("actualizado_en", "ALTER TABLE pu_partida ADD COLUMN actualizado_en TIMESTAMP"),
        ]:
            if col not in pu_partida_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("[WARN] ensure_schema(pu_partida):", e)

    try:
        pu_insumo_cols = _table_columns("pu_partida_insumo")
        for col, stmt in [
            ("recurso_id", "ALTER TABLE pu_partida_insumo ADD COLUMN recurso_id INTEGER"),
            ("tipo", "ALTER TABLE pu_partida_insumo ADD COLUMN tipo VARCHAR(30) DEFAULT 'material'"),
            ("codigo", "ALTER TABLE pu_partida_insumo ADD COLUMN codigo VARCHAR(60)"),
            ("descripcion", "ALTER TABLE pu_partida_insumo ADD COLUMN descripcion VARCHAR(400)"),
            ("unidad", "ALTER TABLE pu_partida_insumo ADD COLUMN unidad VARCHAR(50)"),
            ("presentacion", "ALTER TABLE pu_partida_insumo ADD COLUMN presentacion VARCHAR(120)"),
            ("rendimiento_m2", "ALTER TABLE pu_partida_insumo ADD COLUMN rendimiento_m2 FLOAT DEFAULT 0.0"),
            ("cantidad_exacta", "ALTER TABLE pu_partida_insumo ADD COLUMN cantidad_exacta FLOAT DEFAULT 0.0"),
            ("cantidad", "ALTER TABLE pu_partida_insumo ADD COLUMN cantidad FLOAT DEFAULT 0.0"),
            ("costo_unitario", "ALTER TABLE pu_partida_insumo ADD COLUMN costo_unitario FLOAT DEFAULT 0.0"),
            ("importe", "ALTER TABLE pu_partida_insumo ADD COLUMN importe FLOAT DEFAULT 0.0"),
            ("gravable", "ALTER TABLE pu_partida_insumo ADD COLUMN gravable BOOLEAN DEFAULT 1 NOT NULL"),
            ("creado_en", "ALTER TABLE pu_partida_insumo ADD COLUMN creado_en TIMESTAMP"),
            ("actualizado_en", "ALTER TABLE pu_partida_insumo ADD COLUMN actualizado_en TIMESTAMP"),
        ]:
            if col not in pu_insumo_cols:
                db.session.execute(text(stmt))
        db.session.commit()
    except Exception as e:
        print("[WARN] ensure_schema(pu_partida_insumo):", e)

    _migrate_registro_obras_from_json()

# ---------------------------------------------------------
# Seed: usuarios base (idempotente)
# ---------------------------------------------------------
def seed_default_users():
    """Crea usuarios base si no existen (no duplica)."""
    defaults = [
        ("Ing. Antonio Azcona", "Azcona123!", "USER"),
        ("Joandlc", "Joan123!", "USER"),
        ("JSolis", "Solis123!", "ADMIN"),
    ]
    created = 0
    for nombre, password, rol in defaults:
        try:
            exists = Usuario.query.filter(db.func.lower(Usuario.nombre) == nombre.lower()).first()
            if exists:
                continue
            u = Usuario(nombre=nombre, nombre_visible=nombre, rol=rol)
            # Usa el helper del modelo para hashear
            try:
                u.set_password(password)
            except Exception:
                from werkzeug.security import generate_password_hash
                u.password = generate_password_hash(password)
            db.session.add(u)
            created += 1
        except Exception:
            continue
    try:
        db.session.commit()
    except Exception:
        try:
            db.session.rollback()
        except Exception:
            pass
    if created:
        print(f"✅ Seed users: creados {created} usuario(s).")

with app.app_context():
    ensure_schema()

with app.app_context():
    seed_default_users()


# ==============================
# SETUP TEMPORAL ADMIN
# ==============================
@app.route("/setup_admin")
def setup_admin():
    nombre = "Rafa"       # ← cámbialo si quieres
    password = "1234"     # ← cámbialo si quieres
    rol = "ADMIN"         # ADMIN o USER

    u = Usuario.query.filter_by(nombre=nombre).first()
    if u:
        return f"Ya existe el usuario {nombre}"

    u = Usuario(nombre=nombre, nombre_visible=nombre, rol=rol)
    u.set_password(password)
    db.session.add(u)
    db.session.commit()

    return f"✅ Usuario creado: {nombre} / {password} ({rol})"

# ---------------------------------------------------------
# Helpers (roles + formatting)
# ---------------------------------------------------------
def is_admin() -> bool:
    return bool(getattr(current_user, "is_authenticated", False) and (getattr(current_user, "rol", "") or "").upper() == "ADMIN")

def can_manage_quote_assignments() -> bool:
    if is_admin():
        return True
    if not getattr(current_user, "is_authenticated", False):
        return False
    identities = {
        (getattr(current_user, "nombre", "") or "").strip().lower(),
        (getattr(current_user, "nombre_visible", "") or "").strip().lower(),
    }
    email = (getattr(current_user, "correo", "") or "").strip().lower()
    return (
        getattr(current_user, "id", None) == 18
        or email == "hjaramillo@poliutech.com"
        or "hansel" in identities
        or any(value.startswith("hansel ") for value in identities)
    )


def can_assign_cotizaciones() -> bool:
    if not getattr(current_user, "is_authenticated", False):
        return False
    nombre = (getattr(current_user, "nombre", "") or "").strip().lower()
    return nombre in {"admin", "hansel"}

def is_admin_account() -> bool:
    nombre = (getattr(current_user, "nombre", "") or "").strip().lower()
    return bool(getattr(current_user, "is_authenticated", False) and nombre == "admin")


PERMISSION_CATALOG = (
    {
        "key": "rrhh.gestionar",
        "group": "Recursos Humanos",
        "name": "Gestionar solicitudes de RR. HH.",
        "description": "Permite consultar todos los expedientes y aprobar o rechazar vacaciones y permisos.",
    },
    {
        "key": "gastos.ver_todos",
        "group": "Gastos y fondos",
        "name": "Ver todos los gastos y fondos",
        "description": "Consulta registros, grupos, comprobantes, adjuntos y exportaciones de todas las cuentas.",
    },
    {
        "key": "gastos.panel_admin",
        "group": "Gastos y fondos",
        "name": "Ver panel administrativo de gastos",
        "description": "Acceso al panel consolidado y al detalle por empleado.",
    },
    {
        "key": "fondos.estado_cuenta",
        "group": "Gastos y fondos",
        "name": "Ver estados de cuenta de fondos",
        "description": "Consulta saldos, fondos entregados y comprobaciones por usuario.",
    },
    {
        "key": "gastos.gestionar_todos",
        "group": "Gastos y fondos",
        "name": "Gestionar y autorizar todos los gastos",
        "description": "Permite editar, aprobar y eliminar comprobaciones de cualquier cuenta.",
    },
    {
        "key": "fondos.gestionar_solicitudes",
        "group": "Gastos y fondos",
        "name": "Gestionar autorizaciones de fondos",
        "description": "Permite cambiar el estatus y eliminar solicitudes de fondos.",
    },
    {
        "key": "reportes.ver_todos",
        "group": "Reportes",
        "name": "Ver reportes semanales de todas las cuentas",
        "description": "Quita el filtro por usuario en el módulo de reportes semanales.",
    },
    {
        "key": "reportes.evaluacion_departamental",
        "group": "Reportes",
        "name": "Ver evaluación departamental",
        "description": "Acceso al tablero de evaluación de departamentos.",
    },
)
VALID_PERMISSION_KEYS = frozenset(item["key"] for item in PERMISSION_CATALOG)


def _usuario_permisos(usuario) -> set[str]:
    raw = getattr(usuario, "permisos", None)
    if not raw:
        return set()
    try:
        values = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        return set()
    return {str(value) for value in values if str(value) in VALID_PERMISSION_KEYS}


def has_permission(permission: str) -> bool:
    if not getattr(current_user, "is_authenticated", False):
        return False
    return is_admin() or permission in _usuario_permisos(current_user)


def _altas_can_view() -> bool:
    if not getattr(current_user, "is_authenticated", False):
        return False
    if is_admin():
        return True
    identities = {
        (getattr(current_user, "nombre", "") or "").strip().lower(),
        (getattr(current_user, "nombre_visible", "") or "").strip().lower(),
    }
    return "marco" in identities or any(value.startswith("marco ") for value in identities)


def is_hansel_or_admin() -> bool:
    if not getattr(current_user, "is_authenticated", False):
        return False
    if is_admin():
        return True
    nombre = (getattr(current_user, "nombre", "") or "").strip().lower()
    visible = (getattr(current_user, "nombre_visible", "") or "").strip().lower()
    correo = (getattr(current_user, "correo", "") or "").strip().lower()
    return (
        getattr(current_user, "id", None) == 18
        or correo == "hjaramillo@poliutech.com"
        or nombre == "hansel" or nombre.startswith("hansel ")
        or visible == "hansel" or visible.startswith("hansel ")
    )


def _gastos_can_view_all() -> bool:
    """Permite consultar todos los gastos/fondos sin conceder permisos de edición."""
    return has_permission("gastos.ver_todos") or has_permission("gastos.gestionar_todos")


def _gastos_admin_can_view() -> bool:
    if not getattr(current_user, "is_authenticated", False):
        return False
    return (
        has_permission("gastos.panel_admin")
        or has_permission("gastos.gestionar_todos")
    )

def _estado_cuenta_recursos_can_view() -> bool:
    if not getattr(current_user, "is_authenticated", False):
        return False
    return (
        has_permission("fondos.estado_cuenta")
        or has_permission("gastos.gestionar_todos")
    )

def normalize_user_role(value: str) -> str:
    rol = (value or "").strip().upper()
    return "ADMIN" if rol == "ADMIN" else "USER"


def notification_targets(evento: str, canal: str) -> list:
    """Devuelve reglas explícitas del panel; una lista vacía conserva el respaldo legado."""
    if evento not in NOTIFICATION_EVENT_CATALOG or canal not in NOTIFICATION_CHANNEL_CATALOG:
        return []
    rows = (
        NotificationSubscription.query
        .join(NotificationRecipient)
        .filter(
            NotificationSubscription.evento == evento,
            NotificationSubscription.canal == canal,
            NotificationSubscription.activo.is_(True),
            NotificationRecipient.activo.is_(True),
        )
        .all()
    )
    values = []
    seen = set()
    for row in rows:
        recipient = row.destinatario
        user = recipient.usuario
        value = None
        if canal == "email":
            value = (recipient.correo or (user.correo if user else "") or "").strip()
        elif canal in {"sms", "whatsapp"}:
            value = (recipient.telefono or (user.telefono if user else "") or "").strip()
        elif canal == "push" and user:
            value = user.id
        key = str(value or "").lower()
        if value and key not in seen:
            seen.add(key)
            values.append(value)
    return values


def _send_configured_sms(evento: str, body: str) -> dict[str, int]:
    if is_demo_user():
        logger.info("SMS simulado en cuenta demo: %s", evento)
        return {"sent": 0, "failed": 0}
    recipients = notification_targets(evento, "sms")
    if not recipients:
        return {"sent": 0, "failed": 0}
    if not TWILIO_ACCOUNT_SID or not TWILIO_AUTH_TOKEN or not (TWILIO_SMS_FROM or TWILIO_MESSAGING_SERVICE_SID):
        logger.warning("SMS %s no enviado: faltan credenciales de Twilio.", evento)
        return {"sent": 0, "failed": len(recipients)}
    endpoint = f"https://api.twilio.com/2010-04-01/Accounts/{TWILIO_ACCOUNT_SID}/Messages.json"
    sent = failed = 0
    for phone in recipients:
        normalized = normalize_whatsapp(phone).replace("whatsapp:", "")
        if not normalized:
            failed += 1
            continue
        payload = {"To": normalized, "Body": body[:1500]}
        if TWILIO_MESSAGING_SERVICE_SID:
            payload["MessagingServiceSid"] = TWILIO_MESSAGING_SERVICE_SID
        else:
            payload["From"] = TWILIO_SMS_FROM
        try:
            response = requests.post(
                endpoint,
                data=payload,
                auth=(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN),
                timeout=20,
            )
            response.raise_for_status()
            sent += 1
        except Exception as exc:
            failed += 1
            logger.warning("SMS %s falló para %s: %s", evento, normalized[-4:], exc)
    return {"sent": sent, "failed": failed}


def _company_branding() -> CompanyBranding:
    branding = CompanyBranding.query.order_by(CompanyBranding.id.asc()).first()
    if branding is None:
        branding = CompanyBranding(
            nombre_comercial="Poliutech",
            color_primario="#0C3C78",
            color_secundario="#082F60",
            color_acento="#FFC107",
        )
        db.session.add(branding)
        db.session.commit()
    return branding


@app.context_processor
def inject_company_branding():
    try:
        return {"company_branding": _company_branding()}
    except Exception:
        db.session.rollback()
        return {"company_branding": None}


def admin_users_base_query():
    admin_first = case((db.func.upper(Usuario.rol) == "ADMIN", 0), else_=1)
    return Usuario.query.order_by(admin_first, Usuario.nombre.asc())

def _user_notification_recipients(usuario: Usuario) -> list[str]:
    recipients = notification_targets("usuario_alta_cambio", "email") or _parse_email_list(USER_CREATION_EMAIL)
    user_email = getattr(usuario, "correo", None)
    if user_email:
        recipients.extend(_parse_email_list(user_email))

    unique: list[str] = []
    seen: set[str] = set()
    for email in recipients:
        key = email.lower()
        if key in seen:
            continue
        seen.add(key)
        unique.append(email)
    return unique

def _send_user_created_email(usuario: Usuario, created_by: Usuario | None = None, initial_password: str = "") -> None:
    recipients = _user_notification_recipients(usuario)
    if not recipients:
        raise ValueError("No hay correo configurado para altas de usuarios.")

    created_at = now_cdmx_naive().strftime("%d/%m/%Y %H:%M")
    created_by_name = (_usuario_nombre_representante(created_by) or "Sistema").strip() or "Sistema"
    created_by_id = getattr(created_by, "id", None)
    ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[0].strip() or "No disponible"
    user_agent = (request.headers.get("User-Agent") or "No disponible").strip()

    rows = [
        ("ID", usuario.id),
        ("Usuario", usuario.nombre or ""),
        ("Nombre", _usuario_nombre_representante(usuario) or ""),
        ("Correo", usuario.correo or "No capturado"),
        ("Rol", (usuario.rol or "USER").upper()),
        ("Contraseña", initial_password or "No disponible"),
        ("Creado por", f"{created_by_name}" + (f" (ID {created_by_id})" if created_by_id else "")),
        ("Fecha de alta (CDMX)", created_at),
        ("IP de origen", ip),
        ("Navegador", user_agent),
    ]
    text_body = "Nuevo usuario creado en Sistema MAR\n\n" + "\n".join(f"{label}: {value}" for label, value in rows)
    html_rows = "".join(
        f"<tr><td style='padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;font-weight:700;color:#64748b;width:34%;'>{escape(str(label))}</td>"
        f"<td style='padding:10px 12px;border:1px solid #dde3ea;color:#111827;'>{escape(str(value))}</td></tr>"
        for label, value in rows
    )
    html_body = f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:720px;margin:0 auto;padding:28px 16px;">
          <div style="background:#ffffff;border:1px solid #dbe4ef;border-radius:10px;overflow:hidden;">
            <div style="background:#0C3C78;color:#ffffff;padding:22px 26px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;">MAR · Poliutech</div>
              <div style="font-size:23px;font-weight:800;margin-top:5px;">Nuevo usuario creado</div>
            </div>
            <div style="padding:24px;">
              <table style="border-collapse:collapse;width:100%;background:#ffffff;">{html_rows}</table>
              <p style="margin:16px 0 0 0;color:#64748b;font-size:12px;">Este mensaje fue generado automaticamente por Sistema MAR.</p>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()

    msg = EmailMessage()
    msg["Subject"] = f"Nuevo usuario MAR: {usuario.nombre or usuario.id}"
    msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(text_body)
    msg.add_alternative(html_body, subtype="html")

    _create_in_app_notifications(
        [usuario.id, *_user_ids_for_emails(recipients)],
        title="Tu usuario de M.A.R. fue creado",
        body=f"La cuenta {usuario.nombre or usuario.id} ya está disponible.",
        data={"type": "usuario_alta_cambio", "url": url_for("index")},
        include_admin=True,
    )

    _send_smtp_message(msg, to_addrs=recipients)

def _send_user_updated_email(
    usuario: Usuario,
    updated_by: Usuario | None = None,
    previous_nombre: str = "",
    previous_nombre_visible: str = "",
    previous_rol: str = "",
    previous_correo: str = "",
    new_password: str = "",
) -> None:
    recipients = _user_notification_recipients(usuario)
    if not recipients:
        raise ValueError("No hay correo configurado para cambios de usuarios.")

    updated_at = now_cdmx_naive().strftime("%d/%m/%Y %H:%M")
    updated_by_name = (_usuario_nombre_representante(updated_by) or "Sistema").strip() or "Sistema"
    updated_by_id = getattr(updated_by, "id", None)
    ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[0].strip() or "No disponible"
    user_agent = (request.headers.get("User-Agent") or "No disponible").strip()
    current_nombre = usuario.nombre or ""
    current_nombre_visible = _usuario_nombre_representante(usuario)
    current_correo = usuario.correo or ""
    current_rol = (usuario.rol or "USER").upper()
    previous_rol = (previous_rol or "USER").upper()

    changes: list[tuple[str, str, str]] = []
    if previous_nombre != current_nombre:
        changes.append(("Usuario", previous_nombre or "-", current_nombre or "-"))
    if (previous_nombre_visible or "") != current_nombre_visible:
        changes.append(("Nombre", previous_nombre_visible or "-", current_nombre_visible or "-"))
    if (previous_correo or "") != current_correo:
        changes.append(("Correo", previous_correo or "-", current_correo or "-"))
    if previous_rol != current_rol:
        changes.append(("Rol", previous_rol or "-", current_rol or "-"))
    if new_password:
        changes.append(("Contraseña", "Anterior no disponible", new_password))

    if not changes:
        return

    rows = [
        ("ID", usuario.id),
        ("Usuario actual", current_nombre),
        ("Correo actual", current_correo or "No capturado"),
        ("Rol actual", current_rol),
        ("Actualizado por", f"{updated_by_name}" + (f" (ID {updated_by_id})" if updated_by_id else "")),
        ("Fecha de cambio (CDMX)", updated_at),
        ("IP de origen", ip),
        ("Navegador", user_agent),
    ]
    changes_text = "\n".join(f"- {label}: {before} -> {after}" for label, before, after in changes)
    text_body = (
        "Cambio de usuario en Sistema MAR\n\n"
        + "\n".join(f"{label}: {value}" for label, value in rows)
        + "\n\nCambios realizados:\n"
        + changes_text
    )
    detail_rows = "".join(
        f"<tr><td style='padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;font-weight:700;color:#64748b;width:34%;'>{escape(str(label))}</td>"
        f"<td style='padding:10px 12px;border:1px solid #dde3ea;color:#111827;'>{escape(str(value))}</td></tr>"
        for label, value in rows
    )
    change_rows = "".join(
        f"<tr><td style='padding:10px 12px;border:1px solid #dde3ea;font-weight:700;'>{escape(label)}</td>"
        f"<td style='padding:10px 12px;border:1px solid #dde3ea;color:#64748b;'>{escape(before)}</td>"
        f"<td style='padding:10px 12px;border:1px solid #dde3ea;color:#111827;font-weight:700;'>{escape(after)}</td></tr>"
        for label, before, after in changes
    )
    html_body = f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:760px;margin:0 auto;padding:28px 16px;">
          <div style="background:#ffffff;border:1px solid #dbe4ef;border-radius:10px;overflow:hidden;">
            <div style="background:#0C3C78;color:#ffffff;padding:22px 26px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;">MAR · Poliutech</div>
              <div style="font-size:23px;font-weight:800;margin-top:5px;">Usuario actualizado</div>
            </div>
            <div style="padding:24px;">
              <table style="border-collapse:collapse;width:100%;background:#ffffff;margin-bottom:20px;">{detail_rows}</table>
              <div style="font-size:15px;font-weight:800;color:#0C3C78;margin-bottom:8px;">Cambios realizados</div>
              <table style="border-collapse:collapse;width:100%;background:#ffffff;">
                <thead>
                  <tr>
                    <th style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;text-align:left;">Campo</th>
                    <th style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;text-align:left;">Antes</th>
                    <th style="padding:10px 12px;border:1px solid #dde3ea;background:#f8fafc;text-align:left;">Ahora</th>
                  </tr>
                </thead>
                <tbody>{change_rows}</tbody>
              </table>
              <p style="margin:16px 0 0 0;color:#64748b;font-size:12px;">Este mensaje fue generado automaticamente por Sistema MAR.</p>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()

    msg = EmailMessage()
    msg["Subject"] = f"Usuario MAR actualizado: {current_nombre or usuario.id}"
    msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(text_body)
    msg.add_alternative(html_body, subtype="html")

    _create_in_app_notifications(
        [usuario.id, *_user_ids_for_emails(recipients)],
        title="Tu usuario de M.A.R. fue actualizado",
        body=f"Se modificó la cuenta {current_nombre or usuario.id}. Revisa tus datos de acceso.",
        data={"type": "usuario_alta_cambio", "url": url_for("index")},
        include_admin=True,
    )

    _send_smtp_message(msg, to_addrs=recipients)

def _usuario_nombre_representante(user: Usuario | None) -> str:
    if not user:
        return ""
    visible = (getattr(user, "nombre_visible", None) or "").strip()
    if visible:
        return visible
    nombre = (getattr(user, "nombre", "") or "").strip()
    return nombre

@app.template_global()
def nombre_visible_usuario(usuario_o_nombre) -> str:
    """
    Convierte un nombre de acceso guardado históricamente (p. ej. JDLC) en el
    nombre visible del usuario. Si no existe coincidencia, conserva el valor.
    """
    if isinstance(usuario_o_nombre, Usuario):
        return _usuario_nombre_representante(usuario_o_nombre)

    nombre = str(usuario_o_nombre or "").strip()
    if not nombre:
        return ""

    usuario = Usuario.query.filter(or_(
        db.func.lower(Usuario.nombre) == nombre.lower(),
        db.func.lower(db.func.coalesce(Usuario.nombre_visible, "")) == nombre.lower(),
    )).first()
    return _usuario_nombre_representante(usuario) if usuario else nombre

def responsable_actual() -> str:
    """
    Nombre visible del usuario autenticado para representante/autor.
    Si aun no se capturo, usa el usuario como respaldo.
    """
    if not getattr(current_user, "is_authenticated", False):
        return ""
    return _usuario_nombre_representante(current_user)

def require_owner_or_admin(cot: Cotizacion) -> None:
    if is_admin():
        return
    if getattr(current_user, "id", None) and cot.responsable_usuario_id == current_user.id:
        return
    # El nombre sólo es respaldo para registros históricos que aún no tienen ID.
    # Si ya existe un ID asignado, éste siempre tiene prioridad.
    if cot.responsable_usuario_id is None and not is_demo_user():
        nombres = {
            valor.strip().lower()
            for valor in (
                getattr(current_user, "nombre", ""),
                getattr(current_user, "nombre_visible", ""),
                responsable_actual(),
            )
            if valor and valor.strip()
        }
        if (cot.responsable or "").strip().lower() in nombres:
            return
    abort(403)

def require_followup_author_or_admin(seg: CotizacionSeguimiento) -> None:
    if is_admin():
        return
    current_user_id = getattr(current_user, "id", None)
    if current_user_id and seg.usuario_id == current_user_id:
        return
    abort(403)

def require_cliente_owner_or_admin(cli: Cliente) -> None:
    if is_admin():
        return
    ra = responsable_actual()
    if not ra or (cli.responsable or "") != ra:
        abort(403)


def require_prospecto_owner_or_admin(prospecto: Prospecto) -> None:
    if is_admin():
        return
    ra = responsable_actual()
    if not ra or (prospecto.responsable or "") != ra:
        abort(403)


def require_prospecto_followup_author_or_admin(seg: ProspectoSeguimiento) -> None:
    if is_admin():
        return
    current_user_id = getattr(current_user, "id", None)
    if current_user_id and seg.usuario_id == current_user_id:
        return
    abort(403)


def require_registro_obra_owner_or_admin(registro: RegistroObra) -> None:
    if is_admin():
        return
    ra = responsable_actual()
    if not ra or (registro.responsable or "").strip().lower() != ra.strip().lower():
        abort(403)


def require_registro_obra_followup_author_or_admin(seg: RegistroObraSeguimiento) -> None:
    if is_admin():
        return
    current_user_id = getattr(current_user, "id", None)
    if current_user_id and seg.usuario_id == current_user_id:
        return
    abort(403)


def _clean_cliente_value(value) -> str:
    return str(value or "").strip()


def _find_cliente_for_seguimiento(
    *,
    nombre: str = "",
    empresa: str = "",
    correo: str = "",
    telefono: str = "",
) -> Optional[Cliente]:
    correo = _clean_cliente_value(correo)
    telefono = _clean_cliente_value(telefono)
    nombre = _clean_cliente_value(nombre)
    empresa = _clean_cliente_value(empresa)

    if correo:
        cliente = Cliente.query.filter(db.func.lower(Cliente.correo) == correo.lower()).first()
        if cliente:
            return cliente
    if telefono:
        cliente = Cliente.query.filter(Cliente.telefono == telefono).first()
        if cliente:
            return cliente
    if nombre:
        query = Cliente.query.filter(db.func.lower(Cliente.nombre_cliente) == nombre.lower())
        if empresa:
            query = query.filter(db.func.lower(db.func.coalesce(Cliente.empresa, "")) == empresa.lower())
        cliente = query.first()
        if cliente:
            return cliente
    return None


def _cliente_seguimiento_payload(
    *,
    cliente: Optional[Cliente] = None,
    nombre: str = "",
    empresa: str = "",
    responsable: str = "",
    correo: str = "",
    telefono: str = "",
    direccion: str = "",
    rfc: str = "",
    titulo: str = "Datos del cliente",
    extras: Optional[list[dict]] = None,
) -> dict:
    if cliente is None:
        cliente = _find_cliente_for_seguimiento(
            nombre=nombre,
            empresa=empresa,
            correo=correo,
            telefono=telefono,
        )

    base = {
        "titulo": titulo,
        "nombre_cliente": _clean_cliente_value(getattr(cliente, "nombre_cliente", "")) if cliente else "",
        "empresa": _clean_cliente_value(getattr(cliente, "empresa", "")) if cliente else "",
        "responsable": _clean_cliente_value(getattr(cliente, "responsable", "")) if cliente else "",
        "correo": _clean_cliente_value(getattr(cliente, "correo", "")) if cliente else "",
        "telefono": _clean_cliente_value(getattr(cliente, "telefono", "")) if cliente else "",
        "direccion": _clean_cliente_value(getattr(cliente, "direccion", "")) if cliente else "",
        "rfc": _clean_cliente_value(getattr(cliente, "rfc", "")) if cliente else "",
        "extras": extras or [],
    }
    fallbacks = {
        "nombre_cliente": nombre,
        "empresa": empresa,
        "responsable": responsable,
        "correo": correo,
        "telefono": telefono,
        "direccion": direccion,
        "rfc": rfc,
    }
    for key, value in fallbacks.items():
        value = _clean_cliente_value(value)
        if value:
            base[key] = value
    return base



def _build_dashboard_cotizaciones_query(
    *,
    folio: str = "",
    desde: str = "",
    hasta: str = "",
    estatus: str = "",
    cliente: str = "",
    proyecto: str = "",
    especialidad: str = "",
    especialidad_descripcion: str = "",
    responsable: str = "",
    asignado_a: str = "",
    monto_mayor: str = "",
    monto_menor: str = "",
    region: str = "",
    vista: str = "todos",
):
    q = Cotizacion.query.outerjoin(Cliente, Cotizacion.cliente_id == Cliente.id)
    q = q.filter(Cotizacion.eliminada_en.is_(None))

    estatus_normalizado = db.func.upper(db.func.trim(db.func.coalesce(Cotizacion.estatus, "")))
    resultado_normalizado = db.func.upper(db.func.trim(db.func.coalesce(Cotizacion.resultado, "")))
    aprobacion_normalizada = db.func.upper(db.func.trim(db.func.coalesce(Cotizacion.estatus_aprobacion, "")))
    es_ganada = or_(
        estatus_normalizado.in_(ESTATUS_COTIZACION_GANADA),
        resultado_normalizado.in_(ESTATUS_COTIZACION_GANADA),
        aprobacion_normalizada == "APROBADA",
    )
    es_perdida = or_(
        estatus_normalizado.in_(ESTATUS_COTIZACION_PERDIDA),
        resultado_normalizado.in_(ESTATUS_COTIZACION_PERDIDA),
        aprobacion_normalizada == "RECHAZADA",
    )
    if vista == "todos":
        # Listado maestro: incluye cada cotizacion no eliminada, sin importar
        # su seguimiento, aprobacion o resultado.
        pass
    elif vista == "ganadas":
        q = q.filter(es_ganada)
    elif vista == "perdidas":
        q = q.filter(~es_ganada, es_perdida)
    elif vista == "activas":
        q = q.filter(~es_ganada, ~es_perdida)
    elif vista == "historico":
        # Métrica independiente: incluye todas las cotizaciones no eliminadas,
        # incluso perdidas, rechazadas y las que se encuentran en 0%.
        pass
    else:
        pass

    if not is_admin() and not can_manage_quote_assignments():
        q = q.filter(Cotizacion.responsable == responsable_actual())

    folio = (folio or "").strip().lower()
    if folio:
        q = q.filter(
            db.func.lower(db.func.coalesce(Cotizacion.folio, "")).like(f"%{folio}%")
        )

    if desde:
        try:
            d = datetime.strptime(desde, "%Y-%m-%d")
        except ValueError as exc:
            raise ValueError("Filtro 'Desde' invalido") from exc
        q = q.filter(Cotizacion.fecha >= d)

    if hasta:
        try:
            h = datetime.strptime(hasta, "%Y-%m-%d") + timedelta(days=1) - timedelta(seconds=1)
        except ValueError as exc:
            raise ValueError("Filtro 'Hasta' invalido") from exc
        q = q.filter(Cotizacion.fecha <= h)

    if estatus:
        q = q.filter(Cotizacion.estatus == estatus)

    def _parse_monto_filtro(value, label):
        raw = str(value or "").strip()
        if not raw:
            return None
        try:
            amount = float(raw.replace("$", "").replace(",", ""))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Filtro '{label}' inválido") from exc
        if not math.isfinite(amount) or amount < 0:
            raise ValueError(f"Filtro '{label}' inválido")
        return amount

    monto_mayor_valor = _parse_monto_filtro(monto_mayor, "Monto mayor que")
    monto_menor_valor = _parse_monto_filtro(monto_menor, "Monto menor que")
    if (
        monto_mayor_valor is not None
        and monto_menor_valor is not None
        and monto_mayor_valor >= monto_menor_valor
    ):
        raise ValueError("El monto 'Mayor que' debe ser menor al monto 'Menor que'")
    if monto_mayor_valor is not None:
        q = q.filter(Cotizacion.total > monto_mayor_valor)
    if monto_menor_valor is not None:
        q = q.filter(Cotizacion.total < monto_menor_valor)

    region = normalize_region(region, default="")
    if region:
        q = q.filter(_cotizacion_region_predicate(region))

    responsable = (responsable or "").strip().lower()
    if responsable:
        q = q.filter(
            db.func.lower(db.func.coalesce(Cotizacion.responsable, "")) == responsable
        )

    asignado_a = (asignado_a or "").strip()
    if asignado_a:
        try:
            asignado_usuario_id = int(asignado_a)
        except ValueError:
            asignado_usuario_id = 0
        q = q.filter(_cotizacion_asignado_usuario_id_expr() == asignado_usuario_id)

    especialidad = (especialidad or "").strip().lower()
    if especialidad:
        q = q.filter(
            db.func.lower(db.func.coalesce(Cotizacion.especialidad, "")) == especialidad
        )

    especialidad_descripcion = (especialidad_descripcion or "").strip().lower()
    if especialidad_descripcion:
        q = q.filter(
            db.func.lower(db.func.coalesce(Cotizacion.especialidad_descripcion, "")).like(
                f"%{especialidad_descripcion}%"
            )
        )

    cliente = (cliente or "").strip().lower()
    if cliente:
        pattern = f"%{cliente}%"
        q = q.filter(or_(
            db.func.lower(db.func.coalesce(Cliente.nombre_cliente, "")).like(pattern),
            db.func.lower(db.func.coalesce(Cliente.empresa, "")).like(pattern),
            db.func.lower(db.func.coalesce(Cotizacion.proyecto, "")).like(pattern),
            db.func.lower(db.func.coalesce(Cotizacion.especialidad, "")).like(pattern),
        ))

    proyecto = (proyecto or "").strip().lower()
    if proyecto:
        q = q.filter(
            db.func.lower(db.func.trim(db.func.coalesce(Cotizacion.proyecto, ""))) == proyecto
        )

    return q

def _apply_dashboard_bandeja(q, bandeja: str):
    bandeja = (bandeja or "").strip().lower()
    if not can_manage_quote_assignments() or bandeja not in {"mis", "sin_asignar", "vencidas", "hoy", "proximas"}:
        return q
    inicio_hoy = now_cdmx_naive().replace(hour=0, minute=0, second=0, microsecond=0)
    fin_hoy = inicio_hoy + timedelta(days=1)
    if bandeja == "mis":
        return q.filter(Cotizacion.responsable_usuario_id == current_user.id)
    if bandeja == "sin_asignar":
        return q.filter(Cotizacion.responsable_usuario_id.is_(None))
    if bandeja == "vencidas":
        return q.filter(Cotizacion.proximo_seguimiento < inicio_hoy)
    if bandeja == "hoy":
        return q.filter(
            Cotizacion.proximo_seguimiento >= inicio_hoy,
            Cotizacion.proximo_seguimiento < fin_hoy,
        )
    return q.filter(Cotizacion.proximo_seguimiento >= fin_hoy)


USD_MXN_RATE_URL = "https://api.frankfurter.dev/v2/rates?base=USD&quotes=MXN"
_usd_mxn_rate_cache = {
    "requested_date": "",
    "published_date": "",
    "rate": None,
    "source": "",
}
_usd_mxn_rate_lock = threading.Lock()


def _get_usd_mxn_exchange_rate():
    """Obtiene una tasa USD/MXN diaria y conserva la última respuesta válida."""
    today = now_cdmx_naive().date().isoformat()
    override = app.config.get("USD_MXN_RATE_OVERRIDE") or os.getenv("USD_MXN_RATE_OVERRIDE")
    if override not in (None, ""):
        try:
            override_rate = float(override)
            if override_rate > 0:
                return {
                    "rate": override_rate,
                    "date": today,
                    "source": "Configuración",
                    "is_fallback": False,
                }
        except (TypeError, ValueError):
            pass

    if (
        _usd_mxn_rate_cache["requested_date"] == today
        and float(_usd_mxn_rate_cache["rate"] or 0) > 0
    ):
        return {
            "rate": float(_usd_mxn_rate_cache["rate"]),
            "date": _usd_mxn_rate_cache["published_date"],
            "source": _usd_mxn_rate_cache["source"],
            "is_fallback": False,
        }

    with _usd_mxn_rate_lock:
        if (
            _usd_mxn_rate_cache["requested_date"] == today
            and float(_usd_mxn_rate_cache["rate"] or 0) > 0
        ):
            return {
                "rate": float(_usd_mxn_rate_cache["rate"]),
                "date": _usd_mxn_rate_cache["published_date"],
                "source": _usd_mxn_rate_cache["source"],
                "is_fallback": False,
            }

        try:
            response = requests.get(USD_MXN_RATE_URL, timeout=5)
            response.raise_for_status()
            payload = response.json()
            item = payload[0] if isinstance(payload, list) and payload else {}
            rate = float(item.get("rate") or 0)
            published_date = str(item.get("date") or today)
            if rate <= 0:
                raise ValueError("La fuente devolvió una tasa USD/MXN inválida")
            _usd_mxn_rate_cache.update({
                "requested_date": today,
                "published_date": published_date,
                "rate": rate,
                "source": "Frankfurter",
            })
            return {
                "rate": rate,
                "date": published_date,
                "source": "Frankfurter",
                "is_fallback": False,
            }
        except Exception as exc:
            logging.getLogger(__name__).warning(
                "No se pudo actualizar el tipo de cambio USD/MXN: %s",
                exc,
            )

        cached_rate = float(_usd_mxn_rate_cache["rate"] or 0)
        if cached_rate > 0:
            return {
                "rate": cached_rate,
                "date": _usd_mxn_rate_cache["published_date"] or today,
                "source": f"{_usd_mxn_rate_cache['source'] or 'Caché'} (ultima tasa disponible)",
                "is_fallback": True,
            }

        try:
            fallback_rate = float(os.getenv("USD_MXN_FALLBACK_RATE", "18.00"))
        except ValueError:
            fallback_rate = 18.0
        return {
            "rate": fallback_rate if fallback_rate > 0 else 18.0,
            "date": today,
            "source": "Tasa de respaldo",
            "is_fallback": True,
        }


def _dashboard_metric_set(*, region="", bandeja="", vista="todos", **filters):
    """Calcula los cuatro indicadores del dashboard para un alcance regional."""
    quote_query = _apply_dashboard_bandeja(
        _build_dashboard_cotizaciones_query(region=region, vista=vista, **filters),
        bandeja,
    )
    active_query = _apply_dashboard_bandeja(
        _build_dashboard_cotizaciones_query(region=region, vista="activas", **filters),
        bandeja,
    )

    quote_ids = quote_query.with_entities(Cotizacion.id).subquery()
    total_conceptos = (
        db.session.query(db.func.count(CotizacionDetalle.id))
        .filter(CotizacionDetalle.cotizacion_id.in_(db.select(quote_ids.c.id)))
        .scalar()
        or 0
    )
    total_importe = (
        active_query.with_entities(db.func.coalesce(db.func.sum(Cotizacion.total), 0)).scalar()
        or 0
    )

    # El histórico conserva su alcance original: no depende de los filtros del
    # listado e incluye cotizaciones rechazadas y perdidas.
    historical_query = _build_dashboard_cotizaciones_query(region=region, vista="historico")
    total_importe_historico = (
        historical_query.with_entities(db.func.coalesce(db.func.sum(Cotizacion.total), 0)).scalar()
        or 0
    )

    return {
        "total_importe": float(total_importe),
        "total_cotizaciones": int(quote_query.count()),
        "total_conceptos": int(total_conceptos),
        "total_importe_historico": float(total_importe_historico),
        "total_cotizaciones_historico": int(historical_query.count()),
    }


def _build_dashboard_summary(*, bandeja="", vista="todos", **filters):
    """Devuelve México en MXN, LATAM/USA en USD y el general convertido a MXN."""
    regions = {
        region: _dashboard_metric_set(
            region=region,
            bandeja=bandeja,
            vista=vista,
            **filters,
        )
        for region in REGIONES_COTIZACION
    }
    exchange_rate = _get_usd_mxn_exchange_rate()
    usd_mxn_rate = float(exchange_rate["rate"])
    mexico = regions["MÉXICO"]
    usd_regions = (regions["LATAM"], regions["USA"])
    general = {
        "total_importe": float(mexico["total_importe"]) + sum(
            float(metrics["total_importe"]) for metrics in usd_regions
        ) * usd_mxn_rate,
        "total_cotizaciones": sum(
            int(metrics["total_cotizaciones"]) for metrics in regions.values()
        ),
        "total_conceptos": sum(
            int(metrics["total_conceptos"]) for metrics in regions.values()
        ),
        "total_importe_historico": float(mexico["total_importe_historico"]) + sum(
            float(metrics["total_importe_historico"]) for metrics in usd_regions
        ) * usd_mxn_rate,
        "total_cotizaciones_historico": sum(
            int(metrics["total_cotizaciones_historico"]) for metrics in regions.values()
        ),
        "currency": "MXN",
    }
    return {
        "general": general,
        "regions": regions,
        "exchange_rate": exchange_rate,
    }

def _cotizaciones_base_query():
    q = Cotizacion.query.outerjoin(Cliente, Cotizacion.cliente_id == Cliente.id)
    q = q.filter(Cotizacion.eliminada_en.is_(None))
    if is_demo_user():
        q = q.filter(Cotizacion.responsable_usuario_id == current_user.id)
    elif not is_admin() and not can_manage_quote_assignments():
        q = q.filter(Cotizacion.responsable == responsable_actual())
    return q

def _cotizaciones_activas_query():
    return Cotizacion.query.filter(Cotizacion.eliminada_en.is_(None))


def _cotizacion_asignado_usuario_id_expr():
    """Usuario de la última asignación; respalda asignaciones nuevas sin historial."""
    ultima_asignacion = (
        db.session.query(CotizacionAsignacion.usuario_nuevo_id)
        .filter(CotizacionAsignacion.cotizacion_id == Cotizacion.id)
        .order_by(CotizacionAsignacion.asignado_en.desc(), CotizacionAsignacion.id.desc())
        .limit(1)
        .correlate(Cotizacion)
        .scalar_subquery()
    )
    return db.func.coalesce(
        ultima_asignacion,
        case(
            (Cotizacion.asignado_en.isnot(None), Cotizacion.responsable_usuario_id),
            else_=None,
        ),
    )


def _cotizaciones_asignadas_a_usuario_query(usuario: Usuario):
    """Seguimientos asignados expresamente desde el dashboard a este usuario."""
    return _cotizaciones_activas_query().filter(
        _cotizacion_asignado_usuario_id_expr() == usuario.id,
    )

def _cotizacion_activa_or_404(cot_id: int) -> Cotizacion:
    return _cotizaciones_activas_query().filter(Cotizacion.id == cot_id).first_or_404()

def _soft_delete_cotizacion(cot: Cotizacion) -> None:
    now = now_cdmx_naive()
    cot.eliminada_en = now
    cot.eliminada_por = responsable_actual() or "Sistema"
    cot.eliminacion_definitiva_en = now + timedelta(days=COTIZACION_TRASH_RETENTION_DAYS)

def _restore_cotizacion(cot: Cotizacion) -> None:
    cot.eliminada_en = None
    cot.eliminada_por = None
    cot.eliminacion_definitiva_en = None

def _purge_expired_cotizacion_trash() -> int:
    cutoff = now_cdmx_naive() - timedelta(days=COTIZACION_TRASH_RETENTION_DAYS)
    expired = Cotizacion.query.filter(Cotizacion.eliminada_en.isnot(None), Cotizacion.eliminada_en <= cutoff).all()
    for cot in expired:
        for detalle in list(cot.detalles):
            db.session.delete(detalle)
        db.session.delete(cot)
    if expired:
        db.session.commit()
    return len(expired)

with app.app_context():
    try:
        purged = _purge_expired_cotizacion_trash()
        if purged:
            print(f"🧹 Cotizaciones purgadas de papelera: {purged}")
    except Exception as e:
        print("⚠️ purge cotizaciones papelera:", e)

def _project_label_expr():
    return db.func.coalesce(
        db.func.nullif(db.func.trim(Cotizacion.proyecto), ""),
        "Sin proyecto",
    )

def _project_key_expr():
    return db.func.coalesce(
        db.func.nullif(db.func.lower(db.func.trim(Cotizacion.proyecto)), ""),
        "sin proyecto",
    )

def _project_display_expr():
    return db.func.coalesce(
        db.func.nullif(db.func.min(db.func.nullif(db.func.trim(Cotizacion.proyecto), "")), ""),
        "Sin proyecto",
    )

def _known_project_names(limit: int = 100) -> list[str]:
    names: dict[str, str] = {}

    def add(value: str | None) -> None:
        value = (value or "").strip()
        if not value or value.lower() == "sin proyecto":
            return
        names.setdefault(value.lower(), value)

    try:
        # `proyecto` was added after the original quotations schema. Keep the
        # editor available while an older deployment is still being migrated.
        with db.session.begin_nested():
            key_expr = _project_key_expr()
            name_expr = _project_display_expr()
            rows = (
                _cotizaciones_base_query()
                .with_entities(key_expr.label("key"), name_expr.label("proyecto"))
                .group_by(key_expr)
                .order_by(name_expr.asc())
                .limit(limit)
                .all()
            )
        for row in rows:
            add(row.proyecto)
    except Exception:
        pass

    for model in (ComprobacionGasto, SolicitudRecurso, MovimientoFinanciero):
        try:
            # Estas fuentes son opcionales y pueden estar pendientes de migración
            # durante un despliegue. El SAVEPOINT evita que una tabla/columna
            # ausente deje abortada la transacción completa de la petición.
            with db.session.begin_nested():
                rows = (
                    db.session.query(model.proyecto)
                    .filter(model.proyecto.isnot(None), db.func.trim(model.proyecto) != "")
                    .distinct()
                    .limit(limit)
                    .all()
                )
            for row in rows:
                add(row[0])
        except Exception:
            continue

    return sorted(names.values(), key=str.lower)[:limit]

def _especialidad_folio_codigo(especialidad: Optional[str]) -> str:
    normalized = unicodedata.normalize("NFKD", str(especialidad or ""))
    letters = re.sub(r"[^A-Z]", "", "".join(
        char for char in normalized if not unicodedata.combining(char)
    ).upper())
    return (letters[:3] or "GEN").ljust(3, "X")


def _folio_con_especialidad(folio: Optional[str], especialidad: Optional[str]) -> str:
    current = (folio or "").strip().upper()
    match = re.fullmatch(r"PTCH-(?:[A-Z]{3}-)?(\d{4,14})", current)
    if not match:
        return current
    return f"PTCH-{_especialidad_folio_codigo(especialidad)}-{match.group(1)}"


def generar_folio(especialidad: Optional[str] = None) -> str:
    prefix = f"PTCH-{_especialidad_folio_codigo(especialidad)}-"
    maxn = 0
    rows = db.session.execute(text("SELECT folio FROM cotizacion WHERE folio LIKE 'PTCH-%'")).fetchall()
    for (folio,) in rows:
        m = re.fullmatch(r"PTCH-(?:[A-Z]{3}-)?(\d{4})", str(folio or "").strip().upper())
        if m:
            n = int(m.group(1))
            maxn = max(maxn, n)
    for i in range(1, 11):
        cand = f"{prefix}{maxn+i:04d}"
        exists = db.session.execute(text("SELECT 1 FROM cotizacion WHERE folio=:f LIMIT 1"), {"f": cand}).fetchone()
        if not exists:
            return cand
    return f"{prefix}{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"

def fmt(n: float) -> float:
    try:
        return round(float(n or 0), 2)
    except Exception:
        return 0.0

def parse_float(v, default=0.0) -> float:
    try:
        if v is None or v == "":
            return default
        if isinstance(v, (int, float)):
            return float(v)
        s = str(v).replace("$", "").replace(",", "").strip()
        return float(s) if s else default
    except Exception:
        return default


def _cotizacion_snapshot(cot):
    cliente = cot.cliente
    return {
        "folio": cot.folio, "fecha": cot.fecha.isoformat() if cot.fecha else None,
        "cliente": {key: getattr(cliente, key, None) for key in ("nombre_cliente", "empresa", "correo", "telefono", "direccion", "rfc")},
        "encabezado": {key: getattr(cot, key, None) for key in ("estatus", "estatus_aprobacion", "region", "especialidad", "especialidad_descripcion", "proyecto", "ciudad_trabajo", "moneda", "notas")},
        "totales": {key: float(getattr(cot, key, 0) or 0) for key in ("subtotal", "descuento_total", "iva_porc", "iva_monto", "total")},
        "detalles": [{
            "concepto_id": d.concepto_id, "nombre_concepto": d.nombre_concepto, "unidad": d.unidad,
            "cantidad": float(d.cantidad or 0), "precio_unitario": float(d.precio_unitario or 0),
            "capitulo": d.capitulo, "sistema": d.sistema, "descripcion": d.descripcion,
            "subtotal": float(d.subtotal or 0), "origen": d.origen,
        } for d in cot.detalles],
    }


def _snapshot_changes(previous, current):
    changes = []
    labels = {"cliente.nombre_cliente": "Cliente", "cliente.empresa": "Empresa", "encabezado.region": "Región", "encabezado.proyecto": "Proyecto",
              "encabezado.especialidad": "Especialidad", "encabezado.ciudad_trabajo": "Ciudad", "encabezado.moneda": "Moneda",
              "encabezado.notas": "Condiciones", "encabezado.estatus": "Seguimiento", "encabezado.estatus_aprobacion": "Aprobación",
              "totales.subtotal": "Subtotal", "totales.descuento_total": "Descuento", "totales.iva_monto": "IVA", "totales.total": "Total"}
    for path, label in labels.items():
        section, key = path.split(".")
        old, new = previous.get(section, {}).get(key), current.get(section, {}).get(key)
        if old != new:
            changes.append({"tipo": "campo", "campo": label, "anterior": old, "nuevo": new})
    old_items, new_items = previous.get("detalles", []), current.get("detalles", [])
    for idx in range(max(len(old_items), len(new_items))):
        old = old_items[idx] if idx < len(old_items) else None
        new = new_items[idx] if idx < len(new_items) else None
        if old is None: changes.append({"tipo": "agregado", "campo": new.get("nombre_concepto"), "anterior": None, "nuevo": new})
        elif new is None: changes.append({"tipo": "eliminado", "campo": old.get("nombre_concepto"), "anterior": old, "nuevo": None})
        elif old != new: changes.append({"tipo": "modificado", "campo": new.get("nombre_concepto") or old.get("nombre_concepto"), "anterior": old, "nuevo": new})
    return changes


def _create_cotizacion_version(cot, motivo, snapshot=None, force=False):
    snapshot = snapshot or _cotizacion_snapshot(cot)
    latest = CotizacionVersion.query.filter_by(cotizacion_id=cot.id).order_by(CotizacionVersion.numero_version.desc()).first()
    changes = _snapshot_changes(json.loads(latest.snapshot_json), snapshot) if latest else []
    if latest and not changes and not force:
        return None
    version = CotizacionVersion(
        cotizacion_id=cot.id, numero_version=(latest.numero_version + 1 if latest else 0),
        creada_por_usuario_id=getattr(current_user, "id", None), creada_por=responsable_actual() or "Sistema",
        motivo_cambio=(motivo or "Actualización de cotización").strip()[:500], resumen_cambios=json.dumps(changes, ensure_ascii=False),
        snapshot_json=json.dumps(snapshot, ensure_ascii=False), subtotal=snapshot["totales"]["subtotal"],
        descuento_total=snapshot["totales"]["descuento_total"], iva_monto=snapshot["totales"]["iva_monto"],
        total=snapshot["totales"]["total"], moneda=snapshot["encabezado"].get("moneda") or "MXN")
    db.session.add(version); db.session.flush()
    return version


def _ensure_initial_cotizacion_version(cot):
    version = CotizacionVersion.query.filter_by(cotizacion_id=cot.id).order_by(CotizacionVersion.numero_version).first()
    if version: return version
    version = _create_cotizacion_version(cot, "Versión inicial", force=True)
    version.creada_en = cot.fecha or now_cdmx_naive(); version.creada_por = cot.responsable or version.creada_por
    if cot.last_whatsapp_at:
        version.es_version_enviada = True; version.enviada_en = cot.last_whatsapp_at
    return version


def parse_int(v, default=0):
    try:
        if v is None or v == "":
            return default
        if isinstance(v, int):
            return v
        if isinstance(v, float):
            return int(v)
        s = str(v).strip()
        return int(float(s)) if s else default
    except Exception:
        return default


def _safe_detalle_kwargs(**kwargs):
    valid = set(getattr(CotizacionDetalle, "__table__").columns.keys())
    return {k: v for k, v in kwargs.items() if k in valid}


def _truncate_pdf_text(value, limit=90):
    text = str(value or "").strip()
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 3)].rstrip() + "..."


def parse_datetime_flexible(v) -> Optional[datetime]:
    if v in (None, ""):
        return None
    if isinstance(v, datetime):
        return v
    raw = str(v).strip()
    if not raw:
        return None
    candidates = [raw, raw.replace("Z", "+00:00"), raw + " 00:00:00"]
    formats = [
        "%Y-%m-%d",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d %H:%M:%S",
        "%d/%m/%Y",
        "%d/%m/%Y %H:%M",
        "%d/%m/%Y %H:%M:%S",
    ]
    for cand in candidates:
        try:
            return datetime.fromisoformat(cand)
        except Exception:
            pass
        for fmt_s in formats:
            try:
                return datetime.strptime(cand, fmt_s)
            except Exception:
                continue
    return None


def _append_note(base: Optional[str], extra: Optional[str]) -> Optional[str]:
    b = (base or "").strip()
    e = (extra or "").strip()
    if not e:
        return b or None
    return f"{b}\n{e}".strip() if b else e


def sample_import_payload() -> dict:
    return {
        "folio": "COT-2026-02-026-2",
        "fecha": "2026-02-26",
        "estatus": "EN REVISIÓN",
        "region": "MÉXICO",
        "responsable": responsable_actual() or "",
        "cliente": {
            "nombre_cliente": "Ing. Adriana Vazquez / Ing. Karla Reyes",
            "empresa": "GIA",
            "correo": "",
            "telefono": "",
            "direccion": "Oracle, Guadalajara",
            "rfc": ""
        },
        "zona": "",
        "iva_porc": 16,
        "notas": "Importada desde cotizacion externa.\nVigencia de la cotizacion: 30 dias.\nAnticipo: 50%.\nEl precio se respeta siempre que se haga el trabajo total en aplicacion continua.\nEl precio no respeta siempre que las areas no sean continuas.\nSe requiere muestreo de tablero de 150 cm a 150 cm por ejecucion que impide la instalacion del sistema.\nEsperando contar con su preferencia me despido y quedo a sus apreciables ordenes.",
        "items": [
            {
                "nombre_concepto": "Suministro y aplicacion de sistema impermeable de curado rapido sobre superficie de concreto",
                "unidad": "m2",
                "cantidad": 880,
                "precio_unitario": 1907.69,
                "sistema": "TREMPROOF JARDIN",
                "descripcion": "Incluye: preparacion de superficie por medios manual mecanicos hasta alcanzar perfil de anclaje; limpieza y sello de juntas con sellador de poliuretano flexible; aplicacion de Tremproof 250 GC; aplicacion de Vapor Barrier; trazo, corte y colocacion de Eucodrain H15P Geotextil; incluye material, equipos, herramienta y personal altamente especializado."
            }
        ]
    }


def _normalize_text_for_match(value: str) -> str:
    raw = str(value or "")
    normalized = unicodedata.normalize("NFKD", raw)
    return "".join(ch for ch in normalized if not unicodedata.combining(ch)).lower().strip()


def _clean_pdf_text(value: str) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip()


def _extract_pdf_text_and_tables(pdf_bytes: bytes) -> tuple[str, list[list[list[str]]]]:
    try:
        import pdfplumber
    except Exception as e:
        raise ValueError("El servidor no tiene habilitada la lectura de PDFs. Instala las dependencias del proyecto.") from e

    text_parts: list[str] = []
    tables: list[list[list[str]]] = []
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        for page in pdf.pages:
            page_text = page.extract_text() or ""
            if page_text.strip():
                text_parts.append(page_text)
            for table in page.extract_tables() or []:
                normalized_rows = []
                for row in table or []:
                    cells = [_clean_pdf_text(cell) for cell in (row or [])]
                    if any(cells):
                        normalized_rows.append(cells)
                if normalized_rows:
                    tables.append(normalized_rows)

    full_text = "\n".join(text_parts).strip()
    if not full_text:
        raise ValueError("No se pudo extraer texto legible del PDF.")
    return full_text, tables


def _extract_prefixed_line(text: str, prefix: str) -> str:
    prefix_norm = _normalize_text_for_match(prefix)
    for line in text.splitlines():
        clean = line.strip()
        if not clean:
            continue
        norm = _normalize_text_for_match(clean)
        if norm.startswith(prefix_norm):
            parts = clean.split(":", 1)
            return parts[1].strip() if len(parts) > 1 else clean
    return ""


def _parse_spanish_date_from_pdf(text: str) -> Optional[datetime]:
    match = re.search(r"Ciudad de Mexico a\s+(\d{1,2})\s+de\s+([a-z]+)\s+de\s+(\d{4})", _normalize_text_for_match(text), re.IGNORECASE)
    if not match:
        return None

    months = {
        "enero": 1,
        "febrero": 2,
        "marzo": 3,
        "abril": 4,
        "mayo": 5,
        "junio": 6,
        "julio": 7,
        "agosto": 8,
        "septiembre": 9,
        "setiembre": 9,
        "octubre": 10,
        "noviembre": 11,
        "diciembre": 12,
    }
    day = int(match.group(1))
    month_name = _normalize_text_for_match(match.group(2))
    month = months.get(month_name)
    year = int(match.group(3))
    if not month:
        return None
    return datetime(year, month, day)


def _parse_pdf_currency(value: str) -> float:
    match = re.search(r"([\d,]+\.\d{1,2})", str(value or ""))
    return parse_float(match.group(1), 0.0) if match else 0.0


def _parse_pdf_quantity_and_unit(value: str) -> tuple[float, str]:
    raw = str(value or "").replace(",", "")
    match = re.search(r"([\d.]+)\s*([A-Za-z0-9/]+)?", raw)
    if not match:
        return 0.0, ""
    quantity = parse_float(match.group(1), 0.0)
    unit = (match.group(2) or "").strip()
    unit = unit.replace("?", "2")
    return quantity, unit.lower()


def _build_concept_name(system: str, description: str) -> str:
    base = re.split(r"incluye\s*:", description, maxsplit=1, flags=re.IGNORECASE)[0].strip(" .;:-")
    if len(base) >= 12:
        return base[:220]
    return (system or description or "Concepto importado")[:220]


def _extract_items_from_sistema_descripcion_pdf_text(text: str) -> list[dict]:
    lines = [_clean_pdf_text(line) for line in (text or "").splitlines() if _clean_pdf_text(line)]
    if not lines:
        return []

    def is_header_or_footer(value: str) -> bool:
        norm = _normalize_text_for_match(value)
        return any(
            norm.startswith(prefix)
            for prefix in (
                "folio:",
                "campos eliseos",
                "telefonos",
                "www.poliutech.com",
                "empresa 100% mexicana",
                "ciudad de mexico a",
                "atte.",
                "ing.",
                "director general",
                "sistema descripcion unidad cantidad p. unitario importe",
                "condiciones comerciales",
            )
        )

    def is_unit_line(value: str) -> bool:
        return _normalize_text_for_match(value) in {"m2", "m 2", "m?"}

    def is_numeric_line(value: str) -> bool:
        return bool(re.fullmatch(r"[\d,.]+", value.strip()))

    def is_money_line(value: str) -> bool:
        return bool(re.fullmatch(r"\$\s*[\d,]+\.\d{1,2}", value.strip()))

    def parse_inline_values(value: str):
        match = re.search(r"(?i)(m2|m?|m\s*2)\s+([\d,.]+)\s+\$\s*([\d,]+\.\d{1,2})\s+\$\s*([\d,]+\.\d{2})", value)
        if not match:
            return None
        return {
            "unidad": "m2",
            "cantidad": parse_float(match.group(2), 0.0),
            "precio_unitario": parse_float(match.group(3), 0.0),
            "subtotal_pdf": parse_float(match.group(4), 0.0),
        }

    def is_system_like(value: str) -> bool:
        s = value.strip()
        if len(s) > 40:
            return False
        letters = [ch for ch in s if ch.isalpha()]
        if not letters:
            return False
        upper_ratio = sum(1 for ch in letters if ch.isupper()) / max(len(letters), 1)
        return upper_ratio >= 0.75

    start_idx = 0
    for idx, line in enumerate(lines):
        norm = _normalize_text_for_match(line)
        if norm.startswith("sistema descripcion unidad cantidad"):
            start_idx = idx + 1
            break

    items = []
    chunk = []
    i = start_idx
    while i < len(lines):
        line = lines[i]
        norm = _normalize_text_for_match(line)
        if norm.startswith(("subtotal", "iva", "total", "condiciones comerciales")):
            break
        if is_header_or_footer(line):
            i += 1
            continue

        parsed = parse_inline_values(line)
        if parsed is None and is_unit_line(line):
            unidad = "m2"
            j = i + 1
            while j < len(lines) and is_header_or_footer(lines[j]):
                j += 1
            if j < len(lines) and is_numeric_line(lines[j]):
                cantidad = parse_float(lines[j], 0.0)
                j += 1
                while j < len(lines) and is_header_or_footer(lines[j]):
                    j += 1
                if j < len(lines) and is_money_line(lines[j]):
                    precio = parse_float(lines[j], 0.0)
                    j += 1
                    while j < len(lines) and is_header_or_footer(lines[j]):
                        j += 1
                    if j < len(lines) and is_money_line(lines[j]):
                        subtotal = parse_float(lines[j], 0.0)
                        parsed = {
                            "unidad": unidad,
                            "cantidad": cantidad,
                            "precio_unitario": precio,
                            "subtotal_pdf": subtotal,
                        }
                        i = j
        if parsed is not None:
            parts = [part for part in chunk if not is_header_or_footer(part)]
            system_lines = []
            description_lines = []
            seen_description = False
            for part in parts:
                if not seen_description and is_system_like(part):
                    system_lines.append(part)
                else:
                    seen_description = True
                    description_lines.append(part)
            if not description_lines and system_lines:
                description_lines = system_lines[:]
                system_lines = []
            descripcion = " ".join(description_lines).strip()
            sistema = " ".join(system_lines).strip() or None
            if descripcion and parsed["cantidad"] > 0 and parsed["precio_unitario"] > 0:
                items.append({
                    "nombre_concepto": descripcion,
                    "unidad": parsed["unidad"],
                    "cantidad": parsed["cantidad"],
                    "precio_unitario": parsed["precio_unitario"],
                    "sistema": sistema,
                    "descripcion": descripcion,
                    "subtotal_pdf": parsed["subtotal_pdf"],
                })
            chunk = []
            i += 1
            continue

        chunk.append(line)
        i += 1

    return items


def _extract_items_from_pdf_tables(tables: list[list[list[str]]]) -> list[dict]:
    def find_column_indexes(header_cells: list[str], aliases: dict[str, tuple[str, ...]]) -> dict[str, int]:
        normalized = [_normalize_text_for_match(cell) for cell in header_cells]
        indexes: dict[str, int] = {}
        for field, options in aliases.items():
            for idx, cell in enumerate(normalized):
                if any(option in cell for option in options):
                    indexes[field] = idx
                    break
        return indexes

    def get_cell(cells: list[str], index_map: dict[str, int], field: str) -> str:
        idx = index_map.get(field)
        if idx is None or idx >= len(cells):
            return ""
        return cells[idx]

    def extract_money_values(cells: list[str]) -> list[float]:
        values = []
        for cell in cells:
            cell_text = str(cell or "")
            if "$" not in cell_text:
                continue
            amount = _parse_pdf_currency(cell_text)
            if amount > 0:
                values.append(amount)
        return values

    def append_continuation(target: dict, extra_text: str) -> None:
        extra = _clean_pdf_text(extra_text)
        if not extra:
            return
        current_name = _clean_pdf_text(target.get("nombre_concepto") or "")
        current_desc = _clean_pdf_text(target.get("descripcion") or current_name)
        target["nombre_concepto"] = _clean_pdf_text(f"{current_name} {extra}")
        target["descripcion"] = _clean_pdf_text(f"{current_desc} {extra}")

    aliases_variants = [
        {
            "concepto": ("concepto", "descripcion del trabajo", "descripcion"),
            "unidad": ("unidad", "uni.", "area / unidad", "area", "?rea / unidad"),
            "cantidad": ("cantidad",),
            "precio_unitario": ("p.u.", "p. unitario", "precio unitario", "p unitario"),
            "importe": ("importe", "subtotal"),
            "sistema": ("sistema",),
            "codigo": ("codigo", "c?digo"),
        },
    ]

    items: list[dict] = []
    active_header_map: dict[str, int] | None = None

    for table in tables:
        if not table:
            continue

        header_row = None
        header_map = None
        for row in table[:4]:
            cells = [_clean_pdf_text(cell) for cell in row]
            if len(cells) < 4:
                continue
            for aliases in aliases_variants:
                indexes = find_column_indexes(cells, aliases)
                has_amounts = "precio_unitario" in indexes and "importe" in indexes
                has_shape = (
                    ("concepto" in indexes or "sistema" in indexes)
                    and has_amounts
                    and ("cantidad" in indexes or "unidad" in indexes)
                )
                if has_shape:
                    header_row = row
                    header_map = indexes
                    break
            if header_map:
                break

        if header_map:
            active_header_map = header_map
            start_index = table.index(header_row) + 1
        elif active_header_map:
            header_map = active_header_map
            start_index = 0
        else:
            continue

        for row in table[start_index:]:
            cells = [_clean_pdf_text(cell) for cell in row]
            if not any(cells):
                continue

            row_norm = _normalize_text_for_match(" ".join(cells))
            if row_norm.startswith(("subtotal", "iva", "total", "condiciones comerciales")):
                break

            concepto = get_cell(cells, header_map, "concepto")
            sistema = get_cell(cells, header_map, "sistema")
            unidad_cell = get_cell(cells, header_map, "unidad")
            cantidad_cell = get_cell(cells, header_map, "cantidad")
            precio_cell = get_cell(cells, header_map, "precio_unitario")
            importe_cell = get_cell(cells, header_map, "importe")

            cantidad = parse_float(cantidad_cell, 0.0) if cantidad_cell else 0.0
            unidad = ""
            if unidad_cell:
                parsed_qty, parsed_unit = _parse_pdf_quantity_and_unit(unidad_cell)
                if cantidad <= 0 and parsed_qty > 0:
                    cantidad = parsed_qty
                unidad = parsed_unit or unidad_cell.strip()

            money_values = extract_money_values(cells)
            precio_unitario = _parse_pdf_currency(precio_cell)
            subtotal_pdf = _parse_pdf_currency(importe_cell)
            if precio_unitario <= 0 and money_values:
                precio_unitario = money_values[0]
            if subtotal_pdf <= 0 and len(money_values) >= 2:
                subtotal_pdf = money_values[-1]

            if cantidad <= 0 or precio_unitario <= 0:
                continuation_bits = []
                for idx, cell in enumerate(cells):
                    if not cell:
                        continue
                    if idx == header_map.get("codigo"):
                        continue
                    if idx == header_map.get("unidad"):
                        continue
                    if idx == header_map.get("cantidad"):
                        continue
                    if idx == header_map.get("precio_unitario"):
                        continue
                    if idx == header_map.get("importe"):
                        continue
                    continuation_bits.append(cell)
                continuation_text = " ".join(bit for bit in continuation_bits if bit)
                if items and continuation_text and not row_norm.startswith(("subtotal", "iva", "total")):
                    append_continuation(items[-1], continuation_text)
                continue

            if not concepto and not sistema:
                continue

            descripcion = concepto or sistema
            items.append({
                "nombre_concepto": concepto or _build_concept_name(sistema, descripcion),
                "unidad": unidad or "m2",
                "cantidad": cantidad,
                "precio_unitario": precio_unitario,
                "sistema": sistema or None,
                "descripcion": descripcion,
                "subtotal_pdf": subtotal_pdf if subtotal_pdf > 0 else None,
            })

    return items


def _looks_like_partida_numbers_as_quantity(items: list[dict]) -> bool:
    if not items or len(items) < 2:
        return False
    quantities = []
    for item in items:
        try:
            quantities.append(float(item.get("cantidad") or 0))
        except Exception:
            return False
    expected = [float(i) for i in range(1, len(quantities) + 1)]
    return quantities == expected


def _extract_items_from_pdf_text(text: str) -> list[dict]:
    lines = [_clean_pdf_text(line) for line in (text or "").splitlines() if _clean_pdf_text(line)]
    if not lines:
        return []

    def is_code_line(value: str) -> bool:
        return bool(re.fullmatch(r"\d{2}", value.strip()))

    def is_unit_line(value: str) -> bool:
        return _normalize_text_for_match(value) in {"m2", "m 2", "m?"}

    def is_money_line(value: str) -> bool:
        return bool(re.fullmatch(r"\$\s*[\d,]+\.\d{2}", value.strip()))

    def is_numeric_line(value: str) -> bool:
        return bool(re.fullmatch(r"[\d,.]+", value.strip()))

    def is_header_or_footer(value: str) -> bool:
        norm = _normalize_text_for_match(value)
        return any(
            norm.startswith(prefix)
            for prefix in (
                "campos eliseos",
                "telefonos",
                "www.poliutech.com",
                "empresa 100% mexicana",
                "ciudad de mexico a",
                "atte.",
                "ing.",
                "director general",
                "codigo concepto unidad cantidad p.u. importe",
            )
        )

    start_idx = 0
    for idx, line in enumerate(lines):
        if "codigo" in _normalize_text_for_match(line) and "importe" in _normalize_text_for_match(line):
            start_idx = idx + 1
            break

    items: list[dict] = []
    i = start_idx
    while i < len(lines):
        line = lines[i]
        norm = _normalize_text_for_match(line)
        if norm.startswith("subtotal") or norm.startswith("iva") or norm.startswith("total"):
            break
        if is_header_or_footer(line):
            i += 1
            continue
        if not is_code_line(line):
            i += 1
            continue

        i += 1
        desc_lines: list[str] = []
        while i < len(lines):
            current = lines[i]
            if is_header_or_footer(current):
                i += 1
                continue
            if is_unit_line(current):
                i += 1
                break
            desc_lines.append(current)
            i += 1

        while i < len(lines) and (is_header_or_footer(lines[i]) or not is_numeric_line(lines[i])):
            if is_code_line(lines[i]) or _normalize_text_for_match(lines[i]).startswith(("subtotal", "iva", "total")):
                break
            i += 1
        if i >= len(lines) or not is_numeric_line(lines[i]):
            break
        quantity = parse_float(lines[i], 0.0)
        i += 1

        while i < len(lines) and not is_money_line(lines[i]):
            if is_header_or_footer(lines[i]):
                i += 1
                continue
            break
        if i >= len(lines) or not is_money_line(lines[i]):
            break
        unit_price = _parse_pdf_currency(lines[i])
        i += 1

        while i < len(lines) and not is_money_line(lines[i]):
            if is_header_or_footer(lines[i]):
                i += 1
                continue
            break
        if i >= len(lines) or not is_money_line(lines[i]):
            break
        line_subtotal = _parse_pdf_currency(lines[i])
        i += 1

        continuation: list[str] = []
        while i < len(lines):
            current = lines[i]
            current_norm = _normalize_text_for_match(current)
            if current_norm.startswith(("subtotal", "iva", "total")) or is_code_line(current):
                break
            if is_header_or_footer(current) or is_money_line(current) or is_numeric_line(current) or is_unit_line(current):
                i += 1
                continue
            continuation.append(current)
            i += 1

        description = " ".join(desc_lines + continuation).strip()
        items.append({
            "nombre_concepto": _build_concept_name("", description),
            "unidad": "m2",
            "cantidad": quantity,
            "precio_unitario": unit_price,
            "sistema": None,
            "descripcion": description,
            "subtotal_pdf": line_subtotal,
        })

    return items


def _extract_items_from_pdf_block_regex(text: str) -> list[dict]:
    compact = re.sub(r"\n+", "\n", text or "")
    pattern = re.compile(
        r"(?ms)^\s*(?P<codigo>\d{2})\s+"
        r"(?P<descripcion>.*?)\s+"
        r"(?P<unidad>M2|M\s*2|M?)\s+"
        r"(?P<cantidad>[\d,.]+)\s+"
        r"\$(?P<precio>[\d,]+\.\d{2})\s+"
        r"\$(?P<subtotal>[\d,]+\.\d{2})\s*"
        r"(?=\d{2}\s+|Subtotal\s+\$|IVA\s+\d|Total\s+\$|$)",
    )
    items: list[dict] = []
    for match in pattern.finditer(compact):
        description = _clean_pdf_text(match.group("descripcion"))
        quantity = parse_float(match.group("cantidad"), 0.0)
        unit_price = parse_float(match.group("precio"), 0.0)
        line_subtotal = parse_float(match.group("subtotal"), 0.0)
        if quantity <= 0 or unit_price <= 0 or line_subtotal <= 0:
            continue
        items.append({
            "nombre_concepto": _build_concept_name("", description),
            "unidad": "m2",
            "cantidad": quantity,
            "precio_unitario": unit_price,
            "sistema": None,
            "descripcion": description,
            "subtotal_pdf": line_subtotal,
        })
    return items


def _extract_conditions_from_pdf(text: str) -> str:
    match = re.search(r"CONDICIONES COMERCIALES\s*:(.*?)(?:Esperando contar con su preferencia|Atte\.|Ing\.)", text, re.IGNORECASE | re.DOTALL)
    if not match:
        return ""
    lines = []
    for raw in match.group(1).splitlines():
        clean = raw.strip().lstrip("-?* ").strip()
        if clean:
            lines.append(clean)
    return "\n".join(lines)


def build_import_payload_from_pdf(pdf_bytes: bytes, filename: str, responsable_hint: Optional[str] = None) -> dict:
    text, tables = _extract_pdf_text_and_tables(pdf_bytes)
    normalized_text = _normalize_text_for_match(text)

    # Regla principal: si pdfplumber detecta una tabla con encabezados reconocibles,
    # se respeta el mapeo directo de columnas y no se intenta adivinar.
    items = _extract_items_from_pdf_tables(tables)

    # Fallbacks solo cuando no hubo tabla reconocible.
    if not items:
        if "sistema descripcion unidad cantidad" in normalized_text and "p. unitario" in normalized_text:
            items = _extract_items_from_sistema_descripcion_pdf_text(text)
        elif "codigo" in normalized_text and "cantidad" in normalized_text and "importe" in normalized_text:
            items = _extract_items_from_pdf_text(text)
            if not items:
                items = _extract_items_from_pdf_block_regex(text)
        else:
            items = _extract_items_from_pdf_text(text)
            if not items:
                items = _extract_items_from_pdf_block_regex(text)

    if _looks_like_partida_numbers_as_quantity(items):
        text_items = []
        if "sistema descripcion unidad cantidad" in normalized_text and "p. unitario" in normalized_text:
            text_items = _extract_items_from_sistema_descripcion_pdf_text(text)
        elif "codigo" in normalized_text and "cantidad" in normalized_text and "importe" in normalized_text:
            text_items = _extract_items_from_pdf_text(text)
            if not text_items:
                text_items = _extract_items_from_pdf_block_regex(text)
        if text_items and not _looks_like_partida_numbers_as_quantity(text_items):
            items = text_items

    if not items:
        raise ValueError("No pude identificar conceptos importables dentro del PDF.")

    folio_match = re.search(r"Folio\s*:\s*([A-Z0-9\-]+)", text, re.IGNORECASE)
    folio = folio_match.group(1).strip() if folio_match else None

    fecha = _parse_spanish_date_from_pdf(text) or now_cdmx_naive()
    contacto = _extract_prefixed_line(text, "Con atencion a")
    empresa = _extract_prefixed_line(text, "Empresa")

    ubicacion = ""
    location_match = re.search(r"se realizaran\s+en\s+(.+?)(?:\.|\n)", _normalize_text_for_match(text), re.IGNORECASE)
    if location_match:
        ubicacion = _clean_pdf_text(location_match.group(1))

    iva_porc = 16.0
    iva_pct_match = re.search(r"IVA\s*(\d+(?:\.\d+)?)\s*%", text, re.IGNORECASE)
    if iva_pct_match:
        iva_porc = parse_float(iva_pct_match.group(1), 16.0)

    notas = "Importada desde PDF externo."
    conditions = _extract_conditions_from_pdf(text)
    if conditions:
        notas = _append_note(notas, conditions)

    total_match = re.search(r"Total\s*\$?\s*([\d,]+\.\d{2})", text, re.IGNORECASE)
    if total_match:
        notas = _append_note(notas, f"Total detectado en PDF: ${parse_float(total_match.group(1), 0.0):,.2f}")

    cliente_nombre = contacto or empresa or Path(filename).stem[:120]
    return {
        "folio": folio,
        "fecha": fecha.isoformat(sep=" "),
        "estatus": "0%",
        "region": "MÉXICO",
        "responsable": responsable_hint or "",
        "cliente": {
            "nombre_cliente": cliente_nombre,
            "empresa": empresa or None,
            "correo": None,
            "telefono": None,
            "direccion": ubicacion or None,
            "rfc": None,
        },
        "zona": "",
        "iva_porc": iva_porc,
        "notas": notas,
        "items": items,
    }


def _normalize_import_payload(payload: dict) -> dict:
    if not isinstance(payload, dict):
        raise ValueError("El JSON debe ser un objeto.")

    cliente_in = payload.get("cliente") or {}
    if not isinstance(cliente_in, dict):
        raise ValueError("'cliente' debe ser un objeto.")

    items_in = payload.get("items") or payload.get("conceptos") or payload.get("detalles") or []
    if not isinstance(items_in, list) or not items_in:
        raise ValueError("Debes enviar al menos un concepto en 'items'.")

    cliente = {
        "nombre_cliente": (cliente_in.get("nombre_cliente") or cliente_in.get("cliente") or payload.get("cliente_nombre") or payload.get("cliente") or "").strip(),
        "empresa": (cliente_in.get("empresa") or payload.get("empresa") or "").strip() or None,
        "correo": (cliente_in.get("correo") or payload.get("correo") or "").strip() or None,
        "telefono": (cliente_in.get("telefono") or payload.get("telefono") or "").strip() or None,
        "direccion": (cliente_in.get("direccion") or payload.get("direccion") or "").strip() or None,
        "rfc": (cliente_in.get("rfc") or payload.get("rfc") or "").strip() or None,
    }
    if not cliente["nombre_cliente"]:
        raise ValueError("Falta 'cliente.nombre_cliente'.")

    normalized_items = []
    for idx, item in enumerate(items_in, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"El concepto #{idx} debe ser un objeto.")
        nombre = (item.get("nombre_concepto") or item.get("concepto") or item.get("nombre") or "").strip()
        if not nombre:
            raise ValueError(f"El concepto #{idx} no tiene nombre.")
        normalized_items.append({
            "nombre_concepto": nombre,
            "unidad": (item.get("unidad") or "").strip(),
            "cantidad": parse_float(item.get("cantidad"), 1.0),
            "precio_unitario": parse_float(item.get("precio_unitario", item.get("precio")), 0.0),
            "sistema": (item.get("sistema") or "").strip() or None,
            "descripcion": (item.get("descripcion") or "").strip(),
            "subtotal_pdf": parse_float(item.get("subtotal_pdf", item.get("importe")), 0.0),
        })

    raw_estatus = (payload.get("estatus") or "").strip().upper()
    raw_aprobacion = (payload.get("estatus_aprobacion") or "").strip().upper()
    if raw_estatus in {"APROBADO", "APROBADA", "AUTORIZADO"}:
        raw_aprobacion = "APROBADA"
        raw_estatus = "0%"
    elif raw_estatus in {"RECHAZADO", "RECHAZADA"}:
        raw_aprobacion = "RECHAZADA"
        raw_estatus = "0%"
    elif raw_estatus in {"EN REVISION", "EN REVISIÓN"}:
        raw_aprobacion = "EN REVISIÓN"
        raw_estatus = "0%"
    if raw_aprobacion == "APROBADO" or raw_aprobacion == "AUTORIZADO":
        raw_aprobacion = "APROBADA"
    elif raw_aprobacion == "RECHAZADO":
        raw_aprobacion = "RECHAZADA"
    elif raw_aprobacion == "EN REVISION":
        raw_aprobacion = "EN REVISIÓN"

    return {
        "folio": (payload.get("folio") or payload.get("folio_externo") or "").strip() or None,
        "fecha": parse_datetime_flexible(payload.get("fecha")) or now_cdmx_naive(),
        "estatus": raw_estatus if raw_estatus in VALID_ESTATUS_SEGUIMIENTO else "0%",
        "estatus_aprobacion": raw_aprobacion if raw_aprobacion in VALID_ESTATUS_APROBACION else "EN REVISIÓN",
        "region": normalize_region(payload.get("region")),
        "responsable": (payload.get("responsable") or "").strip() or None,
        "proyecto": (payload.get("proyecto") or payload.get("obra") or "").strip() or None,
        "especialidad": (payload.get("especialidad") or "").strip() or None,
        "cliente": cliente,
        "zona": (payload.get("zona") or "").strip(),
        "iva_porc": parse_float(payload.get("iva_porc"), 16.0),
        "notas": (payload.get("notas") or "").strip() or None,
        "items": normalized_items,
    }


def _find_or_create_cliente_import(cliente_data: dict, responsable_final: Optional[str]) -> Cliente:
    nombre_cliente = (cliente_data.get("nombre_cliente") or "").strip()
    empresa = (cliente_data.get("empresa") or "").strip()

    q = Cliente.query.filter(db.func.lower(Cliente.nombre_cliente) == nombre_cliente.lower())
    if empresa:
        q = q.filter(db.func.lower(Cliente.empresa) == empresa.lower())
    cliente = q.first()
    if cliente:
        return cliente

    cliente = Cliente(
        nombre_cliente=nombre_cliente,
        empresa=empresa or None,
        responsable=responsable_final,
        correo=cliente_data.get("correo"),
        telefono=cliente_data.get("telefono"),
        direccion=cliente_data.get("direccion"),
        rfc=cliente_data.get("rfc"),
    )
    db.session.add(cliente)
    db.session.flush()
    return cliente


def _pick_import_folio(preferred_folio: Optional[str], especialidad: Optional[str] = None) -> str:
    preferred = (preferred_folio or "").strip()
    if re.fullmatch(r"PTCH-[A-Z]{3}-\d{4,14}", preferred.upper()):
        exists = db.session.execute(text("SELECT 1 FROM cotizacion WHERE folio=:f LIMIT 1"), {"f": preferred}).fetchone()
        if not exists:
            return preferred.upper()
    return generar_folio(especialidad)


def import_external_quote_payload(payload: dict, source_label: Optional[str] = None) -> Cotizacion:
    normalized = _normalize_import_payload(payload)
    # En una importación iniciada desde la aplicación, el autor siempre es el
    # usuario autenticado; nunca se confía en un responsable enviado en el archivo.
    responsable_final = responsable_actual() or None
    if not responsable_final:
        abort(403, description="No se pudo identificar al usuario de la sesión.")
    cliente = _find_or_create_cliente_import(normalized["cliente"], responsable_final)

    subtotal = 0.0
    detail_rows = []
    for item in normalized["items"]:
        line_subtotal = fmt(item.get("subtotal_pdf") or (item["cantidad"] * item["precio_unitario"]))
        subtotal += line_subtotal
        detail_rows.append((item, line_subtotal))

    zona = normalized["zona"]
    desc_porc = float({
        "Zona Norte": 10.0,
        "Zona Centro": 5.0,
        "Bajio": 10.0,
        "Zona Sur": 15.0,
        "Frontera": 8.0,
    }.get(zona, 0.0))
    descuento_total = subtotal * (desc_porc / 100.0)
    subtotal_desc = subtotal - descuento_total
    iva_monto = subtotal_desc * (normalized["iva_porc"] / 100.0)
    total = subtotal_desc + iva_monto

    notas = normalized["notas"]
    if source_label:
        notas = _append_note(notas, f"Importada desde: {source_label}")
    if normalized["folio"]:
        notas = _append_note(notas, f"Folio externo original: {normalized['folio']}")
    if zona and desc_porc > 0:
        notas = _append_note(notas, f"Zona: {zona} ({int(desc_porc)}% descuento)")

    cot = Cotizacion(
        folio=_pick_import_folio(normalized["folio"], normalized.get("especialidad")),
        fecha=normalized["fecha"],
        cliente_id=cliente.id,
        estatus=normalized["estatus"],
        estatus_aprobacion=normalized.get("estatus_aprobacion") or "EN REVISIÓN",
        subtotal=fmt(subtotal),
        descuento_total=fmt(descuento_total),
        iva_porc=fmt(normalized["iva_porc"]),
        iva_monto=fmt(iva_monto),
        total=fmt(total),
        notas=notas,
        last_whatsapp_at=None,
        responsable=responsable_final,
        proyecto=normalized["proyecto"],
        especialidad=normalized.get("especialidad"),
        region=normalized["region"],
    )
    db.session.add(cot)
    db.session.flush()

    for item, line_subtotal in detail_rows:
        concepto = Concepto.query.filter_by(nombre_concepto=item["nombre_concepto"]).first()
        if not concepto:
            concepto = Concepto(
                nombre_concepto=item["nombre_concepto"],
                unidad=item["unidad"] or None,
                precio_unitario=item["precio_unitario"],
                descripcion=item["descripcion"] or None,
            )
            db.session.add(concepto)
            db.session.flush()

        det = CotizacionDetalle(
            cotizacion_id=cot.id,
            concepto_id=concepto.id if concepto else None,
            nombre_concepto=item["nombre_concepto"],
            unidad=item["unidad"],
            cantidad=item["cantidad"],
            precio_unitario=item["precio_unitario"],
            sistema=item["sistema"],
            descripcion=item["descripcion"],
            subtotal=line_subtotal,
        )
        db.session.add(det)

    db.session.commit()
    _send_quote_created_notification(cot)
    _send_quote_review_email_safely(cot)
    return cot


def _cotizacion_tiene_facturas(cot_id: int) -> bool:
    """Comprueba el bloqueo sin cargar el modelo completo de facturación.

    Algunos despliegues pueden tener columnas nuevas de ``factura`` pendientes
    de migración. Consultar la relación ``cot.facturas`` selecciona todas esas
    columnas y hacía fallar incluso la pantalla de edición de cotizaciones.
    """
    try:
        with db.session.begin_nested():
            return (
                db.session.query(Factura.id)
                .filter(Factura.cotizacion_id == cot_id)
                .first()
                is not None
            )
    except Exception:
        return False

def money(n: float) -> str:
    try:
        return "${:,.2f}".format(float(n or 0))
    except Exception:
        return "${:,.2f}".format(0)

def normalize_moneda(value: str | None) -> str:
    raw = (value or "").strip().upper()
    if raw in {"USD", "DOLAR", "DOLARES", "DÓLAR", "DÓLARES"}:
        return "USD"
    return "MXN"

def moneda_label(moneda: str | None) -> str:
    return "Dólares (USD)" if normalize_moneda(moneda) == "USD" else "Pesos (MXN)"

def money_currency(n: float, moneda: str | None = None) -> str:
    return f"{money(n)} {normalize_moneda(moneda)}"

def cantidad_en_letra(total: float, moneda: str | None = None) -> str:
    moneda_norm = normalize_moneda(moneda)
    try:
        from num2words import num2words
    except Exception:
        entero = int(total)
        cents = int(round((total - entero) * 100)) % 100
        unidad = "dólares" if moneda_norm == "USD" else "pesos"
        sufijo = "USD" if moneda_norm == "USD" else "M.N."
        return f"Cantidad en letra: {entero} {unidad} {cents:02d}/100 {sufijo}"
    entero = int(total)
    cents = int(round((total - entero) * 100)) % 100
    palabras = num2words(entero, lang="es").strip()
    if palabras.endswith(" uno"):
        palabras = palabras[:-4] + " un"
    if palabras:
        palabras = palabras[0].upper() + palabras[1:]
    unidad = "dólar" if moneda_norm == "USD" and entero == 1 else "dólares" if moneda_norm == "USD" else "peso" if entero == 1 else "pesos"
    sufijo = "USD" if moneda_norm == "USD" else "M.N."
    return f"Cantidad en letra: {palabras} {unidad} {cents:02d}/100 {sufijo}"

def cantidad_en_letra_mn(total: float) -> str:
    return cantidad_en_letra(total, "MXN")

def normalize_whatsapp(number: str) -> str:
    if not number:
        return ""
    n = number.strip()
    if n.startswith("whatsapp:"):
        n = n[len("whatsapp:"):].strip()
    explicit_international = n.startswith("+")
    digits = "".join(ch for ch in n if ch.isdigit())
    if not digits:
        return ""
    # México usa 10 dígitos nacionales. WhatsApp requiere E.164 (+52 + 10 dígitos).
    # También quitamos el antiguo "1" móvil de +521, que ya no forma parte
    # del formato mexicano vigente.
    if len(digits) == 13 and digits.startswith("521"):
        digits = "52" + digits[3:]
    if digits.startswith("52"):
        return f"whatsapp:+{digits}" if len(digits) == 12 else ""
    if explicit_international:
        return f"whatsapp:+{digits}" if 8 <= len(digits) <= 15 else ""
    return f"whatsapp:+52{digits}" if len(digits) == 10 else ""

def can_send_whatsapp() -> bool:
    if WHATSAPP_PROVIDER == "green_api":
        return bool(GREEN_API_ID_INSTANCE and GREEN_API_TOKEN_INSTANCE)
    return bool(
        META_WHATSAPP_ACCESS_TOKEN
        and META_WHATSAPP_PHONE_NUMBER_ID
        and META_WHATSAPP_TEMPLATE_NAME
    )

def _reserve_whatsapp_send_slot() -> None:
    """Limita avisos para que un proceso repetitivo no produzca envíos masivos."""
    cutoff = datetime.utcnow() - timedelta(hours=24)
    with _WHATSAPP_SEND_LOCK:
        _WHATSAPP_SEND_TIMESTAMPS[:] = [
            sent_at for sent_at in _WHATSAPP_SEND_TIMESTAMPS if sent_at >= cutoff
        ]
        if len(_WHATSAPP_SEND_TIMESTAMPS) >= WHATSAPP_DAILY_LIMIT:
            raise RuntimeError(
                f"Límite interno de WhatsApp alcanzado ({WHATSAPP_DAILY_LIMIT} envíos/24 h)."
            )
        _WHATSAPP_SEND_TIMESTAMPS.append(datetime.utcnow())

def _send_whatsapp_green_api(recipient: str, body: str) -> None:
    raw_api_url = GREEN_API_API_URL.strip()
    if not raw_api_url.startswith(("http://", "https://")):
        raw_api_url = f"https://{raw_api_url}"
    parsed_api_url = urlparse(raw_api_url)
    api_base_url = f"{parsed_api_url.scheme}://{parsed_api_url.netloc}".rstrip("/")
    if not parsed_api_url.netloc:
        raise RuntimeError("GREEN_API_API_URL no contiene un host válido.")
    payload = {"chatId": f"{recipient}@c.us", "message": (body or "").strip()[:20000]}
    candidate_hosts = list(dict.fromkeys([
        api_base_url,
        "https://api.greenapi.com",
        "https://api.green-api.com",
    ]))
    candidate_paths = ("sendMessage", "SendMessage", "v3/sendMessage")
    response = None
    successful_host = api_base_url
    attempts: list[str] = []
    for candidate_host in candidate_hosts:
        for method_path in candidate_paths:
            endpoint = (
                f"{candidate_host}/waInstance{GREEN_API_ID_INSTANCE}"
                f"/{method_path}/{GREEN_API_TOKEN_INSTANCE}"
            )
            if method_path.startswith("v3/"):
                endpoint = (
                    f"{candidate_host}/v3/waInstance{GREEN_API_ID_INSTANCE}"
                    f"/{method_path.split('/', 1)[1]}/{GREEN_API_TOKEN_INSTANCE}"
                )
            response = requests.post(endpoint, json=payload, timeout=30)
            attempts.append(f"{candidate_host} {method_path}={response.status_code}")
            successful_host = candidate_host
            if response.ok:
                break
            if response.status_code not in {403, 404}:
                break
        if response is not None and (response.ok or response.status_code not in {403, 404}):
            break
    if response is None:
        raise RuntimeError("GREEN-API no produjo respuesta.")
    if not response.ok:
        try:
            error_detail = response.json()
        except ValueError:
            error_detail = response.text[:1000]
        raise RuntimeError(
            f"GREEN-API no reconoció la instancia. Intentos: {'; '.join(attempts)}. "
            f"Última respuesta: HTTP {response.status_code}: {error_detail}"
        )
    message_id = response.json().get("idMessage", "")
    logger.info(
        "[GREEN-API] WhatsApp enviado a %s mediante %s; id=%s",
        recipient,
        successful_host,
        message_id,
    )

def can_send_sms() -> bool:
    return bool(
        TWILIO_ACCOUNT_SID
        and TWILIO_AUTH_TOKEN
        and (TWILIO_SMS_FROM or TWILIO_MESSAGING_SERVICE_SID)
    )

def _send_sms_twilio(recipient: str, body: str) -> None:
    endpoint = (
        "https://api.twilio.com/2010-04-01/Accounts/"
        f"{TWILIO_ACCOUNT_SID}/Messages.json"
    )
    payload = {
        "To": f"+{recipient}",
        "Body": (body or "Notificación de Sistema MAR")[:1500],
    }
    if TWILIO_MESSAGING_SERVICE_SID:
        payload["MessagingServiceSid"] = TWILIO_MESSAGING_SERVICE_SID
    else:
        payload["From"] = TWILIO_SMS_FROM
    response = requests.post(
        endpoint,
        auth=(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN),
        data=payload,
        timeout=30,
    )
    if not response.ok:
        try:
            error_detail = response.json()
        except ValueError:
            error_detail = response.text[:1000]
        raise RuntimeError(
            f"Twilio SMS HTTP {response.status_code}: {error_detail}"
        )
    message_sid = response.json().get("sid", "")
    print(f"[SMS] Enviado a {recipient}; sid={message_sid}")

def send_whatsapp_multi(to_list: Iterable[str], body: str) -> None:
    if is_demo_user():
        logger.info("WhatsApp simulado en cuenta demo.")
        return
    if not to_list:
        return
    if not can_send_whatsapp() and not can_send_sms():
        raise RuntimeError(
            "No hay canal disponible. Configura Meta WhatsApp o Twilio SMS."
        )
    title, separator, detail = (body or "").partition("\n\n")
    title = title.strip().strip("*") or "Notificación de Sistema MAR"
    detail = (detail if separator else body).strip() or "Consulta Sistema MAR para ver el detalle."
    endpoint = (
        f"https://graph.facebook.com/{META_GRAPH_API_VERSION}/"
        f"{META_WHATSAPP_PHONE_NUMBER_ID}/messages"
    )
    for to in to_list:
        to_norm = normalize_whatsapp(to)
        if not to_norm:
            continue
        recipient = "".join(ch for ch in to_norm if ch.isdigit())
        _reserve_whatsapp_send_slot()
        if WHATSAPP_PROVIDER == "green_api":
            _send_whatsapp_green_api(recipient, body)
            continue
        whatsapp_error: Exception | None = None
        if can_send_whatsapp():
            payload = {
                "messaging_product": "whatsapp",
                "recipient_type": "individual",
                "to": recipient,
                "type": "template",
                "template": {
                    "name": META_WHATSAPP_TEMPLATE_NAME,
                    "language": {"code": META_WHATSAPP_TEMPLATE_LANGUAGE},
                    "components": [
                        {
                            "type": "body",
                            "parameters": [
                                {"type": "text", "text": title[:1024]},
                                {"type": "text", "text": detail[:4096]},
                            ],
                        }
                    ],
                },
            }
            try:
                response = requests.post(
                    endpoint,
                    headers={
                        "Authorization": f"Bearer {META_WHATSAPP_ACCESS_TOKEN}",
                        "Content-Type": "application/json",
                    },
                    json=payload,
                    timeout=30,
                )
                if not response.ok:
                    try:
                        error_detail = response.json()
                    except ValueError:
                        error_detail = response.text[:1000]
                    raise RuntimeError(
                        f"Meta Graph API HTTP {response.status_code}: {error_detail}"
                    )
                message_id = ((response.json().get("messages") or [{}])[0]).get("id", "")
                print(f"[Meta WhatsApp] Enviado a {recipient}; id={message_id}")
                continue
            except Exception as exc:
                whatsapp_error = exc
                print(
                    f"[Meta WhatsApp] Falló para {recipient}; intento respaldo SMS: {exc}",
                    file=sys.stderr,
                )

        if can_send_sms():
            _send_sms_twilio(recipient, f"{title}\n\n{detail}")
            continue
        if whatsapp_error:
            raise whatsapp_error
        raise RuntimeError("Twilio SMS no está configurado.")


def _notification_phone_recipients(email_recipients: Iterable[str]) -> list[str]:
    """Traduce los antiguos destinatarios de correo a teléfonos WhatsApp."""
    emails = {
        email.lower()
        for email in _parse_email_list(",".join(str(value or "") for value in email_recipients))
    }
    phones: list[str] = []
    if emails:
        users = Usuario.query.filter(db.func.lower(Usuario.correo).in_(emails)).all()
        phones.extend(user.telefono for user in users if (user.telefono or "").strip())
        clients = Cliente.query.filter(db.func.lower(Cliente.correo).in_(emails)).all()
        phones.extend(client.telefono for client in clients if (client.telefono or "").strip())

    # Los buzones de grupo (sistemas, finanzas, revisiones, etc.) no siempre
    # pertenecen a una cuenta. En ese caso el aviso va a los administradores.
    if not phones:
        phones.extend(ADMIN_LIST)

    unique: list[str] = []
    seen: set[str] = set()
    for phone in phones:
        normalized = normalize_whatsapp(phone)
        if normalized and normalized not in seen:
            seen.add(normalized)
            unique.append(normalized)
    return unique


def _email_message_as_whatsapp(msg: EmailMessage) -> str:
    """Convierte el contenido de una notificación existente a texto WhatsApp."""
    subject = str(msg.get("Subject") or "Notificación de Sistema MAR").strip()
    body = ""
    try:
        plain = msg.get_body(preferencelist=("plain",))
        if plain is not None:
            body = plain.get_content().strip()
    except Exception:
        pass
    if not body:
        try:
            body = msg.get_content().strip()
        except Exception:
            body = ""
    return f"*{subject}*\n\n{body}".strip()


class _WhatsAppNotificationTransport:
    """Compatibilidad SMTP: redirige todas las notificaciones a WhatsApp."""

    def __init__(self, *args, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def ehlo(self):
        return None

    def starttls(self):
        return None

    def login(self, *args, **kwargs):
        return None

    def send_message(self, msg: EmailMessage, to_addrs=None, **kwargs):
        if not can_send_whatsapp() and not can_send_sms():
            raise RuntimeError("No hay canal de notificaciones configurado.")
        direct_phone = str(msg.get("X-WhatsApp-To") or "").strip()
        if direct_phone:
            phones = [normalize_whatsapp(direct_phone)]
            phones = [phone for phone in phones if phone]
        else:
            raw_recipients = to_addrs or [address for _, address in getaddresses(msg.get_all("To", []))]
            if isinstance(raw_recipients, str):
                raw_recipients = [raw_recipients]
            phones = _notification_phone_recipients(raw_recipients)
        if not phones:
            raise ValueError("No hay teléfono WhatsApp registrado para la notificación.")
        send_whatsapp_multi(phones, _email_message_as_whatsapp(msg))


# Conserva el transporte SMTP real para módulos que requieren correo explícito.
_SMTP_EMAIL_TRANSPORT = smtplib.SMTP

# No sustituir ``smtplib.SMTP`` globalmente. Los avisos configurados como correo
# (reportes, soporte, recursos, gastos y recuperación de contraseña) deben usar
# el transporte SMTP real; WhatsApp se envía únicamente desde sus rutas explícitas.

# ---------------------------------------------------------
# 🔐 Login / Logout
# ---------------------------------------------------------
@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        # Acepta varios names posibles del form
        nombre = (
            request.form.get("nombre")
            or request.form.get("username")
            or request.form.get("usuario")
            or request.form.get("user")
            or ""
        ).strip()

        password = (
            request.form.get("password")
            or request.form.get("clave")
            or request.form.get("pass")
            or ""
        ).strip()

        # DEBUG mínimo (se ve en logs de Render)
        print("[LOGIN] form keys:", list(request.form.keys()))
        print("[LOGIN] nombre recibido:", repr(nombre))

        # Match case-insensitive (Admin vs admin, Rafa vs rafa)
        u = Usuario.query.filter(db.func.lower(Usuario.nombre) == nombre.lower()).first()
        print("[LOGIN] usuario encontrado:", u)

        if not u:
            flash("Credenciales inválidas.", "danger")
            return redirect(url_for("login"))

        ok = u.check_password(password)
        print("[LOGIN] password ok:", ok)

        if not ok:
            flash("Credenciales inválidas.", "danger")
            return redirect(url_for("login"))

        remember = (request.form.get("remember") or "").lower() in {"1", "true", "on", "yes"}
        login_user(u, remember=remember)
        # Redirige a la página solicitada originalmente (si viene)
        nxt = request.args.get("next")
        if nxt:
            try:
                # Evita open-redirect (solo paths internos)
                p = urlparse(nxt)
                if p.netloc == "" and (nxt.startswith("/") or nxt.startswith("?")):
                    return redirect(nxt)
            except Exception:
                pass
        return redirect(url_for("index"))

    return render_template("login.html", title="Iniciar sesión")


PASSWORD_RESET_MAX_AGE = 30 * 60


def _password_reset_serializer() -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(app.secret_key, salt="mar-password-reset-v1")


def _password_reset_token(usuario: Usuario) -> str:
    # La huella del hash invalida automáticamente el enlace al cambiar la contraseña.
    payload = {"uid": usuario.id, "pwd": usuario.password_hash[-20:]}
    return _password_reset_serializer().dumps(payload)


def _password_reset_user(token: str) -> Usuario | None:
    try:
        payload = _password_reset_serializer().loads(token, max_age=PASSWORD_RESET_MAX_AGE)
        usuario = db.session.get(Usuario, int(payload.get("uid", 0)))
        if not usuario or payload.get("pwd") != usuario.password_hash[-20:]:
            return None
        return usuario
    except (BadSignature, SignatureExpired, TypeError, ValueError):
        return None


def _send_password_reset_email(usuario: Usuario, reset_url: str) -> None:
    msg = EmailMessage()
    msg["Subject"] = "Restablece tu acceso a Sistema MAR"
    msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = usuario.correo
    msg.set_content(
        "Recibimos una solicitud para restablecer tu contraseña de Sistema MAR.\n\n"
        f"Abre este enlace (válido durante 30 minutos):\n{reset_url}\n\n"
        "Si no hiciste esta solicitud, ignora este mensaje."
    )
    msg.add_alternative(
        f"""
        <div style="font-family:Arial,sans-serif;max-width:560px;margin:auto;color:#172033">
          <div style="background:#0c3c78;color:white;padding:22px 26px;border-radius:12px 12px 0 0">
            <strong style="font-size:20px">Sistema MAR · Poliutech</strong>
          </div>
          <div style="padding:28px 26px;border:1px solid #d9e2ec;border-top:0;border-radius:0 0 12px 12px">
            <h2 style="margin-top:0">Restablece tu contraseña</h2>
            <p>Hola {escape(usuario.nombre_representante)}, recibimos una solicitud para recuperar tu acceso.</p>
            <p style="margin:28px 0"><a href="{escape(reset_url)}" style="background:#0c3c78;color:white;text-decoration:none;padding:13px 22px;border-radius:8px;font-weight:bold">Crear nueva contraseña</a></p>
            <p style="color:#667085;font-size:14px">El enlace vence en 30 minutos y solo puede utilizarse una vez. Si no solicitaste el cambio, ignora este correo.</p>
          </div>
        </div>
        """,
        subtype="html",
    )
    _send_smtp_message(msg, starttls=True)


@app.route("/olvide-contrasena", methods=["GET", "POST"])
def forgot_password():
    if request.method == "POST":
        identity = (request.form.get("identity") or "").strip().lower()
        usuario = Usuario.query.filter(
            db.or_(db.func.lower(Usuario.correo) == identity, db.func.lower(Usuario.nombre) == identity)
        ).first()
        if usuario and (usuario.correo or "").strip():
            try:
                reset_url = url_for("reset_password", token=_password_reset_token(usuario), _external=True)
                _send_password_reset_email(usuario, reset_url)
            except Exception:
                logger.exception("No se pudo enviar el correo de recuperación para usuario id=%s", usuario.id)
        flash("Si los datos coinciden con una cuenta, recibirás un enlace por correo en unos minutos.", "success")
        return redirect(url_for("forgot_password"))
    return render_template("forgot_password.html", title="Recuperar acceso")


@app.route("/restablecer-contrasena/<token>", methods=["GET", "POST"])
def reset_password(token: str):
    usuario = _password_reset_user(token)
    if not usuario:
        return render_template("reset_password.html", title="Enlace vencido", invalid_token=True), 400
    if request.method == "POST":
        password = request.form.get("password") or ""
        confirmation = request.form.get("password_confirmation") or ""
        if len(password) < 8:
            flash("La contraseña debe tener al menos 8 caracteres.", "danger")
        elif password != confirmation:
            flash("Las contraseñas no coinciden.", "danger")
        else:
            usuario.set_password(password)
            db.session.commit()
            flash("Tu contraseña se actualizó. Ya puedes iniciar sesión.", "success")
            return redirect(url_for("login"))
    return render_template("reset_password.html", title="Crear nueva contraseña", invalid_token=False, token=token)

@app.route("/logout")
@login_required
def logout():
    logout_user()
    return redirect(url_for("login"))

# ---------------------------------------------------------
# Dashboard / Catálogos / Cotizador
# ---------------------------------------------------------
@app.route("/")
@login_required
def index():
    if is_demo_user():
        return redirect(url_for("demo_inicio"))
    folio = (request.args.get("folio") or "").strip()
    desde = (request.args.get("desde") or "").strip()
    hasta = (request.args.get("hasta") or "").strip()
    estatus = (request.args.get("estatus") or "").strip()
    cliente = (request.args.get("cliente") or "").strip()
    proyecto = (request.args.get("proyecto") or "").strip()
    especialidad = (request.args.get("especialidad") or "").strip()
    especialidad_descripcion = (request.args.get("especialidad_descripcion") or "").strip()
    responsable = (request.args.get("responsable") or "").strip()
    asignado_a = (request.args.get("asignado_a") or "").strip()
    monto_mayor = (request.args.get("monto_mayor") or "").strip()
    monto_menor = (request.args.get("monto_menor") or "").strip()
    region = normalize_region(request.args.get("region"))
    vista = (request.args.get("vista") or "todos").strip().lower()
    if vista not in {"todos", "activas", "ganadas", "perdidas"}:
        vista = "todos"
    bandeja = (request.args.get("bandeja") or "").strip().lower() if can_manage_quote_assignments() else ""
    if bandeja not in {"", "mis", "sin_asignar", "vencidas", "hoy", "proximas"}:
        bandeja = ""
    dashboard_filters = {
        "folio": folio,
        "desde": desde,
        "hasta": hasta,
        "estatus": estatus,
        "cliente": cliente,
        "proyecto": proyecto,
        "especialidad": especialidad,
        "especialidad_descripcion": especialidad_descripcion,
        "responsable": responsable,
        "asignado_a": asignado_a,
        "monto_mayor": monto_mayor,
        "monto_menor": monto_menor,
        "region": region,
        "bandeja": bandeja,
        "vista": vista,
    }

    try:
        base_query = _build_dashboard_cotizaciones_query(
            folio=folio,
            desde=desde,
            hasta=hasta,
            estatus=estatus,
            cliente=cliente,
            proyecto=proyecto,
            especialidad=especialidad,
            especialidad_descripcion=especialidad_descripcion,
            responsable=responsable,
            asignado_a=asignado_a,
            monto_mayor=monto_mayor,
            monto_menor=monto_menor,
            region=region,
            vista=vista,
        )
    except ValueError:
        base_query = _build_dashboard_cotizaciones_query(region="MÉXICO", vista=vista)
        dashboard_filters = {"folio": "", "desde": "", "hasta": "", "estatus": "", "cliente": "", "proyecto": "", "especialidad": "", "especialidad_descripcion": "", "responsable": "", "asignado_a": "", "monto_mayor": "", "monto_menor": "", "region": "MÉXICO", "bandeja": bandeja, "vista": vista}

    ahora = now_cdmx_naive()
    inicio_hoy = ahora.replace(hour=0, minute=0, second=0, microsecond=0)
    fin_hoy = inicio_hoy + timedelta(days=1)
    base_query = _apply_dashboard_bandeja(base_query, bandeja)

    summary_filters = {
        "folio": dashboard_filters["folio"],
        "desde": dashboard_filters["desde"],
        "hasta": dashboard_filters["hasta"],
        "estatus": dashboard_filters["estatus"],
        "cliente": dashboard_filters["cliente"],
        "proyecto": dashboard_filters["proyecto"],
        "especialidad": dashboard_filters["especialidad"],
        "especialidad_descripcion": dashboard_filters["especialidad_descripcion"],
        "responsable": dashboard_filters["responsable"],
        "asignado_a": dashboard_filters["asignado_a"],
        "monto_mayor": dashboard_filters["monto_mayor"],
        "monto_menor": dashboard_filters["monto_menor"],
    }
    dashboard_summary = _build_dashboard_summary(
        bandeja=bandeja,
        vista=vista,
        **summary_filters,
    )
    general_summary = dashboard_summary["general"]
    total_cotizaciones = general_summary["total_cotizaciones"]
    total_importe = general_summary["total_importe"]
    total_importe_historico = general_summary["total_importe_historico"]
    total_cotizaciones_historico = general_summary["total_cotizaciones_historico"]
    total_catalogo = general_summary["total_conceptos"]

    # Se carga el conjunto completo para que el dashboard no omita folios por
    # paginacion. El id mantiene un orden estable cuando se repite la fecha.
    cotizaciones = base_query.order_by(
        Cotizacion.fecha.desc(),
        Cotizacion.id.desc(),
    ).all()

    responsables_cotizacion = [
        value
        for (value,) in (
            _cotizaciones_base_query()
            .with_entities(Cotizacion.responsable)
            .filter(Cotizacion.responsable.isnot(None), Cotizacion.responsable != "")
            .distinct()
            .order_by(Cotizacion.responsable)
            .all()
        )
    ]

    usuarios_asignables = Usuario.query.order_by(
        db.func.lower(db.func.coalesce(Usuario.nombre_visible, Usuario.nombre))
    ).all()
    seguimiento_base = _build_dashboard_cotizaciones_query(region=region, vista="activas")
    seguimiento_metricas = {
        "vencidas": seguimiento_base.filter(Cotizacion.proximo_seguimiento < inicio_hoy).count(),
        "hoy": seguimiento_base.filter(
            Cotizacion.proximo_seguimiento >= inicio_hoy,
            Cotizacion.proximo_seguimiento < fin_hoy,
        ).count(),
        "proximas": seguimiento_base.filter(Cotizacion.proximo_seguimiento >= fin_hoy).count(),
        "sin_asignar": seguimiento_base.filter(Cotizacion.responsable_usuario_id.is_(None)).count(),
    }
    carga_asesores = (
        db.session.query(
            Usuario.nombre,
            Usuario.nombre_visible,
            db.func.count(Cotizacion.id),
        )
        .outerjoin(
            Cotizacion,
            db.and_(
                Cotizacion.responsable_usuario_id == Usuario.id,
                Cotizacion.eliminada_en.is_(None),
                _cotizacion_region_predicate(region),
            ),
        )
        .group_by(Usuario.id, Usuario.nombre, Usuario.nombre_visible)
        .having(db.func.count(Cotizacion.id) > 0)
        .order_by(db.func.count(Cotizacion.id).desc())
        .all()
    )

    quote_ids = [row[0] for row in base_query.with_entities(Cotizacion.id).all()]
    existing = {row[0] for row in db.session.query(CotizacionVersion.cotizacion_id).filter(CotizacionVersion.cotizacion_id.in_(quote_ids or [-1])).distinct().all()}
    for quote in Cotizacion.query.filter(Cotizacion.id.in_([qid for qid in quote_ids if qid not in existing] or [-1])).all():
        _ensure_initial_cotizacion_version(quote)
    db.session.commit()
    period_start = datetime.strptime(desde, "%Y-%m-%d") if desde else ahora.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    period_end = datetime.strptime(hasta, "%Y-%m-%d") + timedelta(days=1) if hasta else ahora + timedelta(days=1)
    revision_query = CotizacionVersion.query.filter(CotizacionVersion.cotizacion_id.in_(quote_ids or [-1]), CotizacionVersion.creada_en >= period_start, CotizacionVersion.creada_en < period_end)
    revisiones_periodo = revision_query.filter(CotizacionVersion.numero_version > 0).count()
    cotizaciones_modificadas = revision_query.filter(CotizacionVersion.numero_version > 0).with_entities(CotizacionVersion.cotizacion_id).distinct().count()
    latest_sq = db.session.query(CotizacionVersion.cotizacion_id, db.func.max(CotizacionVersion.numero_version).label("max_version")).filter(CotizacionVersion.cotizacion_id.in_(quote_ids or [-1])).group_by(CotizacionVersion.cotizacion_id).subquery()
    latest_versions = CotizacionVersion.query.join(latest_sq, db.and_(CotizacionVersion.cotizacion_id == latest_sq.c.cotizacion_id, CotizacionVersion.numero_version == latest_sq.c.max_version)).all()
    pending_versions = [v for v in latest_versions if not v.es_version_enviada]
    alertas_versiones, total_original_versiones, total_vigente_versiones = [], 0.0, 0.0
    for latest in latest_versions:
        first = CotizacionVersion.query.filter_by(cotizacion_id=latest.cotizacion_id, numero_version=0).first()
        if first:
            total_original_versiones += float(first.total or 0); total_vigente_versiones += float(latest.total or 0)
        sent = CotizacionVersion.query.filter_by(cotizacion_id=latest.cotizacion_id, es_version_enviada=True).order_by(CotizacionVersion.numero_version.desc()).first()
        if sent and latest.numero_version > sent.numero_version: alertas_versiones.append({"cotizacion": latest.cotizacion, "latest": latest, "sent": sent})
    actividad_revisiones = revision_query.filter(CotizacionVersion.numero_version > 0).order_by(CotizacionVersion.creada_en.desc()).limit(10).all()
    razones_versiones = {"Cantidades/precios": 0, "Alcance/conceptos": 0, "Descuento/condiciones": 0, "Solicitud del cliente": 0, "Otros": 0}
    for version in revision_query.filter(CotizacionVersion.numero_version > 0).all():
        reason = (version.motivo_cambio or "").lower()
        key = "Cantidades/precios" if any(x in reason for x in ("cantidad", "precio", "importe")) else "Alcance/conceptos" if any(x in reason for x in ("concepto", "alcance", "partida")) else "Descuento/condiciones" if any(x in reason for x in ("descuento", "condicion", "iva")) else "Solicitud del cliente" if "cliente" in reason else "Otros"
        razones_versiones[key] += 1

    return render_template(
        "dashboard.html",
        title="Sistema MAR",
        total_cotizaciones=total_cotizaciones,
        total_importe=float(total_importe),
        total_importe_historico=float(total_importe_historico),
        total_cotizaciones_historico=total_cotizaciones_historico,
        total_catalogo=total_catalogo,
        dashboard_summary=dashboard_summary,
        cotizaciones=cotizaciones,
        pagination=None,
        dashboard_filters=dashboard_filters,
        valid_estatus=VALID_ESTATUS_SEGUIMIENTO,
        valid_estatus_filtro=sorted(
            {
                estado
                for estado in VALID_ESTATUS_SEGUIMIENTO + PORCENTAJES_SEGUIMIENTO
                if estado.endswith("%")
            },
            key=lambda estado: int(estado.rstrip("%")),
        ),
        valid_estatus_aprobacion=VALID_ESTATUS_APROBACION,
        especialidades_cotizacion=ESPECIALIDADES_COTIZACION,
        regiones_cotizacion=REGIONES_COTIZACION,
        responsables_cotizacion=responsables_cotizacion,
        proyectos_cotizacion=_known_project_names(),
        usuarios_asignables=usuarios_asignables,
        can_manage_assignments=can_manage_quote_assignments(),
        can_assign_cotizaciones=can_assign_cotizaciones(),
        seguimiento_metricas=seguimiento_metricas,
        carga_asesores=carga_asesores,
        revisiones_periodo=revisiones_periodo, cotizaciones_modificadas=cotizaciones_modificadas,
        revisiones_pendientes=len(pending_versions),
        actividad_revisiones=actividad_revisiones, alertas_versiones=alertas_versiones,
        razones_versiones=razones_versiones, total_original_versiones=total_original_versiones,
        total_vigente_versiones=total_vigente_versiones,
        show_splash=True
    )


@app.route("/demo/inicio")
@login_required
def demo_inicio():
    demo = _demo_for_user()
    if not demo:
        return redirect(url_for("index"))
    return render_template(
        "demo_inicio.html",
        title=f"{demo.empresa} · Demo MAR",
        modules=_demo_module_items(demo),
    )


@app.route("/demo/configuracion-inicial", methods=["GET", "POST"])
@login_required
def demo_onboarding():
    demo = _demo_for_user()
    if not demo:
        return redirect(url_for("index"))
    if request.method == "POST":
        emails = _parse_email_list(request.form.get("notification_emails"))
        raw_phones = re.split(r"[,;\n]+", request.form.get("whatsapp_numbers") or "")
        phones = []
        for raw_phone in raw_phones:
            normalized = normalize_whatsapp(raw_phone).replace("whatsapp:", "")
            if normalized and normalized not in phones:
                phones.append(normalized)
        if not emails and not phones:
            flash("Agrega por lo menos un correo o número de WhatsApp para notificaciones.", "warning")
            return render_template("demo_onboarding.html", demo=demo)
        demo.notification_emails = json.dumps(emails)
        demo.whatsapp_numbers = json.dumps(phones)
        demo.onboarding_completed = True
        # Vincula los datos de ejemplo antiguos exclusivamente con esta cuenta demo.
        Cotizacion.query.filter(
            Cotizacion.responsable_usuario_id.is_(None),
            Cotizacion.responsable == demo.usuario.nombre_representante,
        ).update({Cotizacion.responsable_usuario_id: demo.usuario_id}, synchronize_session=False)
        db.session.commit()
        flash("Configuración inicial guardada. Bienvenido a tu demo.", "success")
        return redirect(url_for("demo_inicio"))
    return render_template("demo_onboarding.html", demo=demo)


@app.route("/demo/descargar-app")
@login_required
def download_demo_app():
    apk_path = Path(app.root_path) / "android-registro-obras" / "app" / "release" / "app-release.apk"
    if not apk_path.exists():
        abort(404)
    return send_file(
        apk_path,
        mimetype="application/vnd.android.package-archive",
        as_attachment=True,
        download_name="MAR-Registro-de-Obras.apk",
    )

@app.route("/cotizador")
@login_required
def cotizador():
    return render_template("cotizador.html", title="Nuevo - Sistema MAR", proyectos=_known_project_names(), especialidades_cotizacion=ESPECIALIDADES_COTIZACION, regiones_cotizacion=REGIONES_COTIZACION)


@app.route("/proyectos")
@login_required
def proyectos():
    key_expr = _project_key_expr()
    name_expr = _project_display_expr()
    rows = (
        _cotizaciones_base_query()
        .with_entities(
            key_expr.label("key"),
            name_expr.label("nombre"),
            db.func.count(Cotizacion.id).label("cotizaciones"),
            db.func.coalesce(db.func.sum(Cotizacion.total), 0).label("total"),
            db.func.max(Cotizacion.fecha).label("ultima_fecha"),
        )
        .group_by(key_expr)
        .order_by(db.func.max(Cotizacion.fecha).desc())
        .all()
    )
    proyectos_rows = []
    for row in rows:
        responsables = (
            _cotizaciones_activas_query()
            .filter(_project_key_expr() == row.key)
            .with_entities(Cotizacion.responsable_usuario_id, Cotizacion.responsable)
            .distinct()
            .all()
        )
        seguimientos = (
            db.session.query(db.func.count(CotizacionSeguimiento.id))
            .join(Cotizacion, Cotizacion.id == CotizacionSeguimiento.cotizacion_id)
            .filter(Cotizacion.eliminada_en.is_(None), _project_key_expr() == row.key)
            .scalar()
            or 0
        )
        responsables_ids = {item.responsable_usuario_id for item in responsables if item.responsable_usuario_id}
        responsables_nombres = {
            (item.responsable or "").strip() for item in responsables if (item.responsable or "").strip()
        }
        if len(responsables_ids) == 1:
            responsable_id = next(iter(responsables_ids))
            responsable_nombre = next(iter(responsables_nombres), "Asignado")
        elif not responsables_ids and len(responsables_nombres) == 1:
            responsable_id = None
            responsable_nombre = next(iter(responsables_nombres))
        elif responsables_ids or responsables_nombres:
            responsable_id = None
            responsable_nombre = "Asignación mixta"
        else:
            responsable_id = None
            responsable_nombre = "Sin asignar"
        proyectos_rows.append({
            "key": row.key,
            "nombre": row.nombre,
            "cotizaciones": row.cotizaciones,
            "total": row.total,
            "ultima_fecha": row.ultima_fecha,
            "seguimientos": int(seguimientos),
            "responsable_id": responsable_id,
            "responsable_nombre": responsable_nombre,
        })

    total_proyectos = len(proyectos_rows)
    total_cotizaciones = sum(int(r.cotizaciones or 0) for r in rows)
    total_importe = sum(float(r.total or 0) for r in rows)
    usuarios_asignables = Usuario.query.order_by(
        db.func.lower(db.func.coalesce(Usuario.nombre_visible, Usuario.nombre))
    ).all()
    return render_template(
        "proyectos.html",
        proyectos=proyectos_rows,
        total_proyectos=total_proyectos,
        total_cotizaciones=total_cotizaciones,
        total_importe=total_importe,
        usuarios_asignables=usuarios_asignables,
        title="Proyectos - Sistema MAR",
    )


@app.route("/proyectos/detalle")
@login_required
def proyecto_detalle():
    nombre = (request.args.get("proyecto") or "Sin proyecto").strip() or "Sin proyecto"
    q = _cotizaciones_base_query()
    if nombre == "Sin proyecto":
        q = q.filter(or_(Cotizacion.proyecto.is_(None), db.func.trim(Cotizacion.proyecto) == ""))
    else:
        q = q.filter(db.func.lower(db.func.trim(Cotizacion.proyecto)) == nombre.lower())

    cotizaciones = q.order_by(Cotizacion.fecha.desc()).all()
    total_importe = sum(float(c.total or 0) for c in cotizaciones)
    promedio_importe = total_importe / len(cotizaciones) if cotizaciones else 0.0

    monthly_map = {}
    status_map = {estado: 0 for estado in VALID_ESTATUS}
    for cot in cotizaciones:
        if cot.fecha:
            key = cot.fecha.strftime("%Y-%m")
            label = cot.fecha.strftime("%b %Y")
        else:
            key = "0000-00"
            label = "Sin fecha"

        item = monthly_map.setdefault(key, {"label": label, "total": 0.0, "cotizaciones": 0})
        item["total"] += float(cot.total or 0)
        item["cotizaciones"] += 1

        estatus = (cot.estatus or "").strip().upper()
        if estatus in status_map:
            status_map[estatus] += 1

    monthly_series = [monthly_map[key] for key in sorted(monthly_map.keys())]
    status_series = {
        "labels": VALID_ESTATUS,
        "counts": [status_map.get(estado, 0) for estado in VALID_ESTATUS],
    }
    proyecto_clave = nombre.strip().lower() if nombre != "Sin proyecto" else "sin proyecto"
    historial_asignaciones = (
        ProyectoAsignacion.query
        .filter(ProyectoAsignacion.proyecto_clave == proyecto_clave)
        .order_by(ProyectoAsignacion.asignado_en.desc())
        .all()
    )

    return render_template(
        "proyecto_detalle.html",
        proyecto=nombre,
        cotizaciones=cotizaciones,
        total_importe=total_importe,
        promedio_importe=promedio_importe,
        monthly_series=monthly_series,
        status_series=status_series,
        historial_asignaciones=historial_asignaciones,
        valid_estatus=VALID_ESTATUS,
        title=f"Proyecto {nombre} - Sistema MAR",
    )


@app.route("/proyectos/asignar", methods=["POST"])
@login_required
def asignar_proyecto():
    if not is_admin():
        return jsonify({"error": "Solo el administrador puede asignar proyectos."}), 403

    payload = request.get_json(silent=True) or {}
    proyecto = (payload.get("proyecto") or "").strip()
    try:
        usuario_id = int(payload.get("usuario_id"))
    except (TypeError, ValueError):
        return jsonify({"error": "Selecciona un usuario registrado."}), 400
    if not proyecto:
        return jsonify({"error": "Selecciona un proyecto válido."}), 400

    usuario = Usuario.query.get(usuario_id)
    if not usuario:
        return jsonify({"error": "El usuario seleccionado no existe."}), 404

    proyecto_clave = proyecto.lower() if proyecto.lower() != "sin proyecto" else "sin proyecto"
    q = _cotizaciones_activas_query()
    if proyecto_clave == "sin proyecto":
        q = q.filter(or_(Cotizacion.proyecto.is_(None), db.func.trim(Cotizacion.proyecto) == ""))
    else:
        q = q.filter(db.func.lower(db.func.trim(Cotizacion.proyecto)) == proyecto_clave)
    cotizaciones = q.all()
    if not cotizaciones:
        return jsonify({"error": "El proyecto ya no contiene cotizaciones activas."}), 404

    anteriores = {cot.responsable_usuario_id for cot in cotizaciones if cot.responsable_usuario_id}
    usuario_anterior_id = next(iter(anteriores)) if len(anteriores) == 1 else None
    actualizadas = 0
    cotizaciones_actualizadas = []
    notification_results = {}
    try:
        for cot in cotizaciones:
            if cot.responsable_usuario_id == usuario.id:
                continue
            db.session.add(CotizacionAsignacion(
                cotizacion_id=cot.id,
                usuario_anterior_id=cot.responsable_usuario_id,
                usuario_nuevo_id=usuario.id,
                asignado_por_id=getattr(current_user, "id", None),
                asignado_en=now_cdmx_naive(),
            ))
            cot.responsable_usuario_id = usuario.id
            cot.responsable = usuario.nombre_representante
            actualizadas += 1
            cotizaciones_actualizadas.append(cot)

        db.session.add(ProyectoAsignacion(
            proyecto_clave=proyecto_clave,
            proyecto_nombre=proyecto,
            usuario_anterior_id=usuario_anterior_id,
            usuario_nuevo_id=usuario.id,
            asignado_por_id=getattr(current_user, "id", None),
            cotizaciones_afectadas=actualizadas,
            asignado_en=now_cdmx_naive(),
        ))
        db.session.commit()
    except Exception as exc:
        db.session.rollback()
        logger.exception("No se pudo asignar el proyecto")
        return jsonify({"error": str(exc)}), 500

    if cotizaciones_actualizadas:
        try:
            notification_results = _send_quote_assignment_notifications(
                cotizaciones=cotizaciones_actualizadas,
                asignado=usuario,
                asignado_por=current_user,
                include_watchers=False,
            )
        except Exception:
            logger.exception("El proyecto se asignó, pero falló la preparación de notificaciones")
            notification_results = {
                "error": "El proyecto se asignó; uno o más avisos no pudieron enviarse."
            }

    return jsonify({
        "updated": actualizadas,
        "proyecto": proyecto,
        "usuario_id": usuario.id,
        "responsable": usuario.nombre_representante,
        "notifications": notification_results,
    })


@app.route("/cotizador/voz/transcribir", methods=["POST"])
@login_required
def cotizador_voice_transcribe():
    uploaded = request.files.get("audio")
    target = (request.form.get("target") or "comando").strip().lower()
    if not uploaded or not (uploaded.filename or "").strip():
        return jsonify({"ok": False, "error": "Adjunta un archivo de audio antes de transcribir."}), 400

    try:
        audio_bytes = uploaded.read()
        transcript = _voice_transcribe_audio_bytes(
            audio_bytes=audio_bytes,
            filename=uploaded.filename or "voz.webm",
            mime_type=uploaded.mimetype or mimetypes.guess_type(uploaded.filename or "")[0] or "application/octet-stream",
        )
    except ValueError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    except RuntimeError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 503
    except Exception as exc:
        try:
            logger.exception("Error transcribiendo audio del cotizador web")
        except Exception:
            pass
        return jsonify({"ok": False, "error": f"No se pudo transcribir el audio: {exc}"}), 500

    return jsonify({"ok": True, "target": target, "transcript": transcript})


@app.route("/cotizador/voz/preview", methods=["POST"])
@login_required
def cotizador_voice_preview():
    payload = request.get_json(silent=True) or {}
    command_raw = str(payload.get("comando") or payload.get("transcript") or "").strip()
    client_override = str(payload.get("cliente") or "").strip()
    notes = str(payload.get("notas") or "").strip()
    conditions_raw = str(payload.get("condiciones") or payload.get("condiciones_raw") or "").strip()
    if not command_raw:
        return jsonify({"ok": False, "error": "Dicta o escribe un comando antes de continuar."}), 400

    try:
        user_obj = current_user._get_current_object() if hasattr(current_user, "_get_current_object") else current_user
        preview = _voice_preview_payload_for_mobile(
            command_raw=command_raw,
            user=user_obj,
            client_override=client_override,
            notes=notes,
            conditions_raw=conditions_raw,
        )
    except ValueError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    except Exception as exc:
        try:
            logger.exception("Error interpretando voz en cotizador web")
        except Exception:
            pass
        return jsonify({"ok": False, "error": f"No se pudo interpretar el comando: {exc}"}), 500

    return jsonify({"ok": True, "preview": preview})


@app.route("/altas", methods=["GET", "POST"])
@login_required
def altas_proveedores_legacy():
    if not can_access_contabilidad(current_user):
        abort(403)
    target = url_for("altas_proveedores", **request.args.to_dict(flat=True))
    return redirect(target, code=307 if request.method == "POST" else 302)


@app.route("/contabilidad/altas", methods=["GET", "POST"])
@login_required
def altas_proveedores():
    if not can_access_contabilidad(current_user):
        abort(403)

    # Los usuarios autorizados para Contabilidad pueden administrar Altas.
    can_manage_altas = True
    if request.method == "POST" and not can_manage_altas:
        abort(403)

    rows = _load_provider_numbers()

    if request.method == "POST":
        numeros = request.form.getlist("numero[]")
        empresas = request.form.getlist("empresa[]")
        razones = request.form.getlist("razon_social_poliutech[]")
        relaciones = request.form.getlist("relacion[]")
        contactos = request.form.getlist("contacto[]")
        telefonos = request.form.getlist("telefono[]")
        correos = request.form.getlist("correo[]")
        creditos = request.form.getlist("credito[]")
        montos_credito = request.form.getlist("monto_credito[]")
        plazos_credito = request.form.getlist("plazo_credito_dias[]")

        total_rows = max(len(numeros), len(empresas), len(razones), len(relaciones), len(contactos), len(telefonos), len(correos), len(creditos), len(montos_credito), len(plazos_credito), 0)
        rows: list[dict] = []
        for idx in range(total_rows):
            numero = (numeros[idx] if idx < len(numeros) else "").strip()
            empresa = (empresas[idx] if idx < len(empresas) else "").strip()
            razon_social = (razones[idx] if idx < len(razones) else "").strip()
            relacion = (relaciones[idx] if idx < len(relaciones) else "PROVEEDOR").strip().upper()
            if relacion not in {"CLIENTE", "PROVEEDOR"}:
                relacion = "PROVEEDOR"
            contacto = (contactos[idx] if idx < len(contactos) else "").strip()
            telefono = (telefonos[idx] if idx < len(telefonos) else "").strip()
            correo = (correos[idx] if idx < len(correos) else "").strip()
            credito = (creditos[idx] if idx < len(creditos) else "0").strip() == "1"
            monto_credito = (montos_credito[idx] if idx < len(montos_credito) else "").strip() if credito else ""
            plazo_credito_dias: int | str = (plazos_credito[idx] if idx < len(plazos_credito) else "").strip() if credito else ""

            if credito:
                try:
                    monto_numerico = float(monto_credito)
                    if not math.isfinite(monto_numerico) or monto_numerico < 0:
                        raise ValueError
                    monto_credito = f"{monto_numerico:.2f}"
                except (TypeError, ValueError):
                    flash(f"Captura un monto de crédito válido para '{empresa or numero or 'el registro'}'.", "danger")
                    return redirect(url_for("altas_proveedores"))
                try:
                    plazo_credito_dias = int(plazo_credito_dias)
                    if plazo_credito_dias < 0 or plazo_credito_dias > 3650:
                        raise ValueError
                except (TypeError, ValueError):
                    flash(f"Captura un plazo de crédito válido, entre 0 y 3650 días, para '{empresa or numero or 'el registro'}'.", "danger")
                    return redirect(url_for("altas_proveedores"))

            if not any([numero, empresa, razon_social, contacto, telefono, correo]):
                continue

            if correo and not re.fullmatch(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", correo):
                flash(f"El correo '{correo}' no es valido.", "danger")
                return render_template(
                    "altas.html",
                    title="Altas de clientes y proveedores",
                    rows=[
                        _normalize_provider_row({
                            "numero": (numeros[pos] if pos < len(numeros) else "").strip(),
                            "empresa": (empresas[pos] if pos < len(empresas) else "").strip(),
                            "razon_social_poliutech": (razones[pos] if pos < len(razones) else "").strip(),
                            "relacion": (relaciones[pos] if pos < len(relaciones) else "PROVEEDOR").strip(),
                            "contacto": (contactos[pos] if pos < len(contactos) else "").strip(),
                            "telefono": (telefonos[pos] if pos < len(telefonos) else "").strip(),
                            "correo": (correos[pos] if pos < len(correos) else "").strip(),
                            "credito": (creditos[pos] if pos < len(creditos) else "0").strip() == "1",
                            "monto_credito": (montos_credito[pos] if pos < len(montos_credito) else "").strip(),
                            "plazo_credito_dias": (plazos_credito[pos] if pos < len(plazos_credito) else "").strip(),
                        }, pos + 1)
                        for pos in range(total_rows)
                    ],
                    filtered_rows=_filter_provider_rows(
                        [
                            _normalize_provider_row({
                                "numero": (numeros[pos] if pos < len(numeros) else "").strip(),
                                "empresa": (empresas[pos] if pos < len(empresas) else "").strip(),
                                "razon_social_poliutech": (razones[pos] if pos < len(razones) else "").strip(),
                                "relacion": (relaciones[pos] if pos < len(relaciones) else "PROVEEDOR").strip(),
                                "contacto": (contactos[pos] if pos < len(contactos) else "").strip(),
                                "telefono": (telefonos[pos] if pos < len(telefonos) else "").strip(),
                                "correo": (correos[pos] if pos < len(correos) else "").strip(),
                                "credito": (creditos[pos] if pos < len(creditos) else "0").strip() == "1",
                                "monto_credito": (montos_credito[pos] if pos < len(montos_credito) else "").strip(),
                                "plazo_credito_dias": (plazos_credito[pos] if pos < len(plazos_credito) else "").strip(),
                            }, pos + 1)
                            for pos in range(total_rows)
                        ],
                        _provider_filters_from_request(),
                    ),
                    filters=_provider_filters_from_request(),
                    can_manage_altas=True,
                )

            rows.append({
                "id": len(rows) + 1,
                "numero": numero,
                "empresa": empresa,
                "razon_social_poliutech": razon_social,
                "relacion": relacion,
                "contacto": contacto,
                "telefono": telefono,
                "correo": correo,
                "credito": credito,
                "monto_credito": monto_credito,
                "plazo_credito_dias": plazo_credito_dias,
            })

        _save_provider_numbers(rows)
        flash("Altas actualizadas correctamente.", "success")
        return redirect(url_for("altas_proveedores"))

    filters = _provider_filters_from_request()
    return render_template(
        "altas.html",
        title="Altas de clientes y proveedores",
        rows=rows,
        filtered_rows=_filter_provider_rows(rows, filters),
        filters=filters,
        can_manage_altas=can_manage_altas,
    )


@app.route("/altas/export.xlsx")
@login_required
def export_altas_proveedores_xlsx_legacy():
    if not can_access_contabilidad(current_user):
        abort(403)
    return redirect(url_for("export_altas_proveedores_xlsx", **request.args.to_dict(flat=True)))


@app.route("/contabilidad/altas/export.xlsx")
@login_required
def export_altas_proveedores_xlsx():
    if not can_access_contabilidad(current_user):
        abort(403)

    filters = _provider_filters_from_request()
    rows = _filter_provider_rows(_load_provider_numbers(), filters)

    headers = [
        "NUMERO",
        "EMPRESA",
        "RAZON SOCIAL POLIUTECH",
        "RELACION",
        "CONTACTO",
        "TELEFONO",
        "CORREO",
        "CREDITO",
        "MONTO DE CREDITO",
        "PLAZO DE CREDITO (DIAS)",
    ]
    body_rows = []
    for row in rows:
        body_rows.append([
            row.get("numero", ""),
            row.get("empresa", ""),
            row.get("razon_social_poliutech", ""),
            row.get("relacion", ""),
            row.get("contacto", ""),
            row.get("telefono", ""),
            row.get("correo", ""),
            "SI" if row.get("credito") else "NO",
            row.get("monto_credito", "") if row.get("credito") else "",
            row.get("plazo_credito_dias", "") if row.get("credito") else "",
        ])

    output_bytes = _build_simple_xlsx(
        "Altas",
        headers,
        body_rows,
        column_widths=[18, 28, 28, 18, 24, 18, 32, 12, 20, 20],
    )

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return Response(
        output_bytes,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="altas_clientes_proveedores_{stamp}.xlsx"'},
    )


@app.route("/altas/export.pdf")
@login_required
def export_altas_proveedores_pdf_legacy():
    if not can_access_contabilidad(current_user):
        abort(403)
    return redirect(url_for("export_altas_proveedores_pdf", **request.args.to_dict(flat=True)))


@app.route("/contabilidad/altas/export.pdf")
@login_required
def export_altas_proveedores_pdf():
    if not can_access_contabilidad(current_user):
        abort(403)

    filters = _provider_filters_from_request()
    rows = _filter_provider_rows(_load_provider_numbers(), filters)

    buf = io.BytesIO()
    page_size = landscape(A4)
    doc = SimpleDocTemplate(
        buf,
        pagesize=page_size,
        leftMargin=10 * mm,
        rightMargin=10 * mm,
        topMargin=24 * mm,
        bottomMargin=38 * mm,
    )
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="EncabezadoAltas", fontName="Helvetica", fontSize=9, leading=12, spaceAfter=4, splitLongWords=False))
    styles.add(ParagraphStyle(name="AltasCell", fontName="Helvetica", fontSize=7.5, leading=9, splitLongWords=True))
    styles.add(ParagraphStyle(name="AltasCenter", fontName="Helvetica", fontSize=7.5, leading=9, alignment=1, splitLongWords=True))

    elems = []

    def encabezado(canv, doc_):
        canv.saveState()
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.rect(0, page_size[1] - 40, page_size[0], 40, stroke=0, fill=1)

        logo_path = os.path.join(app.static_folder or "static", "logo.png")
        if os.path.exists(logo_path):
            try:
                img = ImageReader(logo_path)
                iw, ih = img.getSize()
                max_w = 22.5 * mm
                scale = max_w / iw
                w = max_w
                h = ih * scale
                x_logo = 12
                y_logo = page_size[1] - h - 8
                canv.drawImage(img, x_logo, y_logo, width=w, height=h, mask="auto")
            except Exception:
                pass

        canv.setFont("Helvetica-Bold", 14)
        canv.setFillColor(colors.white)
        canv.drawRightString(page_size[0] - 12, page_size[1] - 18, "ALTAS DE CLIENTES Y PROVEEDORES")
        canv.setFont("Helvetica", 10)
        canv.drawRightString(page_size[0] - 12, page_size[1] - 31, "Recubrimientos Especializados")
        canv.restoreState()

    def footer(canv, doc_):
        canv.saveState()
        division_path = os.path.join(app.static_folder or "static", "division.png")
        if os.path.exists(division_path):
            try:
                canv.drawImage(division_path, (page_size[0] - 155 * mm) / 2, 45, width=155 * mm, height=3 * mm, mask="auto")
            except Exception:
                pass

        canv.setFont("Helvetica-Bold", 9)
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.drawCentredString(page_size[0] / 2, 35, "POLIUTECH - Recubrimientos Especializados")

        canv.setFont("Helvetica", 8)
        canv.setFillColor(colors.HexColor("#333333"))
        canv.drawCentredString(page_size[0] / 2, 25, "Campos Eliseos 223 Oficina 602 - Col. Polanco V Seccion - Miguel Hidalgo, CDMX 11560")
        canv.drawCentredString(page_size[0] / 2, 15, "Tel: 55 5938 6530 / 55 5938 0536 - info@poliutech.com - www.poliutech.com")

        try:
            canv.setTitle("Altas de clientes y proveedores")
        except Exception:
            pass

        canv.restoreState()

    filtro_razon = (filters.get("razon_social_poliutech") or "").strip()
    filtro_relacion = (filters.get("relacion") or "").strip()
    generated_at = now_cdmx_naive().strftime("%d/%m/%Y %H:%M")
    meta_data = [
        [
            Paragraph(f"<b>Fecha de exportación:</b> {generated_at}", styles["EncabezadoAltas"]),
            Paragraph(f"<b>Total de registros:</b> {len(rows)}", styles["EncabezadoAltas"]),
        ],
        [
            Paragraph("<b>Filtro aplicado:</b> Razón social Poliutech", styles["EncabezadoAltas"]),
            Paragraph(filtro_razon or "Todos", styles["EncabezadoAltas"]),
        ],
        [
            Paragraph("<b>Relación:</b>", styles["EncabezadoAltas"]),
            Paragraph(filtro_relacion or "Todas", styles["EncabezadoAltas"]),
        ],
    ]
    meta_tbl = Table(meta_data, colWidths=[138.5 * mm, 138.5 * mm], hAlign="LEFT")
    meta_tbl.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 10),
        ("TOPPADDING", (0, 0), (-1, -1), 0),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 1),
    ]))
    elems.append(meta_tbl)
    elems.append(Spacer(1, 6))

    data = [[
        "NUMERO",
        "EMPRESA",
        "RAZON SOCIAL POLIUTECH",
        "RELACION",
        "CONTACTO",
        "TELEFONO",
        "CORREO",
        "CREDITO",
        "MONTO",
        "PLAZO (DIAS)",
    ]]
    for row in rows:
        data.append([
            Paragraph(_truncate_pdf_text(row.get("numero", ""), 24), styles["AltasCenter"]),
            Paragraph(_truncate_pdf_text(row.get("empresa", ""), 48), styles["AltasCell"]),
            Paragraph(_truncate_pdf_text(row.get("razon_social_poliutech", ""), 52), styles["AltasCell"]),
            Paragraph(_truncate_pdf_text(row.get("relacion", ""), 12), styles["AltasCenter"]),
            Paragraph(_truncate_pdf_text(row.get("contacto", ""), 38), styles["AltasCell"]),
            Paragraph(_truncate_pdf_text(row.get("telefono", ""), 24), styles["AltasCenter"]),
            Paragraph(_truncate_pdf_text(row.get("correo", ""), 42), styles["AltasCell"]),
            Paragraph("SI" if row.get("credito") else "NO", styles["AltasCenter"]),
            Paragraph(f"$ {row.get('monto_credito', '')}" if row.get("credito") else "-", styles["AltasCenter"]),
            Paragraph(
                f"{row.get('plazo_credito_dias')} días"
                if row.get("credito") and row.get("plazo_credito_dias") != ""
                else "-",
                styles["AltasCenter"],
            ),
        ])

    if len(data) == 1:
        data.append([
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("No hay registros para exportar con el filtro actual.", styles["AltasCell"]),
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("-", styles["AltasCenter"]),
            Paragraph("-", styles["AltasCenter"]),
        ])

    tbl = Table(
        data,
        colWidths=[17 * mm, 36 * mm, 40 * mm, 23 * mm, 29 * mm, 23 * mm, 45 * mm, 14 * mm, 23 * mm, 27 * mm],
        repeatRows=1,
        hAlign="CENTER",
    )
    tbl.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(MAR_BLUE)),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("ALIGN", (0, 0), (0, -1), "CENTER"),
        ("ALIGN", (3, 0), (3, -1), "CENTER"),
        ("ALIGN", (5, 0), (5, -1), "CENTER"),
        ("GRID", (0, 0), (-1, -1), 0.25, colors.grey),
        ("FONTSIZE", (0, 0), (-1, -1), 7.5),
        ("WORDWRAP", (0, 0), (-1, -1), True),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]))
    elems.append(tbl)

    doc.build(
        elems,
        onFirstPage=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d)),
        onLaterPages=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d)),
    )

    buf.seek(0)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    response = Response(
        buf.getvalue(),
        mimetype="application/pdf",
        headers={"Content-Disposition": f'inline; filename="altas_clientes_proveedores_{stamp}.pdf"'},
    )
    response.direct_passthrough = False
    return response


@app.route("/prospectos", methods=["GET", "POST"])
@login_required
def prospectos():
    if request.method == "POST":
        action = (request.form.get("action") or "").strip().lower()

        if action == "add":
            titulo = (request.form.get("titulo") or "").strip()
            descripcion = (request.form.get("descripcion") or "").strip()
            contacto = (request.form.get("contacto") or "").strip()
            telefono = (request.form.get("telefono") or "").strip()
            correo = (request.form.get("correo") or "").strip()
            status = _normalize_prospecto_status(request.form.get("status"))
            responsable = (request.form.get("responsable") or "").strip() if is_admin() else (responsable_actual() or "").strip()

            if not titulo:
                flash("Captura el título del prospecto.", "warning")
                return redirect(url_for("prospectos"))
            if correo and not re.fullmatch(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", correo):
                flash(f"El correo '{correo}' no es valido.", "danger")
                return redirect(url_for("prospectos"))

            prospecto = Prospecto(
                titulo=titulo,
                descripcion=descripcion or None,
                contacto=contacto or None,
                telefono=telefono or None,
                correo=correo or None,
                status=status,
                responsable=responsable or None,
            )
            db.session.add(prospecto)
            db.session.commit()
            flash("Prospecto agregado correctamente.", "success")
            return redirect(url_for("prospectos"))

        if action == "import":
            uploaded = request.files.get("import_file")
            if not uploaded or not (uploaded.filename or "").strip():
                flash("Selecciona un archivo Excel antes de importar.", "warning")
                return redirect(url_for("prospectos"))

            filename = (uploaded.filename or "").strip().lower()
            if not filename.endswith(".xlsx"):
                flash("Solo se permite importar archivos .xlsx.", "danger")
                return redirect(url_for("prospectos"))

            try:
                file_bytes = uploaded.read()
                if not file_bytes:
                    raise ValueError("El archivo Excel llegó vacío.")
                imported_rows = _load_prospectos_from_xlsx(file_bytes)
            except Exception as exc:
                flash(f"No pude leer el Excel: {exc}", "danger")
                return redirect(url_for("prospectos"))

            if not imported_rows:
                flash("No se encontraron prospectos válidos en el Excel.", "warning")
                return redirect(url_for("prospectos"))

            inserted = 0
            updated = 0
            for row in imported_rows:
                titulo = (row.get("titulo") or "").strip()
                descripcion = (row.get("descripcion") or "").strip()
                contacto = (row.get("contacto") or "").strip()
                telefono = (row.get("telefono") or "").strip()
                correo = (row.get("correo") or "").strip()

                if correo and not re.fullmatch(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", correo):
                    flash(f"El correo '{correo}' no es valido.", "danger")
                    return redirect(url_for("prospectos"))

                existing = Prospecto.query.filter(
                    db.func.lower(Prospecto.titulo) == titulo.lower(),
                    db.func.lower(db.func.coalesce(Prospecto.correo, "")) == correo.lower(),
                ).first()

                if existing:
                    existing.descripcion = descripcion or existing.descripcion
                    existing.contacto = contacto or existing.contacto
                    existing.telefono = telefono or existing.telefono
                    existing.correo = correo or existing.correo
                    if not (existing.status or "").strip():
                        existing.status = "PENDIENTE"
                    updated += 1
                    continue

                db.session.add(Prospecto(
                    titulo=titulo,
                    descripcion=descripcion or None,
                    contacto=contacto or None,
                    telefono=telefono or None,
                    correo=correo or None,
                    status="PENDIENTE",
                ))
                inserted += 1

            db.session.commit()
            flash(f"Importación completada. Nuevos: {inserted}. Actualizados: {updated}.", "success")
            return redirect(url_for("prospectos"))

        if action == "update":
            row_ids = request.form.getlist("row_id[]")
            titulos = request.form.getlist("titulo[]")
            descripciones = request.form.getlist("descripcion[]")
            contactos = request.form.getlist("contacto[]")
            telefonos = request.form.getlist("telefono[]")
            correos = request.form.getlist("correo[]")
            statuses = request.form.getlist("status[]")

            updated = 0
            for idx, row_id in enumerate(row_ids):
                if not str(row_id).strip().isdigit():
                    continue
                prospecto = db.session.get(Prospecto, int(row_id))
                if not prospecto:
                    continue
                require_prospecto_owner_or_admin(prospecto)

                titulo = (titulos[idx] if idx < len(titulos) else "").strip()
                descripcion = (descripciones[idx] if idx < len(descripciones) else "").strip()
                contacto = (contactos[idx] if idx < len(contactos) else "").strip()
                telefono = (telefonos[idx] if idx < len(telefonos) else "").strip()
                correo = (correos[idx] if idx < len(correos) else "").strip()
                status = _normalize_prospecto_status(statuses[idx] if idx < len(statuses) else "")

                if not titulo:
                    flash("Todos los prospectos deben tener título.", "warning")
                    return redirect(url_for("prospectos"))
                if correo and not re.fullmatch(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", correo):
                    flash(f"El correo '{correo}' no es valido.", "danger")
                    return redirect(url_for("prospectos"))

                prospecto.titulo = titulo
                prospecto.descripcion = descripcion or None
                prospecto.contacto = contacto or None
                prospecto.telefono = telefono or None
                prospecto.correo = correo or None
                prospecto.status = status
                if not prospecto.responsable:
                    prospecto.responsable = responsable_actual() or prospecto.responsable
                updated += 1

            db.session.commit()
            flash(f"Se actualizaron {updated} prospecto(s).", "success")
            return redirect(url_for("prospectos"))

        if action == "delete":
            selected_ids = [int(value) for value in request.form.getlist("selected_ids[]") if str(value).strip().isdigit()]
            if not selected_ids:
                flash("Selecciona al menos un prospecto para eliminar.", "warning")
                return redirect(url_for("prospectos"))

            items = Prospecto.query.filter(Prospecto.id.in_(selected_ids)).all()
            deleted = 0
            for prospecto in items:
                require_prospecto_owner_or_admin(prospecto)
                db.session.delete(prospecto)
                deleted += 1
            db.session.commit()
            flash(f"Se eliminaron {deleted} prospecto(s).", "success")
            return redirect(url_for("prospectos"))

        flash("Acción no válida para prospectos.", "danger")
        return redirect(url_for("prospectos"))

    rows = _load_prospectos()
    filters = _prospectos_filters_from_request()
    filtered_rows = _filter_prospectos(rows, filters)
    return render_template(
        "prospectos.html",
        title="Prospectos",
        rows=rows,
        filtered_rows=filtered_rows,
        filters=filters,
        status_options=PROSPECT_STATUS_OPTIONS,
        default_responsable=responsable_actual() or "",
    )


@app.route("/prospectos/export.xls")
@login_required
def export_prospectos_xls():
    rows = _filter_prospectos(_load_prospectos(), _prospectos_filters_from_request())
    headers = ["TITULO", "DESCRIPCION", "CONTACTO", "TELEFONO", "CORREO", "STATUS"]
    body_rows = [
        [
            row.get("titulo", ""),
            row.get("descripcion", ""),
            row.get("contacto", ""),
            row.get("telefono", ""),
            row.get("correo", ""),
            row.get("status", ""),
        ]
        for row in rows
    ]
    output_bytes = _build_simple_xls("Prospectos", headers, body_rows)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return Response(
        output_bytes,
        mimetype="application/vnd.ms-excel",
        headers={"Content-Disposition": f'attachment; filename="prospectos_{stamp}.xls"'},
    )


@app.route("/prospectos/<int:prospecto_id>/seguimiento")
@login_required
def prospecto_seguimiento(prospecto_id: int):
    prospecto = Prospecto.query.get_or_404(prospecto_id)
    return render_template(
        "prospecto_seguimiento.html",
        prospecto=prospecto,
        cliente_info=_cliente_seguimiento_payload(
            nombre=prospecto.contacto or prospecto.titulo,
            correo=prospecto.correo,
            telefono=prospecto.telefono,
            responsable=prospecto.responsable,
            titulo="Datos del cliente / prospecto",
            extras=[{"label": "Prospecto", "value": prospecto.titulo}],
        ),
        seguimientos=prospecto.seguimientos,
        mention_users=_usuarios_menciones_payload(),
        title=f"Seguimiento prospecto {prospecto.titulo}",
    )


@app.route("/prospectos/<int:prospecto_id>/seguimiento", methods=["POST"])
@login_required
def crear_prospecto_seguimiento(prospecto_id: int):
    prospecto = Prospecto.query.get_or_404(prospecto_id)
    comentario = (request.form.get("comentario") or "").strip()
    nuevo_status = _normalize_prospecto_status(request.form.get("status"))
    tagged_users = _usuarios_mencionados_en_comentario(comentario)

    if not comentario:
        flash("Escribe un comentario de seguimiento.", "warning")
        return redirect(url_for("prospecto_seguimiento", prospecto_id=prospecto.id))

    prospecto.status = nuevo_status
    autor = (responsable_actual() or "Sistema").strip()
    seg = ProspectoSeguimiento(
        prospecto_id=prospecto.id,
        usuario_id=getattr(current_user, "id", None),
        autor=autor,
        comentario=comentario,
        fecha_seguimiento=now_cdmx_naive(),
    )
    db.session.add(seg)
    db.session.flush()
    _queue_followup_messenger_reminder(
        usuario=current_user,
        module_key="prospecto",
        module_label="Prospectos",
        item_id=prospecto.id,
        item_label=prospecto.titulo or f"Prospecto #{prospecto.id}",
        seguimiento_id=seg.id,
        comentario=comentario,
        view_endpoint="prospecto_seguimiento",
        view_params={"prospecto_id": prospecto.id, "_anchor": f"seguimiento-{seg.id}"},
    )
    db.session.commit()
    try:
        _notify_tagged_followup(
            tagged_users=tagged_users,
            module_label="Prospectos",
            item_label=prospecto.titulo or f"Prospecto #{prospecto.id}",
            autor=autor,
            comentario=comentario,
            view_endpoint="prospecto_seguimiento",
            view_params={"prospecto_id": prospecto.id, "_anchor": f"seguimiento-{seg.id}"},
        )
    except Exception as exc:
        logger.exception("No se pudo notificar etiquetas del prospecto %s", prospecto.id)
        flash(f"Seguimiento guardado, pero no se pudo enviar correo a etiquetados: {exc}", "warning")
        return redirect(url_for("prospecto_seguimiento", prospecto_id=prospecto.id, _anchor=f"seguimiento-{seg.id}"))
    flash("Seguimiento guardado correctamente.", "success")
    return redirect(url_for("prospecto_seguimiento", prospecto_id=prospecto.id, _anchor=f"seguimiento-{seg.id}"))


@app.route("/prospectos/<int:prospecto_id>/seguimiento/<int:seg_id>/editar", methods=["POST"])
@login_required
def editar_prospecto_seguimiento(prospecto_id: int, seg_id: int):
    prospecto = Prospecto.query.get_or_404(prospecto_id)
    seg = ProspectoSeguimiento.query.filter_by(id=seg_id, prospecto_id=prospecto.id).first_or_404()
    require_prospecto_followup_author_or_admin(seg)

    comentario = (request.form.get("comentario") or "").strip()
    if not comentario:
        flash("El comentario no puede quedar vacío.", "warning")
        return redirect(url_for("prospecto_seguimiento", prospecto_id=prospecto.id))

    seg.comentario = comentario
    seg.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash("Seguimiento actualizado.", "success")
    return redirect(url_for("prospecto_seguimiento", prospecto_id=prospecto.id, _anchor=f"seguimiento-{seg.id}"))


@app.route("/prospectos/<int:prospecto_id>/seguimiento/<int:seg_id>/eliminar", methods=["POST"])
@login_required
def eliminar_prospecto_seguimiento(prospecto_id: int, seg_id: int):
    prospecto = Prospecto.query.get_or_404(prospecto_id)
    seg = ProspectoSeguimiento.query.filter_by(id=seg_id, prospecto_id=prospecto.id).first_or_404()
    require_prospecto_followup_author_or_admin(seg)
    db.session.delete(seg)
    db.session.commit()
    flash("Seguimiento eliminado.", "success")
    return redirect(url_for("prospecto_seguimiento", prospecto_id=prospecto.id))


@app.route("/soporte")
@login_required
def soporte_tickets():
    filters = _ticket_filters_from_request()
    rows = _load_ticket_rows({"q": "", "estado": "", "prioridad": "", "responsable": ""})
    ticket_columns = {
        estado: [row for row in rows if row["estado"] == estado]
        for estado in TICKET_STATUS_OPTIONS
    }
    total_urgentes = sum(1 for row in rows if row["prioridad"] == "URGENTE")
    responsables = sorted({
        row["responsable"].strip()
        for row in rows
        if (row.get("responsable") or "").strip()
    }, key=str.lower)
    return render_template(
        "soporte_tickets.html",
        title="Soporte - Tickets",
        rows=rows,
        filters=filters,
        status_options=TICKET_STATUS_OPTIONS,
        status_meta=TICKET_STATUS_META,
        ticket_columns=ticket_columns,
        priority_options=TICKET_PRIORITY_OPTIONS,
        category_options=TICKET_CATEGORY_OPTIONS,
        total_urgentes=total_urgentes,
        responsables=responsables,
        default_responsable=responsable_actual() or "",
    )


@app.route("/soporte/nuevo", methods=["GET", "POST"])
@login_required
def soporte_ticket_nuevo():
    if request.method == "POST":
        asunto = (request.form.get("asunto") or "").strip()
        descripcion = (request.form.get("descripcion") or "").strip()
        solicitante = (request.form.get("solicitante") or "").strip()
        correo = (request.form.get("correo") or "").strip()
        categoria = _normalize_ticket_category(request.form.get("categoria"))
        prioridad = _normalize_ticket_priority(request.form.get("prioridad"))
        responsable = (request.form.get("responsable") or "").strip() if is_admin() else (responsable_actual() or "").strip()

        if not asunto or not descripcion or not solicitante:
            flash("Captura asunto, descripción y solicitante.", "warning")
            return redirect(url_for("soporte_ticket_nuevo"))
        if correo and not re.fullmatch(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", correo):
            flash(f"El correo '{correo}' no es valido.", "danger")
            return redirect(url_for("soporte_ticket_nuevo"))

        ticket = TicketSoporte(
            asunto=asunto,
            descripcion=descripcion,
            solicitante=solicitante,
            correo=correo or None,
            telefono=None,
            empresa=None,
            categoria=categoria,
            prioridad=prioridad,
            estado="EN REVISION",
            responsable=responsable or None,
            creado_por_id=getattr(current_user, "id", None),
            creado_en=now_cdmx_naive(),
            actualizado_en=now_cdmx_naive(),
        )
        db.session.add(ticket)
        db.session.flush()
        ticket.folio = f"TCK-{ticket.id:06d}"

        try:
            saved = _save_ticket_attachments(ticket, request.files.getlist("adjuntos"))
        except ValueError as exc:
            db.session.rollback()
            flash(str(exc), "danger")
            return redirect(url_for("soporte_ticket_nuevo"))

        db.session.commit()
        try:
            _send_support_ticket_email(ticket)
            flash(f"Ticket {ticket.folio} creado correctamente y notificado a sistemas. Adjuntos: {saved}.", "success")
        except Exception as exc:
            try:
                logger.exception("No se pudo enviar correo de soporte %s", ticket.folio or ticket.id)
            except Exception:
                pass
            flash(f"Ticket {ticket.folio} creado, pero no se pudo enviar el correo: {exc}", "warning")
        return redirect(url_for("soporte_ticket_detalle", ticket_id=ticket.id))

    return render_template(
        "soporte_ticket_form.html",
        title="Nuevo ticket de soporte",
        status_options=TICKET_STATUS_OPTIONS,
        priority_options=TICKET_PRIORITY_OPTIONS,
        category_options=TICKET_CATEGORY_OPTIONS,
        default_responsable=responsable_actual() or "",
    )


@app.route("/api/soporte/<int:ticket_id>/estado", methods=["POST"])
@login_required
def api_soporte_ticket_estado(ticket_id: int):
    ticket = TicketSoporte.query.get_or_404(ticket_id)
    require_ticket_owner_or_admin(ticket)

    payload = request.get_json(silent=True) or {}
    requested_status = str(payload.get("estado") or "").strip().upper()
    if requested_status not in TICKET_STATUS_OPTIONS:
        return jsonify({"ok": False, "error": "Estado de ticket no válido."}), 400

    previous_status = _normalize_ticket_status(ticket.estado)
    if previous_status == requested_status:
        return jsonify({
            "ok": True,
            "estado": requested_status,
            "label": TICKET_STATUS_META[requested_status]["label"],
            "unchanged": True,
        })

    ticket.estado = requested_status
    ticket.actualizado_en = now_cdmx_naive()
    ticket.cerrado_en = ticket.actualizado_en if _ticket_is_closed(requested_status) else None
    db.session.commit()

    previous_label = TICKET_STATUS_META[previous_status]["label"]
    current_label = TICKET_STATUS_META[requested_status]["label"]
    email_warning = ""
    try:
        _send_support_ticket_update_email(
            ticket,
            author=(responsable_actual() or "Sistema").strip(),
            changes=[f"Estado: {previous_label} → {current_label}"],
        )
    except Exception as exc:
        logger.exception("No se pudo enviar aviso de cambio rápido del ticket %s", ticket.id)
        email_warning = str(exc)

    return jsonify({
        "ok": True,
        "estado": requested_status,
        "label": current_label,
        "updated_at": ticket.actualizado_en.strftime("%d/%m/%Y"),
        "email_warning": email_warning,
    })


@app.route("/soporte/<int:ticket_id>", methods=["GET", "POST"])
@login_required
def soporte_ticket_detalle(ticket_id: int):
    ticket = TicketSoporte.query.get_or_404(ticket_id)
    require_ticket_owner_or_admin(ticket)

    if request.method == "POST":
        action = (request.form.get("action") or "").strip().lower()

        if action == "update":
            previous = {
                "estado": _normalize_ticket_status(ticket.estado),
                "prioridad": _normalize_ticket_priority(ticket.prioridad),
                "categoria": _normalize_ticket_category(ticket.categoria),
                "responsable": (ticket.responsable or "").strip(),
            }
            ticket.estado = _normalize_ticket_status(request.form.get("estado"))
            ticket.prioridad = _normalize_ticket_priority(request.form.get("prioridad"))
            ticket.categoria = _normalize_ticket_category(request.form.get("categoria"))
            if is_admin():
                ticket.responsable = (request.form.get("responsable") or "").strip() or None
            ticket.actualizado_en = now_cdmx_naive()
            ticket.cerrado_en = now_cdmx_naive() if _ticket_is_closed(ticket.estado) else None
            db.session.commit()

            current_values = {
                "estado": _normalize_ticket_status(ticket.estado),
                "prioridad": _normalize_ticket_priority(ticket.prioridad),
                "categoria": _normalize_ticket_category(ticket.categoria),
                "responsable": (ticket.responsable or "").strip(),
            }
            labels = {
                "estado": "Estado",
                "prioridad": "Prioridad",
                "categoria": "Categoría",
                "responsable": "Responsable",
            }
            changes = [
                f"{labels[key]}: {previous[key] or 'Sin asignar'} → {current_values[key] or 'Sin asignar'}"
                for key in labels
                if previous[key] != current_values[key]
            ]
            if not changes:
                flash("No hubo cambios en el ticket.", "info")
                return redirect(url_for("soporte_ticket_detalle", ticket_id=ticket.id))

            author = (responsable_actual() or "Sistema").strip()
            try:
                recipients = _send_support_ticket_update_email(
                    ticket,
                    author=author,
                    changes=changes,
                )
                flash(
                    f"Ticket actualizado y aviso enviado a {len(recipients)} destinatario(s).",
                    "success",
                )
            except Exception as exc:
                logger.exception("No se pudo enviar aviso de actualización del ticket %s", ticket.id)
                flash(f"Ticket actualizado, pero no se pudo enviar el correo: {exc}", "warning")
            return redirect(url_for("soporte_ticket_detalle", ticket_id=ticket.id))

        if action == "comment":
            comentario = (request.form.get("comentario") or "").strip()
            tagged_users = _usuarios_mencionados_en_comentario(comentario)
            if not comentario and not any((f.filename or "").strip() for f in request.files.getlist("adjuntos")):
                flash("Escribe un comentario o adjunta una captura.", "warning")
                return redirect(url_for("soporte_ticket_detalle", ticket_id=ticket.id))

            autor = (responsable_actual() or "Soporte").strip()
            comentario_final = comentario or "Adjuntos agregados."
            seg = TicketComentario(
                ticket_id=ticket.id,
                usuario_id=getattr(current_user, "id", None),
                autor=autor,
                comentario=comentario_final,
                es_interno=bool(request.form.get("es_interno")) and is_admin(),
                creado_en=now_cdmx_naive(),
            )
            db.session.add(seg)
            db.session.flush()
            try:
                _save_ticket_attachments(ticket, request.files.getlist("adjuntos"), comentario=seg)
            except ValueError as exc:
                db.session.rollback()
                flash(str(exc), "danger")
                return redirect(url_for("soporte_ticket_detalle", ticket_id=ticket.id))

            ticket.estado = _normalize_ticket_status(ticket.estado)
            ticket.actualizado_en = now_cdmx_naive()
            db.session.commit()
            notification_errors = []
            try:
                _send_support_ticket_update_email(
                    ticket,
                    author=autor,
                    comment=comentario_final,
                    internal=seg.es_interno,
                )
            except Exception as exc:
                logger.exception("No se pudo enviar aviso de respuesta del ticket %s", ticket.id)
                notification_errors.append(f"aviso general: {exc}")
            try:
                _notify_tagged_followup(
                    tagged_users=tagged_users,
                    module_label="Soporte",
                    item_label=f"{ticket.folio or ('TCK-%06d' % ticket.id)} - {ticket.asunto}",
                    autor=autor,
                    comentario=comentario_final,
                    view_endpoint="soporte_ticket_detalle",
                    view_params={"ticket_id": ticket.id, "_anchor": f"comentario-{seg.id}"},
                )
            except Exception as exc:
                logger.exception("No se pudo notificar etiquetas del ticket %s", ticket.id)
                notification_errors.append(f"usuarios etiquetados: {exc}")
            if notification_errors:
                flash(
                    "Comentario guardado, pero falló el envío de " + "; ".join(notification_errors),
                    "warning",
                )
            else:
                flash("Comentario guardado y aviso enviado.", "success")
            return redirect(url_for("soporte_ticket_detalle", ticket_id=ticket.id, _anchor=f"comentario-{seg.id}"))

        flash("Acción no válida para el ticket.", "danger")
        return redirect(url_for("soporte_ticket_detalle", ticket_id=ticket.id))

    return render_template(
        "soporte_ticket_detalle.html",
        title=f"Ticket {ticket.folio or ticket.id}",
        ticket=ticket,
        cliente_info=_cliente_seguimiento_payload(
            nombre=ticket.solicitante,
            empresa=ticket.empresa,
            correo=ticket.correo,
            telefono=ticket.telefono,
            responsable=ticket.responsable,
            titulo="Datos del cliente / solicitante",
            extras=[{"label": "Asunto", "value": ticket.asunto}],
        ),
        comentarios=ticket.comentarios,
        adjuntos=ticket.adjuntos,
        status_options=TICKET_STATUS_OPTIONS,
        status_meta=TICKET_STATUS_META,
        ticket_status_index=TICKET_STATUS_OPTIONS.index(_normalize_ticket_status(ticket.estado)),
        priority_options=TICKET_PRIORITY_OPTIONS,
        category_options=TICKET_CATEGORY_OPTIONS,
        mention_users=_usuarios_menciones_payload(),
        ticket_public_url=_ticket_public_url,
    )


@app.route("/prospectos/export.pdf")
@login_required
def export_prospectos_pdf():
    filters = _prospectos_filters_from_request()
    rows = _filter_prospectos(_load_prospectos(), filters)

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=A4,
        leftMargin=10 * mm,
        rightMargin=10 * mm,
        topMargin=24 * mm,
        bottomMargin=38 * mm,
    )
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="EncabezadoProspectos", fontName="Helvetica", fontSize=9, leading=12, spaceAfter=4, splitLongWords=False))
    styles.add(ParagraphStyle(name="ProspectosCell", fontName="Helvetica", fontSize=7.2, leading=8.5, splitLongWords=False))
    styles.add(ParagraphStyle(name="ProspectosCenter", fontName="Helvetica", fontSize=7.2, leading=8.5, alignment=1, splitLongWords=False))

    elems = []

    def encabezado(canv, doc_):
        canv.saveState()
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.rect(0, A4[1] - 40, A4[0], 40, stroke=0, fill=1)

        logo_path = os.path.join(app.static_folder or "static", "logo.png")
        if os.path.exists(logo_path):
            try:
                img = ImageReader(logo_path)
                iw, ih = img.getSize()
                max_w = 22.5 * mm
                scale = max_w / iw
                canv.drawImage(img, 12, A4[1] - (ih * scale) - 8, width=max_w, height=ih * scale, mask="auto")
            except Exception:
                pass

        canv.setFont("Helvetica-Bold", 14)
        canv.setFillColor(colors.white)
        canv.drawRightString(A4[0] - 12, A4[1] - 18, "PROSPECTOS")
        canv.setFont("Helvetica", 10)
        canv.drawRightString(A4[0] - 12, A4[1] - 31, "Recubrimientos Especializados")
        canv.restoreState()

    def footer(canv, doc_):
        canv.saveState()
        division_path = os.path.join(app.static_folder or "static", "division.png")
        if os.path.exists(division_path):
            try:
                canv.drawImage(division_path, (A4[0] - 155 * mm) / 2, 45, width=155 * mm, height=3 * mm, mask="auto")
            except Exception:
                pass

        canv.setFont("Helvetica-Bold", 9)
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.drawCentredString(A4[0] / 2, 35, "POLIUTECH - Recubrimientos Especializados")
        canv.setFont("Helvetica", 8)
        canv.setFillColor(colors.HexColor("#333333"))
        canv.drawCentredString(A4[0] / 2, 25, "Campos Eliseos 223 Oficina 602 - Col. Polanco V Seccion - Miguel Hidalgo, CDMX 11560")
        canv.drawCentredString(A4[0] / 2, 15, "Tel: 55 5938 6530 / 55 5938 0536 - info@poliutech.com - www.poliutech.com")
        canv.restoreState()

    generated_at = now_cdmx_naive().strftime("%d/%m/%Y %H:%M")
    meta_data = [
        [
            Paragraph(f"<b>Fecha de exportación:</b> {generated_at}", styles["EncabezadoProspectos"]),
            Paragraph(f"<b>Total de registros:</b> {len(rows)}", styles["EncabezadoProspectos"]),
        ],
        [
            Paragraph("<b>Filtro título/contacto:</b>", styles["EncabezadoProspectos"]),
            Paragraph((filters.get("titulo") or filters.get("contacto") or "Todos").upper() if (filters.get("titulo") or filters.get("contacto")) else "Todos", styles["EncabezadoProspectos"]),
        ],
        [
            Paragraph("<b>Filtro status:</b>", styles["EncabezadoProspectos"]),
            Paragraph(filters.get("status") or "Todos", styles["EncabezadoProspectos"]),
        ],
    ]
    meta_tbl = Table(meta_data, colWidths=[95 * mm, 95 * mm], hAlign="LEFT")
    meta_tbl.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 10),
        ("TOPPADDING", (0, 0), (-1, -1), 0),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 1),
    ]))
    elems.append(meta_tbl)
    elems.append(Spacer(1, 6))

    data = [[
        "TITULO",
        "DESCRIPCION",
        "CONTACTO",
        "TELEFONO",
        "CORREO",
        "STATUS",
    ]]
    for row in rows:
        data.append([
            Paragraph(_truncate_pdf_text(row.get("titulo", ""), 38), styles["ProspectosCell"]),
            Paragraph(_truncate_pdf_text(row.get("descripcion", ""), 78), styles["ProspectosCell"]),
            Paragraph(_truncate_pdf_text(row.get("contacto", ""), 30), styles["ProspectosCell"]),
            Paragraph(_truncate_pdf_text(row.get("telefono", ""), 22), styles["ProspectosCenter"]),
            Paragraph(_truncate_pdf_text(row.get("correo", ""), 34), styles["ProspectosCell"]),
            Paragraph(_truncate_pdf_text(row.get("status", ""), 18), styles["ProspectosCenter"]),
        ])

    if len(data) == 1:
        data.append([
            Paragraph("-", styles["ProspectosCenter"]),
            Paragraph("No hay registros para exportar con el filtro actual.", styles["ProspectosCell"]),
            Paragraph("-", styles["ProspectosCenter"]),
            Paragraph("-", styles["ProspectosCenter"]),
            Paragraph("-", styles["ProspectosCenter"]),
            Paragraph("-", styles["ProspectosCenter"]),
        ])

    tbl = Table(
        data,
        colWidths=[28 * mm, 64 * mm, 26 * mm, 22 * mm, 34 * mm, 20 * mm],
        repeatRows=1,
        hAlign="CENTER",
    )
    tbl.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(MAR_BLUE)),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("ALIGN", (3, 0), (3, -1), "CENTER"),
        ("ALIGN", (5, 0), (5, -1), "CENTER"),
        ("GRID", (0, 0), (-1, -1), 0.25, colors.grey),
        ("FONTSIZE", (0, 0), (-1, -1), 7.2),
        ("WORDWRAP", (0, 0), (-1, -1), True),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]))
    elems.append(tbl)

    doc.build(
        elems,
        onFirstPage=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d)),
        onLaterPages=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d)),
    )

    buf.seek(0)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    response = Response(
        buf.getvalue(),
        mimetype="application/pdf",
        headers={"Content-Disposition": f'inline; filename="prospectos_{stamp}.pdf"'},
    )
    response.direct_passthrough = False
    return response


@app.route("/registro-obras", methods=["GET", "POST"])
@login_required
def registro_obras():
    rows = _load_registro_obras()

    if request.method == "POST":
        action = (request.form.get("action") or "").strip().lower()
        pending_email_rows: list[dict] = []
        if action == "add":
            send_email = (request.form.get("send_email") or "").strip().lower() in {"1", "true", "on", "yes"}
            row = _normalize_registro_obra_row({
                "numero": "",
                "obra": request.form.get("obra"),
                "ubicacion": request.form.get("ubicacion"),
                "encargado": request.form.get("encargado"),
                "puesto": request.form.get("puesto"),
                "telefono": request.form.get("telefono"),
                "correo": request.form.get("correo"),
                "responsable": request.form.get("responsable"),
            }, len(rows) + 1)
            if not any([row["obra"], row["ubicacion"], row["encargado"], row["puesto"], row["telefono"], row["correo"], row["responsable"]]):
                flash("Captura al menos un dato antes de agregar el registro.", "warning")
                return redirect(url_for("registro_obras"))
            if send_email and not row["correo"]:
                flash("Debes capturar un correo si activas ENVIAR CORREO.", "danger")
                return redirect(url_for("registro_obras"))
            try:
                _parse_email_list(row["correo"])
            except ValueError as e:
                flash(str(e), "danger")
                return redirect(url_for("registro_obras"))
            if not is_admin():
                row["responsable"] = responsable_actual() or row["responsable"]
            row["numero"] = str(len(rows) + 1)
            rows.append(row)
            if send_email:
                pending_email_rows.append(row)
            if send_email:
                flash("Registro agregado.", "success")
            else:
                flash("Registro agregado.", "success")
        elif action == "update":
            row_ids = request.form.getlist("row_id[]")
            obras = request.form.getlist("obra[]")
            ubicaciones = request.form.getlist("ubicacion[]")
            encargados = request.form.getlist("encargado[]")
            puestos = request.form.getlist("puesto[]")
            telefonos = request.form.getlist("telefono[]")
            correos = request.form.getlist("correo[]")
            responsables = request.form.getlist("responsable[]")
            updated_rows = []
            for idx, row_id in enumerate(row_ids):
                numeric_row_id = int(row_id or idx + 1)
                row = _normalize_registro_obra_row({
                    "id": numeric_row_id,
                    "numero": "",
                    "obra": obras[idx] if idx < len(obras) else "",
                    "ubicacion": ubicaciones[idx] if idx < len(ubicaciones) else "",
                    "encargado": encargados[idx] if idx < len(encargados) else "",
                    "puesto": puestos[idx] if idx < len(puestos) else "",
                    "telefono": telefonos[idx] if idx < len(telefonos) else "",
                    "correo": correos[idx] if idx < len(correos) else "",
                    "responsable": responsables[idx] if idx < len(responsables) else "",
                }, numeric_row_id)
                if not any([row["obra"], row["ubicacion"], row["encargado"], row["puesto"], row["telefono"], row["correo"], row["responsable"]]):
                    continue
                try:
                    _parse_email_list(row["correo"])
                except ValueError as e:
                    flash(str(e), "danger")
                    return redirect(url_for("registro_obras"))
                if not is_admin():
                    row["responsable"] = responsable_actual() or row["responsable"]
                updated_rows.append(row)
            rows = updated_rows
            flash("Registros actualizados.", "success")
        elif action == "import":
            uploaded = request.files.get("import_file")
            if not uploaded or not (uploaded.filename or "").strip():
                flash("Selecciona un archivo Excel para importar.", "warning")
                return redirect(url_for("registro_obras"))

            import_responsable = (request.form.get("import_responsable") or "").strip()
            if not is_admin():
                import_responsable = responsable_actual() or import_responsable

            try:
                imported_rows = _load_registro_obras_from_xlsx(uploaded.read(), default_responsable=import_responsable)
            except Exception:
                imported_rows = []

            if not imported_rows:
                flash("No se encontraron registros válidos en el Excel.", "warning")
                return redirect(url_for("registro_obras"))

            existing_keys = {_registro_obra_duplicate_key(row) for row in rows}
            accepted_rows = []
            skipped_duplicates = 0
            for imported in imported_rows:
                try:
                    _parse_email_list(imported["correo"])
                except ValueError as e:
                    flash(f"{e} en el archivo importado.", "danger")
                    return redirect(url_for("registro_obras"))
                if not is_admin():
                    imported["responsable"] = responsable_actual() or imported["responsable"]
                duplicate_key = _registro_obra_duplicate_key(imported)
                if duplicate_key in existing_keys:
                    skipped_duplicates += 1
                    continue
                existing_keys.add(duplicate_key)
                accepted_rows.append(imported)
                rows.append(imported)

            if not accepted_rows:
                flash("No se importaron registros nuevos; todos ya existían.", "warning")
                return redirect(url_for("registro_obras"))

            message = f"Se importaron {len(accepted_rows)} registros desde Excel."
            if skipped_duplicates:
                message += f" Se omitieron {skipped_duplicates} duplicados."
            flash(message, "success")
        elif action == "delete":
            selected_ids = {int(value) for value in request.form.getlist("selected_ids[]") if str(value).strip().isdigit()}
            rows = [row for row in rows if int(row.get("id", 0) or 0) not in selected_ids]
            flash("Registros eliminados.", "success")

        for idx, row in enumerate(rows, start=1):
            row["numero"] = str(idx)
        _save_registro_obras(rows)
        for row in rows:
            _sync_cliente_from_registro_obra(row)
        db.session.commit()
        if pending_email_rows:
            email_errors = []
            email_sent = 0
            for row in pending_email_rows:
                try:
                    _send_registro_obra_email(row)
                    email_sent += 1
                except Exception as e:
                    email_errors.append(f"{row.get('obra') or row.get('encargado') or row.get('correo')}: {e}")
            if email_sent:
                flash("Envío de correo exitoso.", "success")
            if email_errors:
                flash("No se pudo enviar: " + " | ".join(email_errors), "warning")
        return redirect(url_for("registro_obras"))

    filters = _registro_obras_filters_from_request()
    filtered_rows = _filter_registro_obras(rows, filters)
    accessible_rows = _filter_registro_obras(rows, {"obra": "", "responsable": ""})
    responsables_registrados = sorted(
        {
            str(row.get("responsable") or "").strip()
            for row in accessible_rows
            if str(row.get("responsable") or "").strip()
        },
        key=str.casefold,
    )
    return render_template(
        "registro_obras.html",
        title="Registro de obras",
        rows=rows,
        filtered_rows=filtered_rows,
        filters=filters,
        responsables_registrados=responsables_registrados,
        default_responsable=responsable_actual() or "",
        default_numero=str(len(rows) + 1),
    )


@app.route("/registro-obras/<int:registro_id>/seguimiento")
@login_required
def registro_obra_seguimiento(registro_id: int):
    registro = RegistroObra.query.get_or_404(registro_id)
    require_registro_obra_owner_or_admin(registro)
    return render_template(
        "registro_obra_seguimiento.html",
        registro=registro,
        cliente_info=_cliente_seguimiento_payload(
            nombre=registro.encargado or registro.obra,
            correo=registro.correo,
            telefono=registro.telefono,
            direccion=registro.ubicacion,
            responsable=registro.responsable,
            titulo="Datos del cliente / obra",
            extras=[
                {"label": "Obra", "value": registro.obra},
                {"label": "Puesto", "value": registro.puesto},
            ],
        ),
        seguimientos=registro.seguimientos,
        mention_users=_usuarios_menciones_payload(),
        title=f"Seguimiento obra {registro.obra}",
    )


@app.route("/registro-obras/<int:registro_id>/seguimiento", methods=["POST"])
@login_required
def crear_registro_obra_seguimiento(registro_id: int):
    registro = RegistroObra.query.get_or_404(registro_id)
    require_registro_obra_owner_or_admin(registro)
    comentario = (request.form.get("comentario") or "").strip()
    tagged_users = _usuarios_mencionados_en_comentario(comentario)

    if not comentario:
        flash("Escribe un comentario de seguimiento.", "warning")
        return redirect(url_for("registro_obra_seguimiento", registro_id=registro.id))

    autor = (responsable_actual() or "Sistema").strip()
    seg = RegistroObraSeguimiento(
        registro_obra_id=registro.id,
        usuario_id=getattr(current_user, "id", None),
        autor=autor,
        comentario=comentario,
        fecha_seguimiento=now_cdmx_naive(),
        actualizado_en=now_cdmx_naive(),
    )
    db.session.add(seg)
    db.session.flush()
    _queue_followup_messenger_reminder(
        usuario=current_user,
        module_key="registro-obra",
        module_label="Registro de obras",
        item_id=registro.id,
        item_label=registro.obra or f"Obra #{registro.id}",
        seguimiento_id=seg.id,
        comentario=comentario,
        view_endpoint="registro_obra_seguimiento",
        view_params={"registro_id": registro.id, "_anchor": f"seguimiento-{seg.id}"},
    )
    db.session.commit()
    try:
        _notify_tagged_followup(
            tagged_users=tagged_users,
            module_label="Registro de obras",
            item_label=registro.obra or f"Obra #{registro.id}",
            autor=autor,
            comentario=comentario,
            view_endpoint="registro_obra_seguimiento",
            view_params={"registro_id": registro.id, "_anchor": f"seguimiento-{seg.id}"},
        )
    except Exception as exc:
        logger.exception("No se pudo notificar etiquetas de obra %s", registro.id)
        flash(f"Seguimiento guardado, pero no se pudo enviar correo a etiquetados: {exc}", "warning")
        return redirect(url_for("registro_obra_seguimiento", registro_id=registro.id, _anchor=f"seguimiento-{seg.id}"))
    flash("Seguimiento de obra guardado correctamente.", "success")
    return redirect(url_for("registro_obra_seguimiento", registro_id=registro.id, _anchor=f"seguimiento-{seg.id}"))


@app.route("/registro-obras/<int:registro_id>/seguimiento/<int:seg_id>/editar", methods=["POST"])
@login_required
def editar_registro_obra_seguimiento(registro_id: int, seg_id: int):
    registro = RegistroObra.query.get_or_404(registro_id)
    require_registro_obra_owner_or_admin(registro)
    seg = RegistroObraSeguimiento.query.filter_by(id=seg_id, registro_obra_id=registro.id).first_or_404()
    require_registro_obra_followup_author_or_admin(seg)

    comentario = (request.form.get("comentario") or "").strip()
    if not comentario:
        flash("El comentario no puede quedar vacío.", "warning")
        return redirect(url_for("registro_obra_seguimiento", registro_id=registro.id))

    seg.comentario = comentario
    seg.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash("Seguimiento actualizado.", "success")
    return redirect(url_for("registro_obra_seguimiento", registro_id=registro.id, _anchor=f"seguimiento-{seg.id}"))


@app.route("/registro-obras/<int:registro_id>/seguimiento/<int:seg_id>/eliminar", methods=["POST"])
@login_required
def eliminar_registro_obra_seguimiento(registro_id: int, seg_id: int):
    registro = RegistroObra.query.get_or_404(registro_id)
    require_registro_obra_owner_or_admin(registro)
    seg = RegistroObraSeguimiento.query.filter_by(id=seg_id, registro_obra_id=registro.id).first_or_404()
    require_registro_obra_followup_author_or_admin(seg)
    db.session.delete(seg)
    db.session.commit()
    flash("Seguimiento eliminado.", "success")
    return redirect(url_for("registro_obra_seguimiento", registro_id=registro.id))


@app.route("/registro-obras/export.xlsx")
@login_required
def export_registro_obras_xlsx():
    filters = _registro_obras_filters_from_request()
    rows = _filter_registro_obras(_load_registro_obras(), filters)
    body_rows = [
        ["", "", "", "", "", "", "", ""],
        ["", "", "", "", "", "", "", ""],
        ["", "", "", "", "", "", "", ""],
        ["N°", "OBRA", "UBICACIÓN", "ENCARGADO", "PUESTO", "TELEFONO", "CORREO", "RESPONSABLE"],
    ]
    for row in rows:
        body_rows.append([
            row.get("numero", ""),
            row.get("obra", ""),
            row.get("ubicacion", ""),
            row.get("encargado", ""),
            row.get("puesto", ""),
            row.get("telefono", ""),
            row.get("correo", ""),
            row.get("responsable", ""),
        ])

    output_bytes = _build_matrix_xlsx("Registro Obras", body_rows, column_widths=[10, 34, 28, 24, 20, 18, 32, 18])
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return Response(
        output_bytes,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="registro_obras_{stamp}.xlsx"'},
    )


@app.route("/api/mobile/login", methods=["POST"])
def api_mobile_login():
    payload = request.get_json(silent=True) or {}
    nombre = (payload.get("nombre") or payload.get("usuario") or "").strip()
    password = str(payload.get("password") or "").strip()
    if not nombre or not password:
        return _mobile_json_error("Faltan credenciales.", 400)

    user = Usuario.query.filter(db.func.lower(Usuario.nombre) == nombre.lower()).first()
    if not user or not user.check_password(password):
        return _mobile_json_error("Credenciales incorrectas.", 401)

    return jsonify({
        "ok": True,
        "token": _issue_mobile_token(user),
        "user": {
            "id": user.id,
            "nombre": user.nombre,
            "rol": user.rol,
            "email": user.correo or "",
            "correo": user.correo or "",
            "responsable": _mobile_user_responsable(user),
        },
    })


@app.route("/api/mobile/push-token", methods=["POST"])
@require_mobile_auth
def api_mobile_push_token_register():
    payload = request.get_json(silent=True) or {}
    token = (payload.get("token") or "").strip()
    if not token:
        return _mobile_json_error("Falta el token push.", 400)

    user = g.mobile_user
    device = _upsert_mobile_device(
        user,
        token=token,
        plataforma=(payload.get("platform") or "android"),
        device_name=(payload.get("device_name") or ""),
        app_version=(payload.get("app_version") or ""),
    )
    return jsonify({
        "ok": True,
        "device": {
            "id": device.id,
            "platform": device.plataforma,
            "active": bool(device.is_active),
        },
        "firebase_configured": bool(_firebase_is_configured()),
    })


@app.route("/api/mobile/session-token", methods=["GET"])
@login_required
def api_mobile_session_token():
    user = current_user
    return jsonify({
        "ok": True,
        "token": _issue_mobile_token(user),
        "user": {
            "id": user.id,
            "nombre": user.nombre,
            "rol": user.rol,
            "email": user.correo or "",
            "correo": user.correo or "",
            "responsable": _mobile_user_responsable(user),
        },
    })


@app.route("/api/mobile/push-token", methods=["DELETE"])
@require_mobile_auth
def api_mobile_push_token_unregister():
    payload = request.get_json(silent=True) or {}
    token = (payload.get("token") or "").strip()
    if not token:
        return _mobile_json_error("Falta el token push.", 400)
    _deactivate_mobile_device(token)
    return jsonify({"ok": True})


@app.route("/api/mobile/registro-obras", methods=["GET"])
@require_mobile_auth
def api_mobile_registro_obras_list():
    user = g.mobile_user
    rows = _load_registro_obras()
    items = _filter_registro_obras_for_mobile(
        rows,
        user,
        obra=request.args.get("obra", ""),
        responsable=request.args.get("responsable", ""),
    )
    return jsonify({"ok": True, "items": items})


@app.route("/api/mobile/cotizaciones/pendientes", methods=["GET"])
@require_mobile_auth
def api_mobile_pending_quotes():
    query = Cotizacion.query.outerjoin(Cliente, Cotizacion.cliente_id == Cliente.id)
    query = query.filter(Cotizacion.eliminada_en.is_(None))
    query = query.filter(db.func.upper(Cotizacion.estatus_aprobacion).in_(["EN REVISIÓN", "EN REVISION"]))
    region = normalize_region(request.args.get("region"))
    query = query.filter(_cotizacion_region_predicate(region))

    items = []
    for cot in query.order_by(Cotizacion.fecha.desc()).limit(100).all():
        items.append({
            "id": cot.id,
            "folio": cot.folio or "",
            "fecha": cot.fecha.isoformat() if cot.fecha else "",
            "estatus": cot.estatus or "",
            "estatus_aprobacion": cot.estatus_aprobacion or "EN REVISIÓN",
            "region": cot.region or "MÉXICO",
            "especialidad": cot.especialidad or "",
            "total": cot.total or 0,
            "responsable": cot.responsable or "",
            "proyecto": cot.proyecto or "",
            "cliente": cot.cliente.nombre_cliente if cot.cliente else "",
            "pdf_url": _mobile_quote_pdf_url(cot.id),
        })
    return jsonify({"ok": True, "items": items, "valid_regiones": REGIONES_COTIZACION})


@app.route("/api/mobile/dashboard/summary", methods=["GET"])
@require_mobile_auth
def api_mobile_dashboard_summary():
    query = _cotizaciones_activas_query()
    region = normalize_region(request.args.get("region"))
    query = query.filter(_cotizacion_region_predicate(region))

    total_cotizaciones = query.count()
    total_importe = float(
        query.with_entities(db.func.coalesce(db.func.sum(Cotizacion.total), 0)).scalar() or 0
    )
    rows = (
        query.with_entities(Cotizacion.estatus, db.func.count(Cotizacion.id))
        .group_by(Cotizacion.estatus)
        .all()
    )
    by_status = {status: 0 for status in VALID_ESTATUS}
    for status, count in rows:
        by_status[(status or "").strip().upper()] = int(count or 0)

    region_rows = (
        query.with_entities(Cotizacion.region, db.func.count(Cotizacion.id))
        .group_by(Cotizacion.region)
        .all()
    )
    by_region = {region: 0 for region in REGIONES_COTIZACION}
    for region_value, count in region_rows:
        by_region[normalize_region(region_value)] += int(count or 0)

    return jsonify({
        "ok": True,
        "kpis": {
            "total_cotizaciones": int(total_cotizaciones),
            "total_importe": total_importe,
        },
        "status_breakdown": by_status,
        "region_breakdown": by_region,
        "valid_estatus": VALID_ESTATUS,
        "valid_regiones": REGIONES_COTIZACION,
    })


@app.route("/api/mobile/cotizaciones", methods=["GET"])
@require_mobile_auth
def api_mobile_quotes():
    estatus = (request.args.get("estatus") or "").strip().upper()
    region = normalize_region(request.args.get("region"))
    query = Cotizacion.query.outerjoin(Cliente, Cotizacion.cliente_id == Cliente.id)
    query = query.filter(Cotizacion.eliminada_en.is_(None))
    if estatus:
        query = query.filter(Cotizacion.estatus == estatus)
    query = query.filter(_cotizacion_region_predicate(region))

    items = []
    for cot in query.order_by(Cotizacion.fecha.desc()).all():
        items.append({
            "id": cot.id,
            "folio": cot.folio or "",
            "fecha": cot.fecha.isoformat() if cot.fecha else "",
            "estatus": cot.estatus or "",
            "estatus_aprobacion": cot.estatus_aprobacion or "EN REVISIÓN",
            "region": cot.region or "MÉXICO",
            "especialidad": cot.especialidad or "",
            "total": cot.total or 0,
            "responsable": cot.responsable or "",
            "proyecto": cot.proyecto or "",
            "cliente": cot.cliente.nombre_cliente if cot.cliente else "",
            "pdf_url": _mobile_quote_pdf_url(cot.id),
        })
    return jsonify({"ok": True, "items": items, "valid_estatus": VALID_ESTATUS, "valid_regiones": REGIONES_COTIZACION})


@app.route("/api/mobile/cotizaciones/voz", methods=["POST"])
@require_mobile_auth
def api_mobile_voice_quote():
    payload = request.get_json(silent=True) or {}
    command_raw = str(payload.get("comando") or payload.get("transcript") or "").strip()
    client_override = str(payload.get("cliente") or "").strip()
    notes = str(payload.get("notas") or "").strip()
    conditions_raw = str(payload.get("condiciones") or payload.get("condiciones_raw") or "").strip()
    confirmar = bool(payload.get("confirmar"))
    if not command_raw:
        return _mobile_json_error("Dicta o escribe un comando antes de continuar.", 400)

    try:
        preview = _voice_preview_payload_for_mobile(
            command_raw=command_raw,
            user=g.mobile_user,
            client_override=client_override,
            notes=notes,
            conditions_raw=conditions_raw,
        )
        header_data = preview.setdefault("datos_encabezado", {})
        header_data["region"] = normalize_region(payload.get("region"))
    except ValueError as exc:
        return _mobile_json_error(str(exc), 400)
    except Exception as exc:
        try:
            logger.exception("Error interpretando cotización por voz")
        except Exception:
            pass
        return _mobile_json_error(f"No se pudo interpretar el comando: {exc}", 500)

    if not confirmar:
        return jsonify({
            "ok": True,
            "modo": "preview",
            "preview": preview,
        })

    cot = _create_mobile_voice_quote(preview, g.mobile_user)
    return jsonify({
        "ok": True,
        "modo": "created",
        "preview": preview,
        "cotizacion": {
            "id": cot.id,
            "folio": cot.folio or "",
            "estatus": cot.estatus or "",
            "estatus_aprobacion": cot.estatus_aprobacion or "EN REVISIÓN",
            "region": cot.region or "MÉXICO",
            "especialidad": cot.especialidad or "",
            "total": float(cot.total or 0),
            "cliente": cot.cliente.nombre_cliente if cot.cliente else "",
            "pdf_url": _mobile_quote_pdf_url(cot.id),
        },
        "mensaje": f"Cotización {cot.folio} creada desde comando de voz.",
    }), 201


@app.route("/api/mobile/cotizaciones/voz/transcribir", methods=["POST"])
@require_mobile_auth
def api_mobile_voice_transcribe():
    uploaded = request.files.get("audio")
    target = (request.form.get("target") or request.args.get("target") or "comando").strip().lower()
    if not uploaded or not (uploaded.filename or "").strip():
        return _mobile_json_error("Adjunta un archivo de audio antes de transcribir.", 400)

    try:
        audio_bytes = uploaded.read()
        transcript = _voice_transcribe_audio_bytes(
            audio_bytes=audio_bytes,
            filename=uploaded.filename or "voz.m4a",
            mime_type=uploaded.mimetype or mimetypes.guess_type(uploaded.filename or "")[0] or "application/octet-stream",
        )
    except ValueError as exc:
        return _mobile_json_error(str(exc), 400)
    except RuntimeError as exc:
        return _mobile_json_error(str(exc), 503)
    except Exception as exc:
        try:
            logger.exception("Error transcribiendo audio de voz")
        except Exception:
            pass
        return _mobile_json_error(f"No se pudo transcribir el audio: {exc}", 500)

    return jsonify({
        "ok": True,
        "target": target,
        "transcript": transcript,
    })


@app.route("/api/mobile/cotizaciones/<int:cot_id>/estatus", methods=["POST"])
@require_mobile_auth
def api_mobile_update_quote_status(cot_id: int):
    user = g.mobile_user
    cot = _cotizacion_activa_or_404(cot_id)
    if not _mobile_user_is_admin(user):
        if (cot.responsable or "").strip().lower() != _mobile_user_responsable(user).lower():
            return _mobile_json_error("No autorizado para esta cotización.", 403)

    payload = request.get_json(silent=True) or {}
    nuevo = (payload.get("estatus") or "").strip().upper()
    if nuevo not in VALID_ESTATUS:
        return _mobile_json_error("Estatus inválido.", 400)

    anterior = (cot.estatus or "").strip().upper()
    if nuevo == anterior:
        return jsonify({"ok": True, "folio": cot.folio or "", "estatus": nuevo, "mensaje": "Sin cambios."})

    cot.estatus = nuevo
    db.session.commit()

    try:
        _send_quote_status_push(cot, anterior, nuevo)
    except Exception as exc:
        logger.warning("Push de estatus móvil fallida: %s", exc)

    try:
        body = (
            f"🔄 *Actualización de estatus*\\n"
            f"Folio: *{cot.folio}*\\n"
            f"Anterior: {anterior}\\n"
            f"Nuevo: *{nuevo}*\\n"
            f"Total: {money(cot.total)}"
        )
        send_whatsapp_multi(ADMIN_LIST, body)
    except Exception as exc:
        logger.warning("WhatsApp de estatus móvil falló: %s", exc)

    return jsonify({
        "ok": True,
        "folio": cot.folio or "",
        "estatus": nuevo,
        "mensaje": f"Estatus de la cotización {cot.folio} actualizado a {nuevo}.",
    })


@app.route("/api/mobile/cotizaciones/<int:cot_id>/revision", methods=["POST"])
@require_mobile_auth
def api_mobile_quote_review_decision(cot_id: int):
    user = g.mobile_user
    user_name = (_mobile_user_responsable(user) or getattr(user, "nombre", "") or "").strip().lower()
    user_email = (getattr(user, "correo", "") or "").strip().lower()
    if user.id != 18 and not user_name.startswith("hansel") and user_email != "hjaramillo@poliutech.com":
        return _mobile_json_error("Solo Hansel puede aprobar o rechazar cotizaciones.", 403)

    cot = _cotizacion_activa_or_404(cot_id)
    payload = request.get_json(silent=True) or {}
    action = (payload.get("action") or "").strip().lower()
    reason = (payload.get("reason") or payload.get("motivo") or "").strip()
    status_by_action = {
        "approve": "APROBADA",
        "approved": "APROBADA",
        "aprobar": "APROBADA",
        "reject": "RECHAZADA",
        "rejected": "RECHAZADA",
        "rechazar": "RECHAZADA",
    }
    selected_status = status_by_action.get(action)
    if not selected_status:
        return _mobile_json_error("Acción inválida.", 400)
    if selected_status == "RECHAZADA" and not reason:
        return _mobile_json_error("Captura el motivo del rechazo.", 400)

    author = _mobile_user_responsable(user) or getattr(user, "nombre", "") or "Hansel"
    seg = _apply_quote_review_decision(
        cot,
        selected_status,
        reason,
        actor=user,
        author_label=f"Revision movil: {author}",
    )
    return jsonify({
        "ok": True,
        "cotizacion": _mobile_quote_to_json(cot),
        "seguimiento_id": seg.id,
        "estatus": selected_status,
        "reason": reason,
    })


@app.route("/api/mobile/cotizaciones/<int:cot_id>/seguimiento/<int:seg_id>", methods=["GET"])
@require_mobile_auth
def api_mobile_quote_followup_detail(cot_id: int, seg_id: int):
    user = g.mobile_user
    cot = _cotizacion_activa_or_404(cot_id)
    if not _mobile_user_can_access_quote(user, cot):
        return _mobile_json_error("No autorizado para esta cotización.", 403)

    seg = CotizacionSeguimiento.query.filter_by(id=seg_id, cotizacion_id=cot.id).first()
    if not seg:
        return _mobile_json_error("Seguimiento no encontrado.", 404)

    return jsonify({
        "ok": True,
        "cotizacion": {
            "id": cot.id,
            "folio": cot.folio or "",
            "estatus": cot.estatus or "",
            "estatus_aprobacion": cot.estatus_aprobacion or "EN REVISIÓN",
            "region": cot.region or "MÉXICO",
            "especialidad": cot.especialidad or "",
            "responsable": cot.responsable or "",
            "cliente": cot.cliente.nombre_cliente if cot.cliente else "",
        },
        "seguimiento": {
            "id": seg.id,
            "autor": seg.autor or "",
            "comentario": seg.comentario or "",
            "fecha": seg.fecha_seguimiento.isoformat() if seg.fecha_seguimiento else "",
            "actualizado_en": seg.actualizado_en.isoformat() if seg.actualizado_en else "",
        },
    })


@app.route("/api/mobile/cotizaciones/<int:cot_id>/pdf", methods=["GET"])
@require_mobile_auth
def api_mobile_quote_pdf(cot_id: int):
    cot = _cotizacion_activa_or_404(cot_id)
    if not _mobile_user_can_access_quote(g.mobile_user, cot):
        return _mobile_json_error("No autorizado para esta cotización.", 403)
    return _build_cotizacion_pdf_response(cot)


@app.route("/api/mobile/registro-obras", methods=["POST"])
@require_mobile_auth
def api_mobile_registro_obras_create():
    user = g.mobile_user
    rows = _load_registro_obras()
    payload = request.get_json(silent=True) or {}
    send_email = bool(payload.get("send_email"))
    row = _normalize_registro_obra_row({
        "numero": "",
        "obra": payload.get("obra"),
        "ubicacion": payload.get("ubicacion"),
        "encargado": payload.get("encargado"),
        "puesto": payload.get("puesto"),
        "telefono": payload.get("telefono"),
        "correo": payload.get("correo"),
        "responsable": payload.get("responsable"),
    }, len(rows) + 1)

    if not row["obra"]:
        return _mobile_json_error("El campo 'obra' es obligatorio.", 400)
    if send_email and not row["correo"]:
        return _mobile_json_error("Debes capturar un correo si activas ENVIAR CORREO.", 400)
    try:
        _parse_email_list(row["correo"])
    except ValueError as e:
        return _mobile_json_error(str(e), 400)
    if not _mobile_user_is_admin(user):
        row["responsable"] = _mobile_user_responsable(user)

    row["numero"] = str(len(rows) + 1)
    rows.append(row)
    _save_registro_obras(rows)
    _sync_cliente_from_registro_obra(row)
    db.session.commit()
    if send_email:
        try:
            _send_registro_obra_email(row)
        except Exception as e:
            return jsonify({"ok": True, "item": row, "email_warning": str(e)}), 201
    return jsonify({"ok": True, "item": row}), 201


@app.route("/api/mobile/registro-obras/<int:item_id>", methods=["PUT"])
@require_mobile_auth
def api_mobile_registro_obras_update(item_id: int):
    user = g.mobile_user
    rows = _load_registro_obras()
    target = next((row for row in rows if int(row.get("id", 0) or 0) == item_id), None)
    if not target:
        return _mobile_json_error("Registro no encontrado.", 404)

    owner = (target.get("responsable") or "").strip().lower()
    if not _mobile_user_is_admin(user) and owner != _mobile_user_responsable(user).lower():
        return _mobile_json_error("No autorizado.", 403)

    payload = request.get_json(silent=True) or {}
    send_email = bool(payload.get("send_email"))
    updated = _normalize_registro_obra_row({
        "id": target.get("id"),
        "numero": target.get("numero"),
        "obra": payload.get("obra"),
        "ubicacion": payload.get("ubicacion"),
        "encargado": payload.get("encargado"),
        "puesto": payload.get("puesto"),
        "telefono": payload.get("telefono"),
        "correo": payload.get("correo"),
        "responsable": payload.get("responsable"),
    }, item_id)
    if not updated["obra"]:
        return _mobile_json_error("El campo 'obra' es obligatorio.", 400)
    if send_email and not updated["correo"]:
        return _mobile_json_error("Debes capturar un correo si activas ENVIAR CORREO.", 400)
    try:
        _parse_email_list(updated["correo"])
    except ValueError as e:
        return _mobile_json_error(str(e), 400)
    if not _mobile_user_is_admin(user):
        updated["responsable"] = _mobile_user_responsable(user)

    target.update(updated)
    for idx, row in enumerate(rows, start=1):
        row["numero"] = str(idx)
    _save_registro_obras(rows)
    _sync_cliente_from_registro_obra(target)
    db.session.commit()
    if send_email:
        try:
            _send_registro_obra_email(target)
        except Exception as e:
            return jsonify({"ok": True, "item": target, "email_warning": str(e)})
    return jsonify({"ok": True, "item": target})


@app.route("/api/mobile/registro-obras/bulk-delete", methods=["POST"])
@require_mobile_auth
def api_mobile_registro_obras_bulk_delete():
    user = g.mobile_user
    rows = _load_registro_obras()
    payload = request.get_json(silent=True) or {}
    raw_ids = payload.get("ids") or []
    if not isinstance(raw_ids, list):
        return _mobile_json_error("El campo 'ids' debe ser una lista.", 400)
    selected_ids = {int(value) for value in raw_ids if str(value).strip().isdigit()}
    if not selected_ids:
        return _mobile_json_error("No se enviaron ids válidos.", 400)

    kept = []
    deleted = 0
    for row in rows:
        row_id = int(row.get("id", 0) or 0)
        owner = (row.get("responsable") or "").strip().lower()
        can_delete = _mobile_user_is_admin(user) or owner == _mobile_user_responsable(user).lower()
        if row_id in selected_ids and can_delete:
            deleted += 1
            continue
        kept.append(row)

    for idx, row in enumerate(kept, start=1):
        row["numero"] = str(idx)
    _save_registro_obras(kept)
    db.session.commit()
    return jsonify({"ok": True, "deleted": deleted})


@app.route("/admin/cotizaciones/importar", methods=["GET", "POST"])
@login_required
def importar_cotizacion_externa():
    if not is_admin():
        abort(403)

    detected = None

    if request.method == "POST":
        uploaded = request.files.get("cotizacion_pdf")
        responsable_destino = responsable_actual()
        if not responsable_destino:
            abort(403, description="No se pudo identificar al usuario de la sesión.")

        if not uploaded or not (uploaded.filename or "").strip():
            flash("Selecciona un PDF antes de importar.", "danger")
        else:
            try:
                pdf_bytes = uploaded.read()
                if not pdf_bytes:
                    raise ValueError("El archivo PDF llego vacio.")

                payload = build_import_payload_from_pdf(
                    pdf_bytes,
                    uploaded.filename or "cotizacion.pdf",
                    responsable_hint=responsable_destino,
                )
                region_form = normalize_region(request.form.get("region"), default="")
                if not region_form:
                    raise ValueError("Selecciona una región válida para la cotización.")
                payload["region"] = region_form
                detected = _normalize_import_payload(payload)
                subtotal_detectado = sum((it.get("cantidad") or 0) * (it.get("precio_unitario") or 0) for it in detected["items"])
                total_detectado = subtotal_detectado * (1 + ((detected.get("iva_porc") or 0) / 100.0))
                detected["total_calculado"] = fmt(total_detectado)
                cot = import_external_quote_payload(payload, source_label=uploaded.filename or "cotizacion.pdf")
                flash(f"Cotizacion importada correctamente: {cot.folio}", "success")
                return redirect(url_for("view_cotizacion", cot_id=cot.id))
            except Exception as e:
                try:
                    print(f"[IMPORTADOR PDF] ERROR: {e}", file=sys.stderr)
                    traceback.print_exc()
                except Exception:
                    pass
                flash(f"No se pudo importar la cotizacion: {e}", "danger")

    return render_template(
        "cotizacion_import.html",
        title="Importar cotizacion - Sistema MAR",
        detected=detected,
        regiones_cotizacion=REGIONES_COTIZACION,
    )
@app.route("/admin/catalogos")
@login_required
def admin_catalogos():
    page_clientes = request.args.get("page_clientes", 1, type=int)
    page_conceptos = request.args.get("page_conceptos", 1, type=int)
    q_clientes = (request.args.get("q_clientes") or "").strip()
    q_conceptos = (request.args.get("q_conceptos") or "").strip()

    qc = Cliente.query
    if not is_admin():
        qc = qc.filter(Cliente.responsable == responsable_actual())
    if q_clientes:
        like_clientes = f"%{q_clientes}%"
        qc = qc.filter(or_(
            Cliente.nombre_cliente.ilike(like_clientes),
            Cliente.empresa.ilike(like_clientes),
            Cliente.responsable.ilike(like_clientes),
            Cliente.correo.ilike(like_clientes),
            Cliente.telefono.ilike(like_clientes),
            Cliente.rfc.ilike(like_clientes),
        ))

    conceptos_q = Concepto.query
    if q_conceptos:
        like_conceptos = f"%{q_conceptos}%"
        conceptos_q = conceptos_q.filter(or_(
            Concepto.nombre_concepto.ilike(like_conceptos),
            Concepto.unidad.ilike(like_conceptos),
            Concepto.sistema.ilike(like_conceptos),
            Concepto.descripcion.ilike(like_conceptos),
        ))

    clientes_pag = qc.order_by(Cliente.id.desc()).paginate(page=page_clientes, per_page=10, error_out=False)
    conceptos_pag = conceptos_q.order_by(Concepto.id.desc()).paginate(page=page_conceptos, per_page=10, error_out=False)

    return render_template(
        "admin_catalogos.html",
        title="Admin Catálogos",
        clientes=clientes_pag.items,
        clientes_pag=clientes_pag,
        conceptos=conceptos_pag.items,
        conceptos_pag=conceptos_pag,
        q_clientes=q_clientes,
        q_conceptos=q_conceptos,
    )


def _client_directory_query(search: str = ""):
    """Aplica una sola vez las reglas de acceso y búsqueda del directorio."""
    query = Cliente.query
    if not is_admin():
        query = query.filter(Cliente.responsable == responsable_actual())
    if search:
        like = f"%{search}%"
        query = query.filter(or_(
            Cliente.nombre_cliente.ilike(like),
            Cliente.empresa.ilike(like),
            Cliente.razon_social.ilike(like),
            Cliente.rfc.ilike(like),
            Cliente.correo.ilike(like),
            Cliente.telefono.ilike(like),
        ))
    return query


def _client_name_key(value: str | None) -> str:
    normalized = unicodedata.normalize("NFKD", " ".join((value or "").split()))
    return "".join(char for char in normalized if not unicodedata.combining(char)).casefold()


def _group_client_records(records: list[Cliente]) -> list[dict]:
    """Condensa fichas repetidas sin ocultar sus datos fiscales ni su edición."""
    groups_by_name: dict[str, dict] = {}
    for record in records:
        display_name = " ".join((record.nombre_cliente or "").split()) or "Cliente sin nombre"
        key = _client_name_key(display_name) or f"cliente-{record.id}"
        group = groups_by_name.setdefault(
            key,
            {
                "nombre": display_name,
                "records": [],
                "companies": [],
                "fiscal": [],
                "emails": [],
                "phones": [],
                "addresses": [],
                "responsibles": [],
                "quote_count": 0,
            },
        )
        group["records"].append(record)
        group["quote_count"] += len(record.cotizaciones or [])

        def append_unique(field: str, value: str | None) -> None:
            cleaned = " ".join((value or "").split())
            if cleaned and cleaned.casefold() not in {item.casefold() for item in group[field]}:
                group[field].append(cleaned)

        append_unique("companies", record.empresa)
        append_unique("emails", record.correo)
        append_unique("phones", record.telefono)
        append_unique("addresses", record.direccion)
        append_unique("responsibles", record.responsable)
        fiscal_key = "|".join([
            (record.razon_social or "").strip().casefold(),
            (record.rfc or "").strip().casefold(),
            (record.regimen_fiscal or "").strip().casefold(),
            (record.codigo_postal_fiscal or "").strip().casefold(),
            (record.uso_cfdi or "").strip().casefold(),
        ])
        if fiscal_key.strip("|") and fiscal_key not in {item["key"] for item in group["fiscal"]}:
            group["fiscal"].append({
                "key": fiscal_key,
                "razon_social": record.razon_social or "Sin razón social",
                "rfc": record.rfc or "Sin RFC",
                "regimen": record.regimen_fiscal or "—",
                "codigo_postal": record.codigo_postal_fiscal or "—",
                "uso_cfdi": record.uso_cfdi or "—",
            })

    groups = list(groups_by_name.values())
    for group in groups:
        group["record_count"] = len(group["records"])
    return sorted(groups, key=lambda item: _client_name_key(item["nombre"]))


def _client_report_rows(groups: list[dict]) -> list[list[str]]:
    rows = [[
        "Cliente",
        "Empresas / nombres comerciales",
        "Razones sociales",
        "RFC",
        "Régimen fiscal",
        "C.P. fiscal",
        "Uso CFDI",
        "Correos",
        "Teléfonos",
        "Domicilios",
        "Responsables",
        "Registros",
        "Cotizaciones",
    ]]
    for group in groups:
        rows.append([
            group["nombre"],
            " | ".join(group["companies"]) or "—",
            " | ".join(item["razon_social"] for item in group["fiscal"]) or "—",
            " | ".join(item["rfc"] for item in group["fiscal"]) or "—",
            " | ".join(item["regimen"] for item in group["fiscal"]) or "—",
            " | ".join(item["codigo_postal"] for item in group["fiscal"]) or "—",
            " | ".join(item["uso_cfdi"] for item in group["fiscal"]) or "—",
            " | ".join(group["emails"]) or "—",
            " | ".join(group["phones"]) or "—",
            " | ".join(group["addresses"]) or "—",
            " | ".join(group["responsibles"]) or "—",
            str(group["record_count"]),
            str(group["quote_count"]),
        ])
    return rows


def _client_directory_pdf(groups: list[dict]) -> bytes:
    output = io.BytesIO()
    page_size = landscape(A4)
    doc = SimpleDocTemplate(
        output,
        pagesize=page_size,
        leftMargin=9 * mm,
        rightMargin=9 * mm,
        topMargin=11 * mm,
        bottomMargin=11 * mm,
        title="Directorio de clientes",
        author="Sistema MAR",
    )
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle("ClientReportTitle", parent=styles["Title"], fontName="Helvetica-Bold", fontSize=16, textColor=colors.HexColor(MAR_BLUE), spaceAfter=3 * mm)
    meta_style = ParagraphStyle("ClientReportMeta", parent=styles["Normal"], fontSize=8, leading=10, textColor=colors.HexColor("#526174"))
    cell_style = ParagraphStyle("ClientReportCell", parent=styles["Normal"], fontSize=6.8, leading=8.2, splitLongWords=True)
    head_style = ParagraphStyle("ClientReportHead", parent=cell_style, fontName="Helvetica-Bold", textColor=colors.white, alignment=1)

    def cell(value, style=cell_style):
        return Paragraph(escape(str(value or "—")).replace("\n", "<br/>"), style)

    table_rows = [[cell(value, head_style) for value in ["Cliente", "Empresas", "Datos fiscales", "Contacto", "Domicilio", "Registros", "Cotizaciones"]]]
    for group in groups:
        fiscal = "\n".join(
            f"{item['razon_social']} · {item['rfc']} · Rég. {item['regimen']} · CP {item['codigo_postal']}"
            for item in group["fiscal"]
        ) or "—"
        contact = "\n".join(group["emails"] + group["phones"]) or "—"
        table_rows.append([
            cell(group["nombre"]),
            cell("\n".join(group["companies"]) or "—"),
            cell(fiscal),
            cell(contact),
            cell("\n".join(group["addresses"]) or "—"),
            cell(group["record_count"]),
            cell(group["quote_count"]),
        ])
    if len(table_rows) == 1:
        table_rows.append([cell("No hay clientes para los filtros actuales."), *[cell("") for _ in range(6)]])

    available = page_size[0] - 18 * mm
    weights = [1.55, 1.35, 2.65, 1.65, 2.15, .55, .65]
    widths = [available * weight / sum(weights) for weight in weights]
    table = Table(table_rows, colWidths=widths, repeatRows=1)
    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(MAR_BLUE)),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("GRID", (0, 0), (-1, -1), .35, colors.HexColor("#CFD8E3")),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F4F7FA")]),
        ("LEFTPADDING", (0, 0), (-1, -1), 3),
        ("RIGHTPADDING", (0, 0), (-1, -1), 3),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]))
    story = [
        Paragraph("Directorio de clientes", title_style),
        Paragraph(f"Información consolidada por nombre · {len(groups)} clientes · Generado {datetime.now().strftime('%d/%m/%Y %H:%M')}", meta_style),
        Spacer(1, 4 * mm),
        table,
    ]
    doc.build(story)
    return output.getvalue()


@app.get("/clientes")
@login_required
def clientes_index():
    q = (request.args.get("q") or "").strip()
    page = max(request.args.get("page", 1, type=int), 1)
    records = _client_directory_query(q).order_by(Cliente.nombre_cliente.asc(), Cliente.id.desc()).all()
    all_groups = _group_client_records(records)
    per_page = 20
    pages = max(math.ceil(len(all_groups) / per_page), 1)
    page = min(page, pages)
    groups = all_groups[(page - 1) * per_page:page * per_page]
    editar = None
    editar_id = request.args.get("editar", type=int)
    if editar_id:
        editar = db.session.get(Cliente, editar_id)
        if editar is None:
            abort(404)
        require_cliente_owner_or_admin(editar)
    return render_template(
        "clientes.html",
        client_groups=groups,
        clients_total=len(all_groups),
        clients_page=page,
        clients_pages=pages,
        clients_has_prev=page > 1,
        clients_has_next=page < pages,
        editar=editar,
        q=q,
        title="Clientes - Sistema MAR",
    )


@app.get("/clientes/export.xlsx")
@login_required
def clientes_export_excel():
    q = (request.args.get("q") or "").strip()
    records = _client_directory_query(q).order_by(Cliente.nombre_cliente.asc(), Cliente.id.desc()).all()
    rows = _client_report_rows(_group_client_records(records))
    content = _build_matrix_xlsx("Clientes", rows, [28, 28, 34, 20, 14, 14, 13, 28, 20, 38, 24, 12, 14])
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return Response(
        content,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="reporte_clientes_{stamp}.xlsx"'},
    )


@app.get("/clientes/export.pdf")
@login_required
def clientes_export_pdf():
    q = (request.args.get("q") or "").strip()
    records = _client_directory_query(q).order_by(Cliente.nombre_cliente.asc(), Cliente.id.desc()).all()
    content = _client_directory_pdf(_group_client_records(records))
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return Response(
        content,
        mimetype="application/pdf",
        headers={"Content-Disposition": f'attachment; filename="reporte_clientes_{stamp}.pdf"'},
    )


@app.post("/clientes/guardar")
@login_required
def clientes_guardar():
    cliente_id = request.form.get("cliente_id", type=int)
    cliente = db.session.get(Cliente, cliente_id) if cliente_id else Cliente()
    if cliente_id:
        if cliente is None:
            abort(404)
        require_cliente_owner_or_admin(cliente)

    nombre = (request.form.get("nombre_cliente") or "").strip()
    razon_social = (request.form.get("razon_social") or "").strip().upper()
    rfc = (request.form.get("rfc") or "").strip().upper()
    regimen = (request.form.get("regimen_fiscal") or "").strip()
    codigo_postal = (request.form.get("codigo_postal_fiscal") or "").strip()
    if not nombre or not razon_social or not rfc or not regimen or not codigo_postal:
        flash("Nombre, razon social, RFC, regimen fiscal y codigo postal son obligatorios.", "warning")
        return redirect(url_for("clientes_index", editar=cliente_id or None))
    if not re.fullmatch(r"[A-Z&Ñ]{3,4}\d{6}[A-Z0-9]{3}", rfc):
        flash("El RFC no tiene un formato valido.", "warning")
        return redirect(url_for("clientes_index", editar=cliente_id or None))
    if not re.fullmatch(r"\d{3}", regimen) or not re.fullmatch(r"\d{5}", codigo_postal):
        flash("El regimen debe tener 3 digitos y el codigo postal 5 digitos.", "warning")
        return redirect(url_for("clientes_index", editar=cliente_id or None))

    cliente.nombre_cliente = nombre
    cliente.empresa = (request.form.get("empresa") or "").strip() or None
    cliente.razon_social = razon_social
    cliente.rfc = rfc
    cliente.regimen_fiscal = regimen
    cliente.codigo_postal_fiscal = codigo_postal
    cliente.uso_cfdi = (request.form.get("uso_cfdi") or "G03").strip().upper()
    cliente.correo = (request.form.get("correo") or "").strip() or None
    cliente.telefono = (request.form.get("telefono") or "").strip() or None
    cliente.direccion = (request.form.get("direccion") or "").strip() or None
    if not cliente_id:
        cliente.responsable = responsable_actual()
        db.session.add(cliente)
    db.session.commit()
    flash("Cliente actualizado correctamente." if cliente_id else "Cliente registrado correctamente.", "success")
    return redirect(url_for("clientes_index"))

# ---------------------------------------------------------
# Autocompletar (con filtro por responsable en clientes)
# ---------------------------------------------------------
@app.route("/api/clientes/suggest")
@login_required
def api_clientes_suggest():
    q = (request.args.get("q", "")).strip()
    if len(q) < 1:
        return jsonify([])

    resq = (Cliente.query
            .filter(
                (Cliente.nombre_cliente.ilike(f"%{q}%")) |
                (Cliente.empresa.ilike(f"%{q}%"))
            ))

    if not is_admin():
        resq = resq.filter(Cliente.responsable == responsable_actual())

    res = (resq.order_by(Cliente.nombre_cliente).limit(10).all())

    return jsonify([{
        "label": f"{c.nombre_cliente} · {c.empresa}" if c.empresa else c.nombre_cliente,
        "nombre_cliente": c.nombre_cliente,
        "empresa": c.empresa,
        "responsable": c.responsable,
        "correo": c.correo,
        "telefono": c.telefono,
        "direccion": c.direccion,
        "rfc": c.rfc,
        "sistema": getattr(c, "sistema", "") or ""
    } for c in res])

@app.route("/api/conceptos/suggest")
@login_required
def api_conceptos_suggest():
    if is_demo_user():
        return jsonify([])
    q = (request.args.get("q", "")).strip()
    if len(q) < 1:
        return jsonify([])
    res = (Concepto.query
           .filter(Concepto.nombre_concepto.ilike(f"%{q}%"))
           .order_by(Concepto.nombre_concepto).limit(10).all())
    return jsonify([{
        "label": c.nombre_concepto,
        "nombre_concepto": c.nombre_concepto,
        "unidad": c.unidad,
        "precio_unitario": c.precio_unitario,
        "descripcion": c.descripcion
    } for c in res])

# ---------------------------------------------------------
# Crear/Editar/Ver/Exportar Cotizaciones
# ---------------------------------------------------------
@app.route("/cotizaciones/crear", methods=["POST"])
@login_required
def crear_cotizacion():
    f = request.form
    especialidad_form = (f.get("especialidad") or "").strip()
    if especialidad_form not in ESPECIALIDADES_COTIZACION:
        flash("Selecciona una especialidad válida.", "danger")
        return redirect(url_for("cotizador"))
    region_form = normalize_region(f.get("region"), default="")
    if not region_form:
        flash("Selecciona una región válida.", "danger")
        return redirect(url_for("cotizador"))

    nombre_cliente = (f.get("cliente") or f.get("cliente_nombre") or "").strip()
    empresa = (f.get("empresa") or "").strip()
    proyecto = (f.get("proyecto") or "").strip() or None
    ciudad_trabajo = (f.get("ciudad_trabajo") or "").strip().upper() or None
    moneda = normalize_moneda(f.get("moneda"))

    # El autor de la cotización se toma exclusivamente de la sesión.
    responsable_final = responsable_actual() or None
    if not responsable_final:
        abort(403, description="No se pudo identificar al usuario de la sesión.")

    # --- CREAR O BUSCAR CLIENTE ---
    cliente = None
    if nombre_cliente:
        q = Cliente.query.filter(db.func.lower(Cliente.nombre_cliente) == nombre_cliente.lower())
        if empresa:
            q = q.filter(db.func.lower(Cliente.empresa) == empresa.lower())

        if not is_admin():
            q = q.filter(Cliente.responsable == (responsable_final or ""))

        cliente = q.first()

        if not cliente:
            cliente = Cliente(
                nombre_cliente=nombre_cliente.strip(),
                empresa=empresa.strip() or None,
                responsable=responsable_final,
                correo=(f.get("correo") or "").strip() or None,
                telefono=(f.get("telefono") or "").strip() or None,
                direccion=(f.get("direccion") or "").strip() or None,
                rfc=(f.get("rfc") or "").strip() or None,  # en BD, aunque en PDF ya no lo mostramos
            )
            db.session.add(cliente)
            db.session.flush()

    iva_porc = parse_float(f.get("iva_porc"), 16.0)

    # --- Zona (descuento) ---
    zona = (f.get("zona") or "").strip()
    ZONA_PORC = {
        "Zona Norte": 10.0,
        "Zona Centro": 5.0,
        "Bajío": 10.0,
        "Zona Sur": 15.0,
        "Frontera": 8.0,
    }
    desc_porc = float(ZONA_PORC.get(zona, 0.0))

    cot = Cotizacion(
        folio=generar_folio(especialidad_form),
        fecha=now_cdmx_naive(),
        cliente_id=cliente.id if cliente else None,
        estatus=(f.get("estatus") or "0%").upper(),
        estatus_aprobacion=(f.get("estatus_aprobacion") or "EN REVISIÓN").upper(),
        especialidad=especialidad_form,
        especialidad_descripcion=(f.get("especialidad_descripcion") or "").strip()[:500] or None,
        notas=(f.get("notas") or "").strip() or None,
        last_whatsapp_at=None,
        responsable=responsable_final,
        responsable_usuario_id=current_user.id,
        proyecto=proyecto,
        ciudad_trabajo=ciudad_trabajo,
        region=region_form,
        moneda=moneda,
    )
    db.session.add(cot)
    db.session.flush()

    nombres = f.getlist("item_nombre_concepto[]")
    unidades = f.getlist("item_unidad[]")
    capitulos = f.getlist("item_capitulo[]")
    cantidades = f.getlist("item_cantidad[]")
    precios = f.getlist("item_precio[]")
    sistemas = f.getlist("item_sistema[]")
    descripciones = f.getlist("item_descripcion[]")

    subtotal = 0.0
    n = max(len(nombres), len(unidades), len(cantidades), len(precios))
    for i in range(n):
        nom = (nombres[i] if i < len(nombres) else "").strip()
        if not nom:
            continue
        uni = (unidades[i] if i < len(unidades) else "").strip()
        cap = (capitulos[i] if i < len(capitulos) else "").strip() or None
        cant = parse_float(cantidades[i] if i < len(cantidades) else 0, 0.0)
        pu   = parse_float(precios[i] if i < len(precios) else 0, 0.0)
        sis  = (sistemas[i] if i < len(sistemas) else "").strip()
        desc = (descripciones[i] if i < len(descripciones) else "") or ""

        line_subtotal = cant * pu
        subtotal += line_subtotal

        concepto = Concepto.query.filter_by(nombre_concepto=nom).first()
        if not concepto:
            concepto = Concepto(
                nombre_concepto=nom,
                unidad=uni or None,
                precio_unitario=pu,
                descripcion=desc or None
            )
            db.session.add(concepto)
            db.session.flush()

        det = CotizacionDetalle(**_safe_detalle_kwargs(
            cotizacion_id=cot.id,
            concepto_id=concepto.id if concepto else None,
            nombre_concepto=nom,
            unidad=uni,
            capitulo=cap,
            cantidad=cant,
            precio_unitario=pu,
            sistema=sis or None,
            descripcion=desc,
            subtotal=line_subtotal,
        ))
        db.session.add(det)

    # --- aplicar descuento porcentual antes de IVA ---
    descuento_porc_capturado = parse_float(f.get("descuento_total"), desc_porc)
    descuento_porc_aplicado = min(max(descuento_porc_capturado, 0.0), 100.0)
    descuento_total = subtotal * (descuento_porc_aplicado / 100.0)
    subtotal_desc = subtotal - descuento_total
    iva_monto = subtotal_desc * (iva_porc / 100.0)
    total = subtotal_desc + iva_monto

    # --- trazabilidad de zona en Condiciones Comerciales (notas) ---
    if zona:
        zona_line = f"Zona: {zona} ({descuento_porc_aplicado:g}% descuento)"
        notas = (cot.notas or "").strip()
        # elimina cualquier línea previa de Zona:
        notas_lines = [ln for ln in notas.splitlines() if ln.strip() and not ln.strip().lower().startswith("zona:")]
        notas_lines.append(zona_line)
        cot.notas = "\n".join(notas_lines).strip()

    cot.subtotal = fmt(subtotal)
    cot.descuento_total = fmt(descuento_total)
    cot.iva_porc = fmt(iva_porc)
    cot.iva_monto = fmt(iva_monto)
    cot.total = fmt(total)
    db.session.commit()

    # Guarda folio e ID para localizar la creación y su autor en la bitácora.
    g._audit_action = f"creó la cotización {cot.folio or cot.id} (ID {cot.id})"

    _send_quote_created_notification(cot)
    _send_quote_review_email_safely(cot)

    # --- Apertura automática del PDF ---
    pdf_url = url_for("export_cotizacion_pdf", cot_id=cot.id)
    volver = url_for("cotizador")

    return f"""<!DOCTYPE html>
    <html>
    <head>
    <meta charset="utf-8">
    <title>{cot.folio}</title>
    <script src="https://cdn.jsdelivr.net/npm/sweetalert2@11"></script>
    </head>
    <body>
    <script>
      Swal.fire({{
        icon: 'success',
        title: 'Cotización creada con éxito',
        html: 'Folio: <b>{cot.folio}</b><br>Se abrirá el PDF automáticamente.',
        timer: 2500,
        timerProgressBar: true,
        showConfirmButton: false,
        didOpen: () => {{
          window.open("{pdf_url}", "_blank");
          setTimeout(() => {{
            window.location.href = "{volver}";
          }}, 2500);
        }}
      }});
    </script>
    </body>
    </html>"""

@app.route("/cotizaciones/<int:cot_id>/editar")
@login_required
def editar_cotizacion(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    if (c.estatus_aprobacion or "").upper() == "APROBADA" or _cotizacion_tiene_facturas(c.id):
        flash("La cotización está aprobada o facturada y quedó bloqueada para edición.", "warning")
        return redirect(url_for("view_cotizacion", cot_id=c.id))
    # zona actual (si existe) viene persistida en notas como: "Zona: ... (X% descuento)"
    zona_actual = ""
    try:
        if c.notas:
            for ln in str(c.notas).splitlines():
                if ln.strip().lower().startswith("zona:"):
                    # Zona: <NOMBRE> (..)
                    tmp = ln.split(":", 1)[1].strip()
                    zona_actual = tmp.split("(", 1)[0].strip()
                    break
    except Exception:
        zona_actual = ""
    notas_adicionales, _ = _split_notas_y_zona(c.notas or "")
    descuento_porc_actual = 0.0
    if float(c.subtotal or 0) > 0:
        descuento_porc_actual = (float(c.descuento_total or 0) / float(c.subtotal or 0)) * 100.0
    return render_template("cotizacion_edit.html", c=c, zona_actual=zona_actual, notas_adicionales=notas_adicionales, descuento_porc_actual=descuento_porc_actual, proyectos=_known_project_names(), especialidades_cotizacion=ESPECIALIDADES_COTIZACION, regiones_cotizacion=REGIONES_COTIZACION, valid_estatus=VALID_ESTATUS_SEGUIMIENTO, valid_estatus_aprobacion=VALID_ESTATUS_APROBACION, title=f"Editar {c.folio}")

@app.route("/cotizaciones/<int:cot_id>/actualizar", methods=["POST"])
@login_required
def actualizar_cotizacion(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)

    if (c.estatus_aprobacion or "").upper() == "APROBADA" or _cotizacion_tiene_facturas(c.id):
        flash("La cotización está aprobada o facturada y no admite cambios.", "danger")
        return redirect(url_for("view_cotizacion", cot_id=c.id))

    f = request.form
    motivo_cambio = (f.get("motivo_cambio") or "").strip()
    if not motivo_cambio:
        flash("Indica el motivo del cambio para conservar la trazabilidad.", "danger")
        return redirect(url_for("editar_cotizacion", cot_id=c.id))
    especialidad_form = (f.get("especialidad") or "").strip()
    if especialidad_form not in ESPECIALIDADES_COTIZACION:
        flash("Selecciona una especialidad válida.", "danger")
        return redirect(url_for("editar_cotizacion", cot_id=c.id))
    region_form = normalize_region(f.get("region"), default="")
    if not region_form:
        flash("Selecciona una región válida.", "danger")
        return redirect(url_for("editar_cotizacion", cot_id=c.id))
    _ensure_initial_cotizacion_version(c)

    fecha_form = (f.get("fecha") or "").strip()
    try:
        fecha_cotizacion = datetime.fromisoformat(fecha_form)
    except ValueError:
        flash("Selecciona una fecha y hora válidas para la cotización.", "danger")
        return redirect(url_for("editar_cotizacion", cot_id=c.id))

    # === CLIENTE ===
    cliente_nombre = (f.get("cliente") or f.get("cliente_nombre") or "").strip()
    empresa = (f.get("empresa") or "").strip()

    correo = (f.get("correo") or "").strip()
    telefono = (f.get("telefono") or "").strip()
    direccion = (f.get("direccion") or "").strip()
    rfc = (f.get("rfc") or "").strip()

    cliente = None
    if cliente_nombre:
        cliente = None
        if c.cliente and (c.cliente.nombre_cliente or "").strip().lower() == cliente_nombre.lower():
            cliente = c.cliente
        else:
            cliente = Cliente.query.filter_by(nombre_cliente=cliente_nombre).first()
        if cliente and not is_admin():
            require_cliente_owner_or_admin(cliente)

        if not cliente:
            cliente = Cliente(
                nombre_cliente=cliente_nombre,
                empresa=empresa or None,
                responsable=c.responsable or None,
                correo=correo or None,
                telefono=telefono or None,
                direccion=direccion or None,
                rfc=rfc or None,
            )
            db.session.add(cliente)
            db.session.flush()
            print(f"[INFO] Nuevo cliente agregado (en actualización): {cliente_nombre}")
        else:
            cliente.empresa = empresa or None
            cliente.correo = correo or None
            cliente.telefono = telefono or None
            cliente.direccion = direccion or None
            cliente.rfc = rfc or None
        c.cliente_id = cliente.id

    # === ENCABEZADO ===
    estatus_form = (f.get("estatus") or c.estatus or "0%").upper()
    if estatus_form not in VALID_ESTATUS_SEGUIMIENTO:
        flash("Selecciona un estatus de seguimiento válido.", "danger")
        return redirect(url_for("editar_cotizacion", cot_id=c.id))
    c.estatus = estatus_form
    c.fecha = fecha_cotizacion
    aprobacion_anterior = (c.estatus_aprobacion or "EN REVISIÓN").strip().upper()
    c.estatus_aprobacion = "APROBADA" if aprobacion_anterior in {"APROBADA", "APROBADO", "AUTORIZADO"} else "EN REVISIÓN"
    c.folio = _folio_con_especialidad(c.folio, especialidad_form)
    c.especialidad = especialidad_form
    c.region = region_form
    c.especialidad_descripcion = (f.get("especialidad_descripcion") or "").strip()[:500] or None
    c.notas = (f.get("notas") or "").strip()
    c.proyecto = (f.get("proyecto") or "").strip() or None
    c.ciudad_trabajo = (f.get("ciudad_trabajo") or "").strip().upper() or None
    c.moneda = normalize_moneda(f.get("moneda") or getattr(c, "moneda", None))
    iva_porc = parse_float(f.get("iva_porc"), c.iva_porc or 16.0)

    # --- Zona (descuento) ---
    zona = (f.get("zona") or "").strip()
    ZONA_PORC = {
        "Zona Norte": 10.0,
        "Zona Centro": 5.0,
        "Bajío": 10.0,
        "Zona Sur": 15.0,
        "Frontera": 8.0,
    }
    desc_porc = float(ZONA_PORC.get(zona, 0.0))

    # === LIMPIAR DETALLES EXISTENTES ===
    for d in list(c.detalles):
        db.session.delete(d)

    # === DETALLES NUEVOS ===
    nombres = f.getlist("item_nombre_concepto[]")
    unidades = f.getlist("item_unidad[]")
    capitulos = f.getlist("item_capitulo[]")
    cantidades = f.getlist("item_cantidad[]")
    precios = f.getlist("item_precio[]")
    sistemas = f.getlist("item_sistema[]")
    descripciones = f.getlist("item_descripcion[]")

    subtotal = 0.0
    n = max(len(nombres), len(unidades), len(cantidades), len(precios))
    for i in range(n):
        nombre = (nombres[i] if i < len(nombres) else "").strip()
        if not nombre:
            continue
        unidad = (unidades[i] if i < len(unidades) else "").strip()
        capitulo = (capitulos[i] if i < len(capitulos) else "").strip() or None
        cantidad = parse_float(cantidades[i] if i < len(cantidades) else 0, 0.0)
        precio = parse_float(precios[i] if i < len(precios) else 0, 0.0)
        sistema = (sistemas[i] if i < len(sistemas) else "").strip()
        descripcion = (descripciones[i] if i < len(descripciones) else "").strip()

        linea_subtotal = cantidad * precio
        subtotal += linea_subtotal

        concepto = Concepto.query.filter_by(nombre_concepto=nombre).first()
        if not concepto:
            concepto = Concepto(
                nombre_concepto=nombre,
                unidad=unidad or None,
                precio_unitario=precio,
                descripcion=descripcion or None,
            )
            db.session.add(concepto)
            db.session.flush()
            print(f"[INFO] Nuevo concepto agregado (en actualización): {nombre}")

        det = CotizacionDetalle(**_safe_detalle_kwargs(
            cotizacion_id=c.id,
            concepto_id=concepto.id,
            nombre_concepto=nombre,
            unidad=unidad,
            capitulo=capitulo,
            cantidad=cantidad,
            precio_unitario=precio,
            sistema=sistema or None,
            descripcion=descripcion,
            subtotal=linea_subtotal,
        ))
        db.session.add(det)

    # === TOTALES ===
    descuento_porc_capturado = parse_float(f.get("descuento_total"), desc_porc)
    descuento_porc_aplicado = min(max(descuento_porc_capturado, 0.0), 100.0)
    descuento_total = subtotal * (descuento_porc_aplicado / 100.0)
    subtotal_desc = subtotal - descuento_total
    iva_monto = subtotal_desc * (iva_porc / 100.0)
    total = subtotal_desc + iva_monto

    if zona:
        zona_line = f"Zona: {zona} ({descuento_porc_aplicado:g}% descuento)"
        notas = (c.notas or "").strip()
        notas_lines = [ln for ln in notas.splitlines() if ln.strip() and not ln.strip().lower().startswith("zona:")]
        notas_lines.append(zona_line)
        c.notas = "\n".join(notas_lines).strip()

    c.subtotal = fmt(subtotal)
    c.descuento_total = fmt(descuento_total)
    c.iva_porc = fmt(iva_porc)
    c.iva_monto = fmt(iva_monto)
    c.total = fmt(total)

    db.session.flush()
    db.session.expire(c, ["detalles"])
    _create_cotizacion_version(c, motivo_cambio)
    db.session.commit()

    # --- WhatsApp en actualización ---
    try:
        body = (
            "🔄 *Actualización de Cotización*\\n"
            f"Folio: *{c.folio}*\\n"
            f"Estatus seguimiento: *{c.estatus}*\\n"
            f"Estatus aprobación: *{c.estatus_aprobacion}*\\n"
            f"Total: {money(c.total)}"
        )
        send_whatsapp_multi(ADMIN_LIST, body)
    except Exception as e:
        print(f"[Twilio] Error en actualización: {e}", file=sys.stderr)

    try:
        _send_quote_updated_email(c)
    except Exception as e:
        logger.warning("Correo de edición de cotizacion falló: %s", e)
        flash(f"La cotización se actualizó, pero no se pudo enviar el correo: {e}", "warning")

    try:
        _send_quote_updated_push(c)
    except Exception as e:
        logger.warning("Push de edición de cotizacion falló: %s", e)

    pdf_url = url_for("export_cotizacion_pdf", cot_id=c.id)
    detalle = url_for("view_cotizacion", cot_id=c.id)
    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>Actualizada {c.folio}</title></head>
<body>
<script>
window.open("{pdf_url}", "_blank");
window.location.href = "{detalle}";
</script>
<p>Abrir PDF: <a href="{pdf_url}" target="_blank">aquí</a>. Ver detalle: <a href="{detalle}">cotización</a>.</p>
</body></html>"""


def _version_payload(version):
    return json.loads(version.snapshot_json or "{}")


@app.route("/cotizaciones/<int:cot_id>/versiones")
@login_required
def cotizacion_versiones(cot_id):
    cot = _cotizacion_activa_or_404(cot_id); require_owner_or_admin(cot)
    _ensure_initial_cotizacion_version(cot); db.session.commit()
    versiones = CotizacionVersion.query.filter_by(cotizacion_id=cot.id).order_by(CotizacionVersion.numero_version.desc()).all()
    return render_template("cotizacion_versiones.html", c=cot, versiones=versiones, title=f"Historial {cot.folio}")


@app.route("/cotizaciones/<int:cot_id>/versiones/<int:version_id>")
@login_required
def cotizacion_version_detalle(cot_id, version_id):
    cot = _cotizacion_activa_or_404(cot_id); require_owner_or_admin(cot)
    version = CotizacionVersion.query.filter_by(id=version_id, cotizacion_id=cot.id).first_or_404()
    anterior = CotizacionVersion.query.filter(CotizacionVersion.cotizacion_id == cot.id, CotizacionVersion.numero_version < version.numero_version).order_by(CotizacionVersion.numero_version.desc()).first()
    snapshot = _version_payload(version); previous = _version_payload(anterior) if anterior else {}
    return render_template("cotizacion_version_detalle.html", c=cot, version=version, anterior=anterior, snapshot=snapshot,
                           cambios=_snapshot_changes(previous, snapshot) if anterior else [], title=f"{cot.folio}-{version.etiqueta}")


@app.post("/cotizaciones/<int:cot_id>/versiones/<int:version_id>/enviada")
@login_required
def marcar_cotizacion_version_enviada(cot_id, version_id):
    cot = _cotizacion_activa_or_404(cot_id); require_owner_or_admin(cot)
    version = CotizacionVersion.query.filter_by(id=version_id, cotizacion_id=cot.id).first_or_404()
    version.es_version_enviada = True; version.enviada_en = now_cdmx_naive(); db.session.commit()
    flash(f"{cot.folio}-{version.etiqueta} marcada como enviada.", "success")
    return redirect(url_for("cotizacion_versiones", cot_id=cot.id))


@app.post("/cotizaciones/<int:cot_id>/versiones/<int:version_id>/restaurar")
@login_required
def restaurar_cotizacion_version(cot_id, version_id):
    cot = _cotizacion_activa_or_404(cot_id); require_owner_or_admin(cot)
    if (cot.estatus_aprobacion or "").upper() == "APROBADA" or _cotizacion_tiene_facturas(cot.id):
        flash("Una cotización aprobada o facturada no puede restaurarse.", "danger"); return redirect(url_for("cotizacion_versiones", cot_id=cot.id))
    version = CotizacionVersion.query.filter_by(id=version_id, cotizacion_id=cot.id).first_or_404()
    data = _version_payload(version); header, totals = data.get("encabezado", {}), data.get("totales", {})
    for field in ("estatus", "estatus_aprobacion", "region", "especialidad", "especialidad_descripcion", "proyecto", "ciudad_trabajo", "moneda", "notas"):
        if field in header: setattr(cot, field, header.get(field))
    for field in ("subtotal", "descuento_total", "iva_porc", "iva_monto", "total"): setattr(cot, field, float(totals.get(field) or 0))
    for detail in list(cot.detalles): db.session.delete(detail)
    db.session.flush()
    for item in data.get("detalles", []):
        db.session.add(CotizacionDetalle(**_safe_detalle_kwargs(cotizacion_id=cot.id, concepto_id=item.get("concepto_id"), nombre_concepto=item.get("nombre_concepto") or "Concepto", unidad=item.get("unidad"), cantidad=item.get("cantidad"), precio_unitario=item.get("precio_unitario"), capitulo=item.get("capitulo"), sistema=item.get("sistema"), descripcion=item.get("descripcion"), subtotal=item.get("subtotal"), origen=item.get("origen"))))
    db.session.flush(); db.session.expire(cot, ["detalles"])
    nueva = _create_cotizacion_version(cot, f"Restauración de {version.etiqueta}", force=True); db.session.commit()
    flash(f"Se restauró {version.etiqueta} como {nueva.etiqueta}.", "success")
    return redirect(url_for("cotizacion_versiones", cot_id=cot.id))

@app.route("/cotizaciones/<int:cot_id>/eliminar")
@login_required
def eliminar_cotizacion(cot_id):
    cot = _cotizacion_activa_or_404(cot_id)
    # ✅ Solo ADMIN puede eliminar
    if not is_admin():
        abort(403)

    try:
        _soft_delete_cotizacion(cot)
        db.session.commit()
        flash(f"Cotización {cot.folio} enviada a papelera por {COTIZACION_TRASH_RETENTION_DAYS} días.", "success")
    except Exception as e:
        db.session.rollback()
        flash(f"Error al eliminar la cotización: {str(e)}", "danger")
    return redirect(url_for("index"))


@app.route("/cotizaciones/bulk-eliminar", methods=["POST"])
@login_required
def bulk_eliminar_cotizaciones():
    """Elimina múltiples cotizaciones seleccionadas desde el dashboard.

    ✅ Solo ADMIN.
    """
    if not is_admin():
        return jsonify({"error": "Solo el administrador puede eliminar cotizaciones."}), 403
    payload = request.get_json(silent=True) or {}
    ids = payload.get("ids")
    if not isinstance(ids, list):
        # también soporta form-data: ids[]=1&ids[]=2
        ids = request.form.getlist("ids")

    # Normalizar
    norm_ids: List[int] = []
    for x in ids or []:
        try:
            norm_ids.append(int(x))
        except Exception:
            continue

    # limitar para evitar borrados accidentales enormes
    norm_ids = list(dict.fromkeys(norm_ids))[:500]
    if not norm_ids:
        return jsonify({"error": "No se recibieron IDs válidos"}), 400

    deleted_ids: List[int] = []
    skipped = 0

    try:
        for cot_id in norm_ids:
            cot = _cotizaciones_activas_query().filter(Cotizacion.id == cot_id).first()
            if not cot:
                skipped += 1
                continue

            # (Admin-only) — no validación de ownership

            _soft_delete_cotizacion(cot)
            deleted_ids.append(cot_id)

        db.session.commit()
        return jsonify({"deleted": len(deleted_ids), "skipped": skipped, "deleted_ids": deleted_ids})
    except Exception as e:
        db.session.rollback()
        return jsonify({"error": str(e)}), 500


@app.route("/cotizaciones/asignar", methods=["POST"])
@login_required
def asignar_cotizaciones():
    if not can_assign_cotizaciones():
        return jsonify({"error": "Solo los usuarios Hansel y admin pueden asignar cotizaciones."}), 403

    payload = request.get_json(silent=True) or {}
    proximo_raw = (payload.get("proximo_seguimiento") or "").strip()
    try:
        proximo_seguimiento = datetime.fromisoformat(proximo_raw)
    except ValueError:
        return jsonify({"error": "Selecciona la fecha y hora del próximo seguimiento."}), 400
    prioridad = (payload.get("prioridad") or "MEDIA").strip().upper()
    if prioridad not in {"BAJA", "MEDIA", "ALTA", "URGENTE"}:
        return jsonify({"error": "Selecciona una prioridad válida."}), 400
    instruccion = (payload.get("instruccion") or "").strip()
    try:
        usuario_id = int(payload.get("usuario_id"))
    except (TypeError, ValueError):
        return jsonify({"error": "Selecciona un usuario registrado."}), 400

    usuario = Usuario.query.get(usuario_id)
    if not usuario:
        return jsonify({"error": "El usuario seleccionado no existe."}), 404

    ids = payload.get("ids")
    if not isinstance(ids, list):
        return jsonify({"error": "Selecciona al menos una cotización."}), 400

    norm_ids = []
    for value in ids:
        try:
            norm_ids.append(int(value))
        except (TypeError, ValueError):
            continue
    norm_ids = list(dict.fromkeys(norm_ids))[:500]
    if not norm_ids:
        return jsonify({"error": "No se recibieron cotizaciones válidas."}), 400

    actualizadas = []
    notification_results = {}
    try:
        cotizaciones = _cotizaciones_activas_query().filter(Cotizacion.id.in_(norm_ids)).all()
        if not cotizaciones:
            return jsonify({"error": "No se encontraron cotizaciones activas para asignar."}), 404
        for cot in cotizaciones:
            fecha_asignacion = now_cdmx_naive()
            if cot.responsable_usuario_id != usuario.id:
                db.session.add(CotizacionAsignacion(
                    cotizacion_id=cot.id,
                    usuario_anterior_id=cot.responsable_usuario_id,
                    usuario_nuevo_id=usuario.id,
                    asignado_por_id=getattr(current_user, "id", None),
                    asignado_en=now_cdmx_naive(),
                ))
                cot.responsable_usuario_id = usuario.id
                cot.responsable = usuario.nombre_representante
            cot.asignado_en = fecha_asignacion
            cot.asignado_por_id = getattr(current_user, "id", None)
            cot.proximo_seguimiento = proximo_seguimiento
            cot.prioridad = prioridad
            cot.instruccion_asignacion = instruccion or None
            cot.recordatorio_seguimiento_en = None
            actualizadas.append(cot.id)
        db.session.commit()
    except Exception as exc:
        db.session.rollback()
        logger.exception("No se pudieron asignar cotizaciones")
        return jsonify({"error": str(exc)}), 500

    try:
        notification_results = _send_quote_assignment_notifications(
            cotizaciones=cotizaciones,
            asignado=usuario,
            asignado_por=current_user,
            proximo_seguimiento=proximo_seguimiento,
            prioridad=prioridad,
            instruccion=instruccion,
        )
    except Exception:
        logger.exception("La asignación se guardó, pero falló la preparación de notificaciones")
        notification_results = {"error": "La asignación se guardó; uno o más avisos no pudieron enviarse."}

    return jsonify({
        "updated": len(actualizadas),
        "updated_ids": actualizadas,
        "usuario_id": usuario.id,
        "responsable": usuario.nombre_representante,
        "notifications": notification_results,
    })


@app.route("/cotizaciones/bulk-eliminar-filtradas", methods=["POST"])
@login_required
def bulk_eliminar_filtradas():
    """Elimina cotizaciones visibles por filtros del dashboard.

    ✅ Solo ADMIN.
    Recibe JSON: { filters: { desde:'YYYY-MM-DD', hasta:'YYYY-MM-DD', estatus:'', cliente:'', especialidad:'' } }
    """
    if not is_admin():
        return jsonify({"error": "Solo el administrador puede eliminar cotizaciones."}), 403

    payload = request.get_json(silent=True) or {}
    filters = payload.get("filters") or {}

    folio_s = (filters.get("folio") or "").strip()
    desde_s = (filters.get("desde") or "").strip()
    hasta_s = (filters.get("hasta") or "").strip()
    estatus_s = (filters.get("estatus") or "").strip()
    cliente_s = (filters.get("cliente") or "").strip().lower()
    proyecto_s = (filters.get("proyecto") or "").strip()
    especialidad_s = (filters.get("especialidad") or "").strip()
    especialidad_descripcion_s = (filters.get("especialidad_descripcion") or "").strip()
    responsable_s = (filters.get("responsable") or "").strip()
    monto_mayor_s = (filters.get("monto_mayor") or "").strip()
    monto_menor_s = (filters.get("monto_menor") or "").strip()
    region_s = normalize_region(filters.get("region"))
    vista_s = (filters.get("vista") or "todos").strip().lower()

    try:
        q = _build_dashboard_cotizaciones_query(
            folio=folio_s,
            desde=desde_s,
            hasta=hasta_s,
            estatus=estatus_s,
            cliente=cliente_s,
            proyecto=proyecto_s,
            especialidad=especialidad_s,
            especialidad_descripcion=especialidad_descripcion_s,
            responsable=responsable_s,
            monto_mayor=monto_mayor_s,
            monto_menor=monto_menor_s,
            region=region_s,
            vista=vista_s,
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    q = q.order_by(Cotizacion.fecha.desc())

    MAX_DELETE = 2000
    items = q.limit(MAX_DELETE + 1).all()
    if len(items) > MAX_DELETE:
        return jsonify({
            "error": f"Demasiadas cotizaciones para eliminar ({MAX_DELETE}+). Ajusta filtros y vuelve a intentar."
        }), 400

    if not items:
        return jsonify({"deleted": 0, "deleted_ids": []})

    deleted_ids: List[int] = []
    try:
        for cot in items:
            cot_id = cot.id
            _soft_delete_cotizacion(cot)
            deleted_ids.append(cot_id)

        db.session.commit()
        return jsonify({"deleted": len(deleted_ids), "deleted_ids": deleted_ids})
    except Exception as e:
        db.session.rollback()
        return jsonify({"error": str(e)}), 500

@app.route("/cotizaciones/papelera")
@login_required
def papelera_cotizaciones():
    if not is_admin():
        abort(403)
    try:
        _purge_expired_cotizacion_trash()
    except Exception as e:
        db.session.rollback()
        flash(f"No se pudo limpiar la papelera vencida: {e}", "warning")

    items = (
        Cotizacion.query
        .filter(Cotizacion.eliminada_en.isnot(None))
        .order_by(Cotizacion.eliminada_en.desc())
        .all()
    )
    return render_template(
        "cotizaciones_papelera.html",
        items=items,
        retention_days=COTIZACION_TRASH_RETENTION_DAYS,
        now=now_cdmx_naive(),
        title="Papelera de cotizaciones - Sistema MAR",
    )

@app.route("/cotizaciones/<int:cot_id>/restaurar", methods=["POST"])
@login_required
def restaurar_cotizacion(cot_id: int):
    if not is_admin():
        abort(403)
    cot = Cotizacion.query.filter(Cotizacion.id == cot_id, Cotizacion.eliminada_en.isnot(None)).first_or_404()
    try:
        _restore_cotizacion(cot)
        db.session.commit()
        flash(f"Cotización {cot.folio} restaurada correctamente.", "success")
    except Exception as e:
        db.session.rollback()
        flash(f"No se pudo restaurar la cotización: {e}", "danger")
    return redirect(url_for("papelera_cotizaciones"))

@app.route("/cotizaciones")
@login_required
def list_cotizaciones():
    page = int(request.args.get("p", 1) or 1)
    per_page = 25
    region = normalize_region(request.args.get("region"))

    q = _cotizaciones_activas_query()
    if is_demo_user():
        q = q.filter(Cotizacion.responsable_usuario_id == current_user.id)
    elif not is_admin():
        q = q.filter(Cotizacion.responsable == responsable_actual())
    q = q.filter(_cotizacion_region_predicate(region))

    q = q.order_by(Cotizacion.fecha.desc())

    total = q.count()
    pages = max(1, math.ceil(total / per_page))
    page = max(1, min(page, pages))
    items = q.offset((page-1)*per_page).limit(per_page).all()

    return render_template(
        "cotizaciones_list.html",
        items=items, page=page, pages=pages, total=total,
        region=region, regiones_cotizacion=REGIONES_COTIZACION,
        title="Cotizaciones · Sistema MAR"
    )


@app.route("/mi-cuenta/asignaciones")
@login_required
def mis_asignaciones():
    page = max(1, request.args.get("p", 1, type=int) or 1)
    per_page = 20
    q = _cotizaciones_asignadas_a_usuario_query(current_user).order_by(Cotizacion.fecha.desc())
    total = q.count()
    pages = max(1, math.ceil(total / per_page))
    page = min(page, pages)
    items = q.offset((page - 1) * per_page).limit(per_page).all()
    con_seguimiento = q.filter(Cotizacion.seguimientos.any()).count()

    return render_template(
        "mis_asignaciones.html",
        items=items,
        page=page,
        pages=pages,
        total=total,
        con_seguimiento=con_seguimiento,
        sin_seguimiento=max(0, total - con_seguimiento),
        title="Mis asignaciones · Sistema MAR",
    )

@app.route("/cotizaciones/<int:cot_id>")
@login_required
def view_cotizacion(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    zona_actual = ""
    try:
        if c.notas:
            for ln in str(c.notas).splitlines():
                if ln.strip().lower().startswith("zona:"):
                    tmp = ln.split(":", 1)[1].strip()
                    zona_actual = tmp.split("(", 1)[0].strip()
                    break
    except Exception:
        zona_actual = ""
    condiciones_finales = _condiciones_comerciales_finales(c.notas or "")
    notas_adicionales, _ = _split_notas_y_zona(c.notas or "")
    detalles_ordenados = sorted(
        c.detalles,
        key=lambda detalle: (detalle.capitulo or "").strip().casefold(),
    )
    return render_template(
        "cotizacion_view.html",
        c=c,
        detalles_ordenados=detalles_ordenados,
        zona_actual=zona_actual,
        condiciones_finales=condiciones_finales,
        notas_adicionales=notas_adicionales,
        title=f"Ver {c.folio}",
    )

@app.route("/cotizaciones/<int:cot_id>/seguimiento")
@login_required
def cotizacion_seguimiento(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    es_obra_ganada = any(
        (valor or "").strip().upper() in ESTATUS_COTIZACION_GANADA
        for valor in (c.estatus, c.resultado)
    )
    return render_template(
        "cotizacion_seguimiento.html",
        c=c,
        cliente_info=_cliente_seguimiento_payload(
            cliente=c.cliente,
            responsable=c.responsable,
            extras=[
                {"label": "Región", "value": c.region or "MÉXICO"},
                {"label": "Proyecto", "value": c.proyecto},
                {"label": "Ciudad de trabajo", "value": c.ciudad_trabajo},
            ],
        ),
        seguimientos=c.seguimientos,
        valid_estatus=VALID_ESTATUS,
        mention_users=_usuarios_menciones_payload(),
        can_manage_assignments=can_manage_quote_assignments(),
        es_obra_ganada=es_obra_ganada,
        title=f"Seguimiento {c.folio}",
    )


def _cotizacion_es_obra(cotizacion: Cotizacion) -> bool:
    return any(
        (valor or "").strip().upper() in ESTATUS_COTIZACION_GANADA
        for valor in (cotizacion.estatus, cotizacion.resultado)
    )


@app.route("/cotizaciones/<int:cot_id>/obra")
@login_required
def seguimiento_obra(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    if not _cotizacion_es_obra(c):
        flash("El seguimiento de obra se habilita cuando la cotización está ganada, contratada o al 100%.", "warning")
        return redirect(url_for("cotizacion_seguimiento", cot_id=c.id))

    actividades = list(c.cronograma_obra or [])
    bitacora = list(c.bitacora_obra or [])
    avance_programado = 0.0
    if actividades:
        avance_programado = sum(float(item.avance or 0) for item in actividades) / len(actividades)
    ultima_bitacora = bitacora[0] if bitacora else None
    return render_template(
        "seguimiento_obra.html",
        c=c,
        actividades=actividades,
        bitacora=bitacora,
        avance_programado=avance_programado,
        ultima_bitacora=ultima_bitacora,
        tipos_bitacora=["AVANCE", "INCIDENCIA", "CALIDAD", "SEGURIDAD", "ESTIMACIÓN", "CAMBIO", "ENTREGA"],
        estatus_cronograma=["PENDIENTE", "EN PROCESO", "DETENIDA", "TERMINADA"],
        title=f"Seguimiento de obra {c.folio}",
    )


@app.route("/cotizaciones/<int:cot_id>/obra/bitacora", methods=["POST"])
@login_required
def crear_bitacora_obra(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    if not _cotizacion_es_obra(c):
        abort(400)
    tipo = (request.form.get("tipo") or "AVANCE").strip().upper()
    comentario = (request.form.get("comentario") or "").strip()
    fecha_raw = (request.form.get("fecha") or "").strip()
    avance_raw = (request.form.get("avance_fisico") or "").strip()
    if tipo not in {"AVANCE", "INCIDENCIA", "CALIDAD", "SEGURIDAD", "ESTIMACIÓN", "CAMBIO", "ENTREGA"}:
        tipo = "AVANCE"
    if not comentario:
        flash("Describe el avance o acontecimiento de la obra.", "warning")
        return redirect(url_for("seguimiento_obra", cot_id=c.id))
    try:
        fecha = datetime.strptime(fecha_raw, "%Y-%m-%dT%H:%M") if fecha_raw else now_cdmx_naive()
        avance = min(100.0, max(0.0, float(avance_raw))) if avance_raw else None
    except ValueError:
        flash("Revisa la fecha y el porcentaje de avance.", "danger")
        return redirect(url_for("seguimiento_obra", cot_id=c.id))
    db.session.add(ObraBitacora(
        cotizacion_id=c.id,
        usuario_id=getattr(current_user, "id", None),
        fecha=fecha,
        tipo=tipo,
        avance_fisico=avance,
        comentario=comentario,
        autor=responsable_actual() or "Sistema",
    ))
    db.session.commit()
    flash("Registro agregado a la bitácora de obra.", "success")
    return redirect(url_for("seguimiento_obra", cot_id=c.id))


@app.route("/cotizaciones/<int:cot_id>/obra/cronograma", methods=["POST"])
@login_required
def crear_actividad_obra(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    if not _cotizacion_es_obra(c):
        abort(400)
    actividad = (request.form.get("actividad") or "").strip()
    responsable = (request.form.get("responsable") or "").strip()
    notas = (request.form.get("notas") or "").strip()
    try:
        fecha_inicio = datetime.strptime(request.form.get("fecha_inicio") or "", "%Y-%m-%d").date()
        fecha_fin = datetime.strptime(request.form.get("fecha_fin") or "", "%Y-%m-%d").date()
    except ValueError:
        flash("Captura fechas válidas para la actividad.", "danger")
        return redirect(url_for("seguimiento_obra", cot_id=c.id))
    if not actividad or fecha_fin < fecha_inicio:
        flash("Captura la actividad y verifica que la fecha final no sea anterior al inicio.", "warning")
        return redirect(url_for("seguimiento_obra", cot_id=c.id))
    orden = (
        db.session.query(db.func.max(ObraCronogramaActividad.orden))
        .filter(ObraCronogramaActividad.cotizacion_id == c.id)
        .scalar()
        or 0
    ) + 1
    db.session.add(ObraCronogramaActividad(
        cotizacion_id=c.id,
        actividad=actividad,
        responsable=responsable,
        fecha_inicio=fecha_inicio,
        fecha_fin=fecha_fin,
        notas=notas,
        orden=orden,
    ))
    db.session.commit()
    flash("Actividad agregada al cronograma.", "success")
    return redirect(url_for("seguimiento_obra", cot_id=c.id))


@app.route("/cotizaciones/<int:cot_id>/obra/cronograma/<int:actividad_id>", methods=["POST"])
@login_required
def actualizar_actividad_obra(cot_id: int, actividad_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    actividad = ObraCronogramaActividad.query.filter_by(id=actividad_id, cotizacion_id=c.id).first_or_404()
    accion = (request.form.get("accion") or "actualizar").strip().lower()
    if accion == "eliminar":
        db.session.delete(actividad)
        db.session.commit()
        flash("Actividad eliminada del cronograma.", "success")
        return redirect(url_for("seguimiento_obra", cot_id=c.id))
    estatus = (request.form.get("estatus") or "PENDIENTE").strip().upper()
    try:
        avance = min(100.0, max(0.0, float(request.form.get("avance") or 0)))
    except ValueError:
        avance = float(actividad.avance or 0)
    if estatus not in {"PENDIENTE", "EN PROCESO", "DETENIDA", "TERMINADA"}:
        estatus = actividad.estatus
    if avance >= 100:
        estatus = "TERMINADA"
    actividad.avance = avance
    actividad.estatus = estatus
    actividad.notas = (request.form.get("notas") or actividad.notas or "").strip()
    db.session.commit()
    flash("Avance del cronograma actualizado.", "success")
    return redirect(url_for("seguimiento_obra", cot_id=c.id))

@app.route("/cotizaciones/<int:cot_id>/seguimiento", methods=["POST"])
@login_required
def crear_cotizacion_seguimiento(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)

    nuevo_estatus = (request.form.get("estatus") or "").strip().upper()
    comentario = (request.form.get("comentario") or "").strip()
    tagged_users = _usuarios_mencionados_en_comentario(comentario)
    hubo_cambio = False

    if nuevo_estatus:
        if nuevo_estatus not in VALID_ESTATUS:
            flash("Selecciona un estatus válido.", "danger")
            return redirect(url_for("cotizacion_seguimiento", cot_id=c.id))
        if (c.estatus or "").strip().upper() != nuevo_estatus:
            c.estatus = nuevo_estatus
            if nuevo_estatus in ESTATUS_COTIZACION_GANADA:
                c.resultado = "GANADA"
            hubo_cambio = True

    if not comentario and not hubo_cambio:
        flash("Haz un cambio de estatus o escribe un comentario para guardar.", "warning")
        return redirect(url_for("cotizacion_seguimiento", cot_id=c.id))

    seg = None
    autor = (responsable_actual() or "Sistema").strip()
    if comentario:
        seg = CotizacionSeguimiento(
            cotizacion_id=c.id,
            usuario_id=getattr(current_user, "id", None),
            autor=autor,
            comentario=comentario,
            fecha_seguimiento=now_cdmx_naive(),
            actualizado_en=now_cdmx_naive(),
        )
        db.session.add(seg)
        db.session.flush()
        _queue_followup_messenger_reminder(
            usuario=current_user,
            module_key="cotizacion",
            module_label="Cotizaciones",
            item_id=c.id,
            item_label=c.folio or f"Cotización #{c.id}",
            seguimiento_id=seg.id,
            comentario=comentario,
            view_endpoint="cotizacion_seguimiento",
            view_params={"cot_id": c.id, "_anchor": f"seguimiento-{seg.id}"},
        )
        c.ultimo_contacto = now_cdmx_naive()

    db.session.commit()

    if seg is not None:
        try:
            _send_quote_followup_push(c, seg)
        except Exception as exc:
            logger.warning("Push de seguimiento fallida: %s", exc)
        try:
            _notify_tagged_followup(
                tagged_users=tagged_users,
                module_label="Cotizaciones",
                item_label=c.folio or f"Cotización #{c.id}",
                autor=autor,
                comentario=comentario,
                view_endpoint="cotizacion_seguimiento",
                view_params={"cot_id": c.id, "_anchor": f"seguimiento-{seg.id}"},
            )
        except Exception as exc:
            logger.exception("No se pudo notificar etiquetas de cotizacion %s", c.id)
            flash(f"Seguimiento guardado, pero no se pudo enviar correo a etiquetados: {exc}", "warning")
            return redirect(url_for("cotizacion_seguimiento", cot_id=c.id, _anchor=f"seguimiento-{seg.id}"))

    if seg is not None and hubo_cambio:
        flash("Se guardó el seguimiento y también se actualizó la cotización.", "success")
    elif seg is not None:
        flash("Seguimiento guardado correctamente.", "success")
    else:
        flash("Cambios de la cotización guardados.", "success")

    if seg is not None:
        return redirect(url_for("cotizacion_seguimiento", cot_id=c.id, _anchor=f"seguimiento-{seg.id}"))
    return redirect(url_for("cotizacion_seguimiento", cot_id=c.id))

@app.route("/cotizaciones/<int:cot_id>/seguimiento/<int:seg_id>/editar", methods=["POST"])
@login_required
def editar_cotizacion_seguimiento(cot_id: int, seg_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    seg = CotizacionSeguimiento.query.filter_by(id=seg_id, cotizacion_id=c.id).first_or_404()
    require_followup_author_or_admin(seg)

    comentario = (request.form.get("comentario") or "").strip()
    if not comentario:
        flash("El comentario no puede quedar vacío.", "warning")
        return redirect(url_for("cotizacion_seguimiento", cot_id=c.id))

    seg.comentario = comentario
    seg.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash("Seguimiento actualizado.", "success")
    return redirect(url_for("cotizacion_seguimiento", cot_id=c.id))

@app.route("/cotizaciones/<int:cot_id>/seguimiento/<int:seg_id>/eliminar", methods=["POST"])
@login_required
def eliminar_cotizacion_seguimiento(cot_id: int, seg_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)
    seg = CotizacionSeguimiento.query.filter_by(id=seg_id, cotizacion_id=c.id).first_or_404()
    require_followup_author_or_admin(seg)

    db.session.delete(seg)
    db.session.commit()
    flash("Seguimiento eliminado.", "success")
    return redirect(url_for("cotizacion_seguimiento", cot_id=c.id))

@app.route("/cotizaciones/<int:cot_id>/ver")
@login_required
def ver_cotizacion(cot_id: int):
    cot = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(cot)
    condiciones_finales = _condiciones_comerciales_finales(cot.notas or "")
    notas_adicionales, _ = _split_notas_y_zona(cot.notas or "")
    detalles_ordenados = sorted(
        cot.detalles,
        key=lambda detalle: (detalle.capitulo or "").strip().casefold(),
    )
    return render_template(
        "cotizacion_view.html",
        c=cot,
        detalles_ordenados=detalles_ordenados,
        condiciones_finales=condiciones_finales,
        notas_adicionales=notas_adicionales,
        title=f"Vista de {cot.folio}",
    )

# ---------------------------------------------------------
# API: actualizar estatus (inline) + WhatsApp
# ---------------------------------------------------------
@app.route("/api/cotizaciones/<int:cot_id>/estatus", methods=["POST"])
@login_required
def api_update_estatus(cot_id):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)

    ct = request.headers.get("Content-Type", "")
    if "application/json" in ct:
        data = request.get_json(silent=True) or {}
        nuevo = (data.get("estatus") or "").upper().strip()
    else:
        nuevo = (request.form.get("estatus") or "").upper().strip()

    if nuevo not in VALID_ESTATUS:
        return jsonify({"ok": False, "error": "Estatus inválido"}), 400

    anterior = c.estatus
    if nuevo == anterior:
        return jsonify({"ok": True, "folio": c.folio, "estatus": nuevo, "mensaje": "Sin cambios."})

    c.estatus = nuevo
    if nuevo in ESTATUS_COTIZACION_GANADA:
        c.resultado = "GANADA"
    db.session.commit()

    email_warning = None
    if nuevo in {"APROBADO", "AUTORIZADO", "RECHAZADO"}:
        try:
            _send_quote_review_response_email(c, nuevo)
        except Exception as e:
            logger.warning("Correo de respuesta de cotizacion fallido: %s", e)
            email_warning = str(e)

    try:
        _send_quote_status_push(c, anterior, nuevo)
    except Exception as e:
        logger.warning("Push de estatus fallida: %s", e)

    try:
        body = (
            f"🔄 *Actualización de estatus*\\n"
            f"Folio: *{c.folio}*\\n"
            f"Anterior: {anterior}\\n"
            f"Nuevo: *{nuevo}*\\n"
            f"Total: {money(c.total)}"
        )
        send_whatsapp_multi(ADMIN_LIST, body)
    except Exception as e:
        print(f"[Twilio] Error al enviar notificación de estatus: {e}", file=sys.stderr)

    return jsonify({
        "ok": True,
        "folio": c.folio,
        "estatus": nuevo,
        "mensaje": f"Estatus de la cotización {c.folio} actualizado a {nuevo}.",
        "email_warning": email_warning,
    })

@app.route("/api/cotizaciones/<int:cot_id>/estatus-aprobacion", methods=["POST"])
@login_required
def api_update_estatus_aprobacion(cot_id):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)

    ct = request.headers.get("Content-Type", "")
    if "application/json" in ct:
        data = request.get_json(silent=True) or {}
        nuevo = (data.get("estatus_aprobacion") or data.get("estatus") or "").upper().strip()
    else:
        nuevo = (request.form.get("estatus_aprobacion") or request.form.get("estatus") or "").upper().strip()
    if nuevo == "APROBADO":
        nuevo = "APROBADA"
    elif nuevo == "RECHAZADO":
        nuevo = "RECHAZADA"
    elif nuevo == "EN REVISION":
        nuevo = "EN REVISIÓN"

    if nuevo not in VALID_ESTATUS_APROBACION:
        return jsonify({"ok": False, "error": "Estatus de aprobación inválido"}), 400

    anterior = (c.estatus_aprobacion or "EN REVISIÓN").strip().upper()
    if anterior == "EN REVISION":
        anterior = "EN REVISIÓN"
    if nuevo == anterior:
        return jsonify({"ok": True, "folio": c.folio, "estatus_aprobacion": nuevo, "mensaje": "Sin cambios."})

    c.estatus_aprobacion = nuevo
    db.session.commit()

    email_warning = None
    try:
        _send_quote_review_response_email(c, nuevo)
    except Exception as e:
        logger.warning("Correo de respuesta de aprobación de cotizacion fallido: %s", e)
        email_warning = str(e)

    try:
        _send_quote_review_result_push(c, nuevo)
    except Exception as e:
        logger.warning("Push de aprobación fallida: %s", e)

    return jsonify({
        "ok": True,
        "folio": c.folio,
        "estatus_aprobacion": nuevo,
        "mensaje": f"Estatus de aprobación de {c.folio} actualizado a {nuevo}.",
        "email_warning": email_warning,
    })

# ---------------------------------------------------------
# Exportaciones CSV / Excel
# ---------------------------------------------------------
@app.route("/cotizaciones/<int:cot_id>/export.csv")
@login_required
def export_cotizacion_csv(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)

    output = io.StringIO()
    w = csv.writer(output)

    w.writerow(["Folio","Región","Fecha","Estatus","Representante","Cliente","Empresa","Subtotal","IVA %","IVA $","Total","Notas"])
    w.writerow([
        c.folio, c.region or "MÉXICO", c.fecha.strftime("%Y-%m-%d %H:%M"), c.estatus, (c.responsable or ""),
        c.cliente.nombre_cliente if c.cliente else "",
        c.cliente.empresa if c.cliente else "",
        f"{c.subtotal:.2f}",
        f"{c.iva_porc:.2f}", f"{c.iva_monto:.2f}",
        f"{c.total:.2f}", (c.notas or "")
    ])
    w.writerow([])
    w.writerow(["Capitulo","Cant","Unidad","Concepto","Sistema","PU","Subtotal","Descripción"])
    for d in c.detalles:
        w.writerow([
            getattr(d, "capitulo", "") or "", d.cantidad, d.unidad or "", d.nombre_concepto, d.sistema or "",
            f"{d.precio_unitario:.2f}", f"{d.subtotal:.2f}", (d.descripcion or "")
        ])
    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={'Content-Disposition': f'attachment; filename="{c.folio or "cotizacion"}.csv"'}
    )

@app.route("/cotizaciones/<int:cot_id>/export.xlsx")
@login_required
def export_cotizacion_xlsx(cot_id: int):
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)

    wb = Workbook()
    ws = wb.active
    ws.title = "Cotización"

    bold = Font(bold=True)
    center = Alignment(horizontal="center", vertical="center", wrap_text=True)
    right = Alignment(horizontal="right", vertical="center")
    left = Alignment(horizontal="left", vertical="top", wrap_text=True)
    header_fill = PatternFill("solid", fgColor=MAR_BLUE_XLSX)
    white = Font(color="FFFFFF", bold=True)
    thin = Side(style="thin", color="DDDDDD")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    ws.merge_cells("A1:G1"); ws["A1"] = f"COTIZACIÓN {c.folio}"
    ws["A1"].font = Font(bold=True, size=14); ws["A1"].alignment = center

    ws.append(["Folio", c.folio, "", "Fecha", c.fecha.strftime("%d/%m/%Y %H:%M"), ""])
    ws.append(["Cliente", (c.cliente.nombre_cliente if c.cliente else ""), "", "Empresa", (c.cliente.empresa if c.cliente else ""), ""])
    ws.append(["Representante", c.responsable or "", "", "Estatus", c.estatus, ""])
    ws.append(["Región", c.region or "MÉXICO", "", "Moneda", moneda_label(normalize_moneda(c.moneda)), ""])
    ws.append([])

    headers = ["Capitulo", "Cant", "Unidad", "Concepto", "Sistema", "Precio Unit.", "Subtotal"]
    ws.append(headers)
    for col in range(1, 8):
        cell = ws.cell(row=ws.max_row, column=col)
        cell.fill = header_fill; cell.font = white; cell.alignment = center; cell.border = border

    for d in c.detalles:
        ws.append([getattr(d, "capitulo", "") or "", d.cantidad, d.unidad or "", d.nombre_concepto, d.sistema or "",
                   float(d.precio_unitario or 0), float(d.subtotal or 0)])
        r = ws.max_row
        for col in range(1, 8):
            ws.cell(row=r, column=col).border = border
        ws.cell(row=r, column=2).number_format = '0.00'
        ws.cell(row=r, column=6).number_format = '"$"#,##0.00'
        ws.cell(row=r, column=7).number_format = '"$"#,##0.00'
        ws.cell(row=r, column=4).alignment = left

    ws.append([])
    ws.append(["", "", cantidad_en_letra_mn(c.total)])
    ws.append(["", "Subtotal:", float(c.subtotal or 0)])
    ws.append(["", f"IVA ({c.iva_porc:.2f}%):", float(c.iva_monto or 0)])
    ws.append(["", "Total:", float(c.total or 0)])
    for r in range(ws.max_row-2, ws.max_row+1):
        ws.cell(row=r, column=2).font = bold
        ws.cell(row=r, column=3).number_format = '"$"#,##0.00'
        ws.cell(row=r, column=3).alignment = right

    ws.column_dimensions["A"].width = 10
    ws.column_dimensions["B"].width = 10
    ws.column_dimensions["C"].width = 70
    ws.column_dimensions["D"].width = 25
    ws.column_dimensions["E"].width = 15
    ws.column_dimensions["F"].width = 15

    bio = io.BytesIO()
    wb.save(bio); bio.seek(0)
    return Response(
        bio.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{c.folio}.xlsx"'}
    )


def _email_body_cotizacion(c: Cotizacion) -> str:
    cli = c.cliente
    atencion = ""
    if cli:
        atencion = (cli.nombre_cliente or cli.empresa or "").strip()

    return (
        f"Con atención a: {atencion}\n\n"
        "Buenas tardes, por medio de la presente hacemos llegar la cotización requerida.\n\n"
        "Cualquier duda, estamos a sus órdenes.\n"
        "Saludos cordiales.\n"
    )


def _email_signature_text() -> str:
    return (
        "\n"
        "POLIUTECH RECUBRIMIENTOS ESPECIALIZADOS\n"
        "oficinas: 5559380536, 5559386530\n"
        "Número celular: 5534662836\n"
        "Correo electrónico: cotizaciones@poliutech.com\n"
        "www.poliutech.com\n"
    )


def _email_body_cotizacion_html(c: Cotizacion) -> str:
    cli = c.cliente
    atencion = ""
    if cli:
        atencion = escape((cli.nombre_cliente or cli.empresa or "").strip())

    return f"""
    <html>
      <body style="font-family: Arial, sans-serif; color: #222; line-height: 1.45;">
        <p style="margin: 0 0 16px 0;">Con atención a: {atencion}</p>
        <p style="margin: 0 0 16px 0;">Buenas tardes, por medio de la presente hacemos llegar la cotización requerida.</p>
        <p style="margin: 0 0 22px 0;">Cualquier duda, estamos a sus órdenes.<br>Saludos cordiales.</p>

        <div style="padding-top: 14px; border-top: 1px solid #cfcfcf; max-width: 620px;">
          <div style="font-size: 14px; margin-bottom: 14px;">
            <div style="font-weight: 700;">POLIUTECH RECUBRIMIENTOS ESPECIALIZADOS</div>
            <div>oficinas:. 5559380536, 5559386530</div>
            <div>Número celular. 5534662836</div>
            <div>Correo electrónico : <a href="mailto:cotizaciones@poliutech.com">cotizaciones@poliutech.com</a></div>
            <div><a href="https://www.poliutech.com" target="_blank">www.poliutech.com</a></div>
          </div>
          <div>
            <img src="cid:poliutech-logo" alt="Poliutech" style="display:block; width:280px; height:auto; border:0;">
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _parse_email_list(raw: str | list[str] | tuple[str, ...] | None) -> list[str]:
    if isinstance(raw, (list, tuple)):
        parts = [str(item or "").strip() for item in raw]
        candidate = ",".join([part for part in parts if part])
    else:
        candidate = str(raw or "").strip()

    if not candidate:
        return []

    emails: list[str] = []
    for _, addr in getaddresses([candidate]):
        addr = (addr or "").strip()
        if not addr:
            continue
        if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", addr):
            raise ValueError(f"Correo inválido: {addr}")
        emails.append(addr)
    return emails


def _unique_emails(*groups: list[str]) -> list[str]:
    unique: list[str] = []
    seen: set[str] = set()
    for group in groups:
        for email in group:
            key = email.lower()
            if key not in seen:
                seen.add(key)
                unique.append(email)
    return unique


def _finanzas_auth_notify_recipients() -> list[str]:
    return notification_targets("finanzas_autorizacion", "email") or _parse_email_list(FINANZAS_AUTH_NOTIFY_EMAILS)


def _mobile_push_user_ids_for_finanzas_auth_notify() -> list[int]:
    target_emails = {email.lower() for email in _finanzas_auth_notify_recipients()}
    aliases = {"mescalera", "mesacalera", "miguel", "miguele"}
    user_ids: set[int] = set()
    for user in Usuario.query.all():
        user_name = (getattr(user, "nombre", "") or "").strip().lower()
        visible_name = (_mobile_user_responsable(user) or "").strip().lower()
        raw_visible_name = (getattr(user, "nombre_visible", "") or "").strip().lower()
        user_email = (getattr(user, "correo", "") or "").strip().lower()
        identity_parts = {user_name, visible_name, raw_visible_name}
        if (
            user_email in target_emails
            or any(part in aliases or part.startswith("mescalera ") or part.startswith("mesacalera ") or part.startswith("miguel ") for part in identity_parts if part)
        ):
            if user.id:
                user_ids.add(user.id)
    if not user_ids:
        logger.warning("Push finanzas autorizaciones: no se encontraron usuarios para %s.", sorted(target_emails))
    return list(user_ids)


def _quote_responsible_email(c: Cotizacion) -> list[str]:
    responsable = (c.responsable or "").strip()
    if not responsable:
        return []

    user = Usuario.query.filter(
        or_(
            db.func.lower(Usuario.nombre) == responsable.lower(),
            db.func.lower(db.func.coalesce(Usuario.nombre_visible, "")) == responsable.lower(),
        )
    ).first()
    if not user or not (user.correo or "").strip():
        return []
    return _parse_email_list(user.correo)


def _usuarios_etiquetables() -> list[Usuario]:
    return Usuario.query.order_by(Usuario.nombre.asc()).all()


def _usuarios_menciones_payload() -> list[dict]:
    return [
        {
            "id": usuario.id,
            "nombre": usuario.nombre or "",
            "correo": usuario.correo or "",
        }
        for usuario in _usuarios_etiquetables()
        if usuario.nombre and usuario.correo
    ]


def _normalize_mention_text(value: str) -> str:
    text = unicodedata.normalize("NFKD", value or "")
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", text).strip().lower()


def _usuarios_mencionados_en_comentario(comentario: str) -> list[Usuario]:
    normalized_comment = _normalize_mention_text(comentario)
    if "@" not in normalized_comment:
        return []

    mentioned: list[Usuario] = []
    seen_ids: set[int] = set()
    users = sorted(_usuarios_etiquetables(), key=lambda user: len(user.nombre or ""), reverse=True)
    for usuario in users:
        nombre = _normalize_mention_text(usuario.nombre or "")
        if not nombre:
            continue
        pattern = rf"@\s*{re.escape(nombre)}(?=$|[\s.,;:!?\)\]\}}])"
        if re.search(pattern, normalized_comment) and usuario.id not in seen_ids:
            mentioned.append(usuario)
            seen_ids.add(usuario.id)
    return mentioned


def _followup_tag_email_html(
    *,
    usuario: Usuario,
    module_label: str,
    item_label: str,
    autor: str,
    comentario: str,
    view_url: str,
) -> str:
    usuario_nombre = escape(usuario.nombre or "Usuario")
    module_label = escape(module_label)
    item_label = escape(item_label)
    autor = escape(autor or "Sistema")
    comentario_html = escape(comentario or "").replace("\n", "<br>")
    view_url = escape(view_url)
    return f"""
    <div style="font-family:Arial,sans-serif;background:#f5f7fb;padding:24px;color:#172033;">
      <div style="max-width:680px;margin:0 auto;background:#ffffff;border:1px solid #dde3ea;border-radius:10px;overflow:hidden;">
        <div style="background:#0C3C78;color:#ffffff;padding:18px 22px;">
          <h2 style="margin:0;font-size:20px;">Te etiquetaron en un seguimiento</h2>
          <div style="font-size:13px;opacity:.92;margin-top:4px;">{module_label}</div>
        </div>
        <div style="padding:22px;">
          <p style="margin:0 0 12px 0;">Hola <b>{usuario_nombre}</b>,</p>
          <p style="margin:0 0 18px 0;"><b>{autor}</b> te etiquetó en <b>{item_label}</b>.</p>
          <div style="border:1px solid #dde3ea;background:#f8fafc;border-radius:8px;padding:14px 16px;line-height:1.5;">
            {comentario_html or "Sin comentario."}
          </div>
          <table role="presentation" cellpadding="0" cellspacing="0" border="0" align="center" style="margin:28px auto 8px auto;">
            <tr>
              <td align="center" bgcolor="#0C3C78" style="border-radius:10px;box-shadow:0 8px 18px rgba(12,60,120,0.28);">
                <a href="{view_url}" target="_blank" style="display:inline-block;min-width:190px;padding:15px 28px;border-radius:10px;background:#0C3C78;color:#ffffff !important;text-decoration:none;font-size:17px;font-weight:800;letter-spacing:.4px;text-align:center;">
                  VER SEGUIMIENTO
                </a>
              </td>
            </tr>
          </table>
          <p style="margin:20px 0 0 0;color:#64748b;font-size:12px;">Si el botón no abre, copia este enlace en tu navegador:<br>{view_url}</p>
        </div>
      </div>
    </div>
    """


def _send_followup_tag_emails(
    *,
    tagged_users: list[Usuario],
    module_label: str,
    item_label: str,
    autor: str,
    comentario: str,
    view_url: str,
) -> int:
    sent = 0
    for usuario in tagged_users:
        recipients = _parse_email_list(getattr(usuario, "correo", None))
        if not recipients:
            continue
        msg = EmailMessage()
        msg["Subject"] = f"Te etiquetaron en {module_label}: {item_label}"
        msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
        msg["To"] = ", ".join(recipients)
        msg.set_content(
            f"Hola {usuario.nombre or 'Usuario'},\n\n"
            f"{autor or 'Sistema'} te etiquetó en {module_label}: {item_label}.\n\n"
            f"Seguimiento:\n{comentario or 'Sin comentario.'}\n\n"
            f"VER: {view_url}\n"
        )
        msg.add_alternative(
            _followup_tag_email_html(
                usuario=usuario,
                module_label=module_label,
                item_label=item_label,
                autor=autor,
                comentario=comentario,
                view_url=view_url,
            ),
            subtype="html",
        )
        _send_smtp_message(msg, to_addrs=recipients)
        sent += 1
    return sent


def _notify_tagged_followup(
    *,
    tagged_users: list[Usuario],
    module_label: str,
    item_label: str,
    autor: str,
    comentario: str,
    view_endpoint: str,
    view_params: dict,
) -> int:
    if not tagged_users:
        return 0
    view_url = url_for(view_endpoint, _external=True, **view_params)
    preview = " ".join((comentario or "").split())
    if len(preview) > 220:
        preview = preview[:217].rstrip() + "..."
    _create_in_app_notifications(
        [user.id for user in tagged_users if user.id],
        title=f"Te etiquetaron en {module_label}",
        body=f"{autor or 'Sistema'} · {item_label}: {preview or 'Sin comentario.'}",
        data={"type": "seguimiento_etiqueta", "url": view_url},
    )
    return _send_followup_tag_emails(
        tagged_users=tagged_users,
        module_label=module_label,
        item_label=item_label,
        autor=autor,
        comentario=comentario,
        view_url=view_url,
    )


def _queue_messenger_notification(
    *,
    usuario: Usuario,
    source_key: str,
    title: str,
    body: str,
    view_url: str,
    deliver_at: datetime,
) -> Optional[MessengerNotificationOutbox]:
    correo = (getattr(usuario, "correo", None) or "").strip().lower()
    if not correo:
        logger.warning(
            "Messenger: el usuario %s no tiene correo; no se encoló %s.",
            getattr(usuario, "id", None),
            source_key,
        )
        return None

    if deliver_at.tzinfo is None:
        deliver_at = deliver_at.replace(tzinfo=TZ_CDMX)
    payload = {
        "email": correo,
        "sourceKey": source_key,
        "title": title[:180],
        "body": body[:2000],
        "url": view_url,
        "deliverAt": deliver_at.isoformat(),
    }
    existing = MessengerNotificationOutbox.query.filter_by(source_key=source_key).first()
    if existing is not None:
        return existing

    entry = MessengerNotificationOutbox(
        source_key=source_key,
        usuario_id=getattr(usuario, "id", None),
        correo=correo,
        payload_json=json.dumps(payload, ensure_ascii=False),
        siguiente_intento_en=now_cdmx_naive(),
    )
    db.session.add(entry)
    return entry


def _queue_followup_messenger_reminder(
    *,
    usuario: Usuario,
    module_key: str,
    module_label: str,
    item_id: int,
    item_label: str,
    seguimiento_id: int,
    comentario: str,
    view_endpoint: str,
    view_params: dict,
) -> Optional[MessengerNotificationOutbox]:
    preview = " ".join((comentario or "").split())
    if len(preview) > 360:
        preview = preview[:357].rstrip() + "..."
    return _queue_messenger_notification(
        usuario=usuario,
        source_key=f"{module_key}:{item_id}:seguimiento:{seguimiento_id}:dia-siguiente",
        title=f"Recordatorio de seguimiento · {item_label}",
        body=(
            f"Ayer registraste un seguimiento en {module_label}. "
            f"Revísalo hoy: {preview or 'Sin comentario.'}"
        ),
        view_url=url_for(view_endpoint, _external=True, **view_params),
        deliver_at=datetime.now(TZ_CDMX) + timedelta(days=1),
    )


def procesar_messenger_notification_outbox(limit: int = 50) -> dict[str, int]:
    result = {"checked": 0, "sent": 0, "failed": 0}
    if not POLIUTECH_MESSENGER_URL or not MAR_MESSENGER_SHARED_SECRET:
        return result

    with app.app_context():
        ahora = now_cdmx_naive()
        rows = (
            MessengerNotificationOutbox.query
            .filter(
                MessengerNotificationOutbox.enviado_en.is_(None),
                MessengerNotificationOutbox.siguiente_intento_en <= ahora,
            )
            .order_by(MessengerNotificationOutbox.siguiente_intento_en.asc())
            .limit(max(1, min(int(limit), 200)))
            .all()
        )
        result["checked"] = len(rows)

        for entry in rows:
            try:
                payload = json.loads(entry.payload_json)
                response = requests.post(
                    f"{POLIUTECH_MESSENGER_URL}/api/integrations/mar/notifications",
                    headers={
                        "Authorization": f"Bearer {MAR_MESSENGER_SHARED_SECRET}",
                        "Content-Type": "application/json",
                    },
                    json=payload,
                    timeout=(3.05, MESSENGER_REQUEST_TIMEOUT_SECONDS),
                )
                response.raise_for_status()
                entry.enviado_en = now_cdmx_naive()
                entry.ultimo_error = None
                result["sent"] += 1
            except Exception as exc:
                entry.intentos = int(entry.intentos or 0) + 1
                espera_minutos = min(360, 2 ** min(entry.intentos, 8))
                entry.siguiente_intento_en = now_cdmx_naive() + timedelta(minutes=espera_minutos)
                entry.ultimo_error = f"{type(exc).__name__}: {exc}"[:1000]
                result["failed"] += 1
                logger.warning(
                    "Messenger: fallo al despachar %s (intento %s): %s",
                    entry.source_key,
                    entry.intentos,
                    exc,
                )
            finally:
                entry.actualizado_en = now_cdmx_naive()
                db.session.commit()
    return result


def _send_cotizacion_email(c: Cotizacion, recipients: list[str], cc: list[str] | None = None, bcc: list[str] | None = None) -> None:
    cc = cc or []
    bcc = bcc or []
    pdf_response = export_cotizacion_pdf(c.id)
    pdf_response.direct_passthrough = False
    pdf_bytes = pdf_response.get_data()

    msg = EmailMessage()
    msg["Subject"] = f"Cotización {c.folio}"
    msg["From"] = SMTP_FROM
    msg["To"] = ", ".join(recipients)
    if cc:
        msg["Cc"] = ", ".join(cc)
    msg.set_content(_email_body_cotizacion(c) + _email_signature_text())
    msg.add_alternative(_email_body_cotizacion_html(c), subtype="html")

    logo_path = Path(app.static_folder or "static") / "logo.png"
    if logo_path.exists():
        logo_bytes = logo_path.read_bytes()
        mime_type, _ = mimetypes.guess_type(str(logo_path))
        maintype, subtype = ("image", "jpeg")
        if mime_type and "/" in mime_type:
            maintype, subtype = mime_type.split("/", 1)
        html_part = msg.get_body(preferencelist=("html",))
        if html_part is not None:
            html_part.add_related(
                logo_bytes,
                maintype=maintype,
                subtype=subtype,
                cid="<poliutech-logo>",
            )

    msg.add_attachment(
        pdf_bytes,
        maintype="application",
        subtype="pdf",
        filename=f"{c.folio}.pdf",
    )

    _send_smtp_message(msg, to_addrs=[*recipients, *cc, *bcc])


def _quote_updated_mail_html(c: Cotizacion, view_url: str, approve_url: str, reject_url: str) -> str:
    cli = c.cliente
    folio = escape(c.folio or f"#{c.id}")
    cliente = escape(cli.nombre_cliente if cli else "Sin cliente")
    empresa = escape(cli.empresa if cli and cli.empresa else "Sin empresa")
    proyecto = escape(c.proyecto or "Sin proyecto")
    responsable = escape(c.responsable or "Sin responsable")
    estatus = escape(c.estatus or "Sin estatus")
    aprobacion = escape(c.estatus_aprobacion or "Sin estatus")
    total = f"{money(c.total)} {escape(c.moneda or 'MXN')}"
    button_base = (
        "display:inline-block;min-width:142px;text-align:center;padding:13px 18px;"
        "border-radius:8px;text-decoration:none;font-weight:800;font-size:15px;"
        "margin:0 8px 10px 0;"
    )
    ya_aprobada = (c.estatus_aprobacion or "").strip().upper() == "APROBADA"
    intro = (
        "Se guardaron cambios en esta cotizacion. Como ya estaba aprobada, conserva su aprobación y no requiere una nueva autorización."
        if ya_aprobada
        else "Se guardaron cambios en esta cotizacion y vuelve a quedar pendiente de aprobacion. Se adjunta el PDF actualizado."
    )
    acciones_revision = "" if ya_aprobada else f"""
                <a href="{approve_url}" style="{button_base}background:#16854f;color:#ffffff;border:1px solid #16854f;">APROBAR</a>
                <a href="{reject_url}" style="{button_base}background:#c62828;color:#ffffff;border:1px solid #c62828;">RECHAZAR</a>"""
    return f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:760px;margin:0 auto;padding:30px 16px;">
          <div style="background:#ffffff;border:1px solid #d9e2ec;border-radius:10px;overflow:hidden;">
            <div style="background:#0C3C78;color:#ffffff;padding:24px 28px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;">MAR · Poliutech</div>
              <div style="font-size:24px;font-weight:900;margin-top:6px;">Cotizacion editada</div>
              <div style="font-size:14px;opacity:.95;margin-top:7px;">{folio}</div>
            </div>
            <div style="padding:28px;">
              <p style="margin:0 0 22px 0;font-size:15px;color:#475569;">{intro}</p>
              <table style="border-collapse:collapse;width:100%;background:#ffffff;border:1px solid #dbe4ef;border-radius:10px;overflow:hidden;">
                <tr><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Cliente</td><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;">{cliente}</td></tr>
                <tr><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Empresa</td><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;">{empresa}</td></tr>
                <tr><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Proyecto</td><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;">{proyecto}</td></tr>
                <tr><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Responsable</td><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;">{responsable}</td></tr>
                <tr><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Seguimiento</td><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;">{estatus}</td></tr>
                <tr><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Aprobacion</td><td style="padding:13px 16px;border-bottom:1px solid #edf2f7;">{aprobacion}</td></tr>
                <tr><td style="padding:13px 16px;color:#64748b;font-weight:800;">Total</td><td style="padding:13px 16px;color:#0C3C78;font-size:20px;font-weight:900;">{total}</td></tr>
              </table>
              <div style="margin-top:24px;">
                {acciones_revision}
                <a href="{view_url}" style="{button_base}background:#0C3C78;color:#ffffff;border:1px solid #0C3C78;">VER COTIZACION</a>
              </div>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _send_quote_updated_email(c: Cotizacion) -> None:
    recipients = _unique_emails(
        _quote_responsible_email(c),
        _parse_email_list(COTIZACION_REVIEW_EMAIL),
        _parse_email_list(COTIZACION_RESPONSE_EMAIL),
        _parse_email_list(COTIZACION_APPROVALS_EMAIL),
        _parse_email_list(COTIZACION_REVIEW_RESULT_AAZCONA_EMAIL),
    )
    bcc = _parse_email_list(COTIZACION_REVIEW_BCC_EMAIL)
    if not recipients:
        raise ValueError("No hay correo configurado para edición de cotizaciones.")

    pdf_response = export_cotizacion_pdf(c.id)
    pdf_response.direct_passthrough = False
    pdf_bytes = pdf_response.get_data()
    view_url = url_for("view_cotizacion", cot_id=c.id, _external=True)
    approve_url = url_for("cotizacion_revision_decidir", cot_id=c.id, action="approve", token=_quote_review_token(c, "approve"), _external=True)
    reject_url = url_for("cotizacion_revision_decidir", cot_id=c.id, action="reject", token=_quote_review_token(c, "reject"), _external=True)
    ya_aprobada = (c.estatus_aprobacion or "").strip().upper() == "APROBADA"
    instrucciones_revision = (
        "La cotización conserva su aprobación y no requiere una nueva autorización.\n"
        if ya_aprobada
        else f"Aprobar: {approve_url}\nRechazar: {reject_url}\n"
    )

    msg = EmailMessage()
    msg["Subject"] = f"Cotizacion editada {c.folio or c.id}"
    msg["From"] = f"COTIZACIONES POLIUTECH <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Se edito la cotizacion {c.folio or c.id}.\n"
        f"Cliente: {c.cliente.nombre_cliente if c.cliente else 'Sin cliente'}\n"
        f"Proyecto: {c.proyecto or 'Sin proyecto'}\n"
        f"Estatus seguimiento: {c.estatus or 'Sin estatus'}\n"
        f"Estatus aprobacion: {c.estatus_aprobacion or 'Sin estatus'}\n"
        f"Total: {money(c.total)} {c.moneda or 'MXN'}\n\n"
        f"{instrucciones_revision}"
        f"Ver cotizacion: {view_url}\n"
    )
    msg.add_alternative(_quote_updated_mail_html(c, view_url, approve_url, reject_url), subtype="html")
    msg.add_attachment(
        pdf_bytes,
        maintype="application",
        subtype="pdf",
        filename=f"{c.folio or c.id}.pdf",
    )

    _send_smtp_message(msg, to_addrs=[*recipients, *bcc])


def _quote_review_serializer() -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(app.secret_key, salt="cotizacion-review")


def _quote_review_token(cot: Cotizacion, action: str) -> str:
    return _quote_review_serializer().dumps({"cotizacion_id": cot.id, "action": action})


def _quote_review_load_from_token(cot_id: int, token: str, action: str) -> Cotizacion:
    try:
        payload = _quote_review_serializer().loads(token or "", max_age=60 * 60 * 24 * 45)
    except (BadSignature, SignatureExpired):
        abort(403)
    if int(payload.get("cotizacion_id") or 0) != int(cot_id):
        abort(403)
    token_action = (payload.get("action") or "").strip()
    if token_action != action:
        abort(403)
    return _cotizacion_activa_or_404(cot_id)


def _quote_status_flag_class(status: str) -> str:
    normalized = (status or "").strip().upper()
    if normalized in {"APROBADA"}:
        return "quote-flag-green"
    if normalized in {"RECHAZADA"}:
        return "quote-flag-red"
    if normalized in {"EN REVISIÓN", "EN REVISION"}:
        return "quote-flag-yellow"
    return "quote-flag-muted"


def _quote_review_mail_html(c: Cotizacion, approve_url: str, reject_url: str, review_url: str) -> str:
    cli = c.cliente
    cliente = escape(cli.nombre_cliente if cli else "Sin cliente")
    empresa = escape(cli.empresa if cli and cli.empresa else "")
    proyecto = escape(c.proyecto or "Sin proyecto")
    folio = escape(c.folio or f"#{c.id}")
    total = f"${float(c.total or 0):,.2f} {escape(c.moneda or 'MXN')}"
    responsable = escape(c.responsable or "Sin responsable")
    button_base = (
        "display:inline-block;min-width:142px;text-align:center;padding:14px 20px;"
        "border-radius:8px;text-decoration:none;font-weight:800;font-size:15px;"
        "margin:0 8px 10px 0;color:#ffffff;"
    )
    return f"""
    <html>
      <body style="margin:0;padding:0;background:#f3f6fb;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:760px;margin:0 auto;padding:28px 16px;">
          <div style="background:#ffffff;border:1px solid #dbe4ef;border-radius:10px;overflow:hidden;">
            <div style="background:#0C3C78;color:#ffffff;padding:22px 26px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;">MAR · Poliutech</div>
              <div style="font-size:23px;font-weight:800;margin-top:5px;">Cotizacion pendiente de revision</div>
              <div style="font-size:14px;opacity:.92;margin-top:6px;">{folio}</div>
            </div>
            <div style="padding:26px;">
              <p style="margin:0 0 18px 0;">Se genero una nueva cotizacion con estatus <b>EN REVISIÓN</b>.</p>
              <table style="border-collapse:collapse;width:100%;margin-bottom:22px;">
                <tr><td style="padding:10px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Cliente</td><td style="padding:10px;border-bottom:1px solid #edf2f7;">{cliente}</td></tr>
                <tr><td style="padding:10px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Empresa</td><td style="padding:10px;border-bottom:1px solid #edf2f7;">{empresa}</td></tr>
                <tr><td style="padding:10px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Proyecto</td><td style="padding:10px;border-bottom:1px solid #edf2f7;">{proyecto}</td></tr>
                <tr><td style="padding:10px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Responsable</td><td style="padding:10px;border-bottom:1px solid #edf2f7;">{responsable}</td></tr>
                <tr><td style="padding:10px;color:#64748b;font-weight:700;">Total</td><td style="padding:10px;font-size:20px;font-weight:900;color:#0C3C78;">{total}</td></tr>
              </table>
              <div>
                <a href="{reject_url}" style="{button_base}background:#c62828;border:1px solid #c62828;">RECHAZADA</a>
                <a href="{approve_url}" style="{button_base}background:#16854f;border:1px solid #16854f;">APROBADA</a>
                <a href="{review_url}" style="{button_base}background:#f0ad00;border:1px solid #f0ad00;color:#1f2937;">EN REVISIÓN</a>
              </div>
              <p style="margin:16px 0 0 0;color:#64748b;font-size:12px;">Si un boton no abre, copia el enlace desde el correo en tu navegador.</p>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _send_quote_review_email(c: Cotizacion) -> None:
    recipients = notification_targets("cotizacion_revision", "email") or _parse_email_list(COTIZACION_REVIEW_EMAIL)
    bcc = _parse_email_list(COTIZACION_REVIEW_BCC_EMAIL)
    if not recipients:
        raise ValueError("No hay correo configurado para revision de cotizaciones.")
    pdf_response = export_cotizacion_pdf(c.id)
    pdf_response.direct_passthrough = False
    pdf_bytes = pdf_response.get_data()
    approve_url = url_for("cotizacion_revision_decidir", cot_id=c.id, action="approve", token=_quote_review_token(c, "approve"), _external=True)
    reject_url = url_for("cotizacion_revision_decidir", cot_id=c.id, action="reject", token=_quote_review_token(c, "reject"), _external=True)
    review_url = url_for("cotizacion_revision_decidir", cot_id=c.id, action="review", token=_quote_review_token(c, "review"), _external=True)

    msg = EmailMessage()
    msg["Subject"] = f"Revision de cotizacion {c.folio or c.id}"
    msg["From"] = f"COTIZACIONES POLIUTECH <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Nueva cotizacion {c.folio or c.id}\n"
        f"Estatus: EN REVISIÓN\n"
        f"Total: {money(c.total)} {c.moneda or 'MXN'}\n\n"
        "Abre este correo en vista HTML para usar los botones.\n"
        f"Rechazado: {reject_url}\n"
        f"Aprobar: {approve_url}\n"
        f"En revision: {review_url}\n"
    )
    msg.add_alternative(_quote_review_mail_html(c, approve_url, reject_url, review_url), subtype="html")
    msg.add_attachment(
        pdf_bytes,
        maintype="application",
        subtype="pdf",
        filename=f"{c.folio or c.id}.pdf",
    )

    _send_smtp_message(msg, to_addrs=[*recipients, *bcc])


def _quote_review_response_mail_html(c: Cotizacion, selected_status: str, reason: str = "") -> str:
    normalized = (selected_status or "").strip().upper()
    if normalized in {"APROBADO", "APROBADA", "AUTORIZADO"}:
        accent = "#16854f"
        bg_soft = "#eaf7f0"
        title = "Cotizacion autorizada"
    elif normalized in {"RECHAZADO", "RECHAZADA"}:
        accent = "#c62828"
        bg_soft = "#fdecee"
        title = "Cotizacion rechazada"
    else:
        accent = "#f0ad00"
        bg_soft = "#fff7df"
        title = "Cotizacion en revision"

    cli = c.cliente
    folio = escape(c.folio or f"#{c.id}")
    cliente = escape(cli.nombre_cliente if cli else "Sin cliente")
    empresa = escape(cli.empresa if cli and cli.empresa else "Sin empresa")
    proyecto = escape(c.proyecto or "Sin proyecto")
    responsable = escape(c.responsable or "Sin responsable")
    total = f"{money(c.total)} {escape(c.moneda or 'MXN')}"
    motivo_html = ""
    if reason.strip():
        motivo_html = f"""
          <div style="margin-top:22px;padding:18px 20px;background:#fff;border:1px solid #f1c4c9;border-left:6px solid #c62828;border-radius:8px;">
            <div style="font-size:12px;text-transform:uppercase;letter-spacing:.7px;color:#9f1d1d;font-weight:800;margin-bottom:8px;">Motivo de rechazo</div>
            <div style="font-size:15px;line-height:1.55;color:#1f2937;white-space:pre-wrap;">{escape(reason.strip())}</div>
          </div>
        """

    return f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:760px;margin:0 auto;padding:30px 16px;">
          <div style="background:#ffffff;border:1px solid #d9e2ec;border-radius:10px;overflow:hidden;box-shadow:0 8px 24px rgba(15,45,80,.08);">
            <div style="background:{accent};color:#ffffff;padding:24px 28px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;opacity:.92;">MAR · Poliutech</div>
              <div style="font-size:24px;font-weight:900;margin-top:6px;">{title}</div>
              <div style="font-size:14px;opacity:.95;margin-top:7px;">Respuesta registrada para {folio}</div>
            </div>
            <div style="padding:28px;">
              <div style="display:inline-block;background:{bg_soft};border:1px solid {accent};border-radius:999px;padding:9px 16px;color:{accent};font-weight:900;font-size:13px;letter-spacing:.5px;text-transform:uppercase;">
                {escape(normalized)}
              </div>
              <p style="margin:20px 0 22px 0;font-size:15px;color:#475569;">Se registro una respuesta de revision para esta cotizacion.</p>
              <div style="border:1px solid #dbe4ef;border-radius:10px;overflow:hidden;">
                <div style="background:#f8fafc;padding:15px 18px;border-bottom:1px solid #dbe4ef;">
                  <div style="font-size:12px;text-transform:uppercase;letter-spacing:.7px;color:#64748b;font-weight:800;">Folio</div>
                  <div style="font-size:21px;font-weight:900;color:{accent};margin-top:2px;">{folio}</div>
                </div>
                <table style="border-collapse:collapse;width:100%;background:#ffffff;">
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;width:34%;color:#64748b;font-weight:800;">Cliente</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;font-weight:700;">{cliente}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Empresa</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;">{empresa}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Proyecto</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;">{proyecto}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:800;">Responsable</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;">{responsable}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;color:#64748b;font-weight:800;">Total</td>
                    <td style="padding:13px 16px;color:{accent};font-size:20px;font-weight:900;">{total}</td>
                  </tr>
                </table>
              </div>
              {motivo_html}
              <div style="margin-top:22px;padding-top:16px;border-top:1px solid #e5e7eb;color:#64748b;font-size:12px;">
                Este mensaje fue generado automaticamente por MAR. El seguimiento de la cotizacion ya fue actualizado.
              </div>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _send_quote_review_response_email(c: Cotizacion, selected_status: str, reason: str = "") -> None:
    recipients = _unique_emails(
        _quote_responsible_email(c),
        _parse_email_list(COTIZACION_RESPONSE_EMAIL),
        _parse_email_list(COTIZACION_APPROVALS_EMAIL),
        _parse_email_list(COTIZACION_REVIEW_RESULT_AAZCONA_EMAIL),
    )
    if not recipients:
        raise ValueError("No hay correo configurado para respuesta de cotizaciones.")
    motivo_line = f"\nMotivo de rechazo: {reason.strip()}" if reason.strip() else ""
    msg = EmailMessage()
    msg["Subject"] = f"Respuesta cotizacion {c.folio or c.id}: {selected_status}"
    msg["From"] = f"COTIZACIONES POLIUTECH <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Se registro una respuesta para la cotizacion {c.folio or c.id}.\n"
        f"Estatus seleccionado: {selected_status}\n"
        f"Cliente: {c.cliente.nombre_cliente if c.cliente else 'Sin cliente'}\n"
        f"Proyecto: {c.proyecto or 'Sin proyecto'}\n"
        f"Total: {money(c.total)} {c.moneda or 'MXN'}"
        f"{motivo_line}\n"
    )
    msg.add_alternative(_quote_review_response_mail_html(c, selected_status, reason), subtype="html")
    _send_smtp_message(msg, to_addrs=recipients)


def _send_quote_review_email_safely(c: Cotizacion) -> None:
    try:
        _send_quote_review_email(c)
    except Exception as exc:
        try:
            logger.exception("No se pudo enviar correo de revision de cotizacion %s", c.folio or c.id)
        except Exception:
            pass
        print(f"[Cotizaciones] Error enviando revision {c.folio or c.id}: {exc}", file=sys.stderr)
        flash(f"La cotización se guardó, pero no se pudo enviar el correo de revisión: {exc}", "warning")


def _apply_quote_review_decision(
    c: Cotizacion,
    selected_status: str,
    reason: str = "",
    actor: Optional[Usuario] = None,
    author_label: str = "Revision por correo",
) -> CotizacionSeguimiento:
    selected_status = (selected_status or "").strip().upper()
    if selected_status == "APROBADO":
        selected_status = "APROBADA"
    elif selected_status == "RECHAZADO":
        selected_status = "RECHAZADA"
    elif selected_status == "EN REVISION":
        selected_status = "EN REVISIÓN"
    if selected_status not in set(VALID_ESTATUS_APROBACION):
        abort(400)
    if selected_status == "RECHAZADA" and not reason.strip():
        abort(400)

    previous_status = c.estatus_aprobacion
    c.estatus_aprobacion = selected_status
    comentario = f"Revision de cotizacion: {selected_status}."
    if reason.strip():
        comentario += f"\nMotivo de rechazo: {reason.strip()}"
    seg = CotizacionSeguimiento(
        cotizacion_id=c.id,
        usuario_id=getattr(actor, "id", None),
        autor=author_label or "Revision por correo",
        comentario=comentario,
        fecha_seguimiento=now_cdmx_naive(),
        actualizado_en=now_cdmx_naive(),
    )
    db.session.add(seg)
    db.session.commit()
    _send_quote_review_response_email(c, selected_status, reason)
    try:
        _send_quote_review_result_push(c, selected_status, reason)
    except Exception as exc:
        logger.warning("Push de respuesta de revisión falló: %s", exc)
    return seg


@app.route("/cotizaciones/revision/<int:cot_id>/<action>", methods=["GET", "POST"])
def cotizacion_revision_decidir(cot_id: int, action: str):
    action = (action or "").strip().lower()
    if action not in {"approve", "reject", "review"}:
        abort(404)
    c = _quote_review_load_from_token(cot_id, request.args.get("token"), action)
    token = request.args.get("token") or ""

    status_by_action = {
        "approve": "APROBADA",
        "review": "EN REVISIÓN",
        "reject": "RECHAZADA",
    }
    selected_status = status_by_action[action]

    if action == "reject":
        if request.method == "POST":
            reason = (request.form.get("motivo") or "").strip()
            if not reason:
                return render_template_string(
                    _quote_reject_form_html(c, token, "Captura el motivo del rechazo."),
                    title=f"Rechazar {c.folio}",
                ), 400
            _apply_quote_review_decision(c, selected_status, reason)
            return redirect(url_for("view_cotizacion", cot_id=c.id, quote_review_done="1"))

        return render_template_string(_quote_reject_form_html(c, token), title=f"Rechazar {c.folio}")

    _apply_quote_review_decision(c, selected_status)
    return redirect(url_for("view_cotizacion", cot_id=c.id, quote_review_done="1"))


def _quote_reject_form_html(c: Cotizacion, token: str, error: str = "") -> str:
    error_html = f'<div class="alert alert-danger">{escape(error)}</div>' if error else ""
    action_url = url_for("cotizacion_revision_decidir", cot_id=c.id, action="reject", token=token)
    return f"""
    <!doctype html>
    <html lang="es">
      <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <title>Rechazar {escape(c.folio or str(c.id))}</title>
        <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css" rel="stylesheet">
        <script src="https://cdn.jsdelivr.net/npm/sweetalert2@11"></script>
      </head>
      <body style="background:#f1f3f5;">
        <main class="container py-5" style="max-width:760px;">
          <div class="card shadow-sm" style="border:2px solid #d9dee5;border-radius:8px;overflow:hidden;">
            <div class="card-header bg-danger text-white">
              <h1 class="h5 mb-0">Rechazar cotización {escape(c.folio or str(c.id))}</h1>
            </div>
            <div class="card-body">
              {error_html}
              <p class="text-muted">Escribe el motivo del rechazo. Se guardará en el seguimiento de la cotización y se notificará por correo.</p>
              <form id="quote-reject-form" method="post" action="{action_url}">
                <label for="motivo" class="form-label fw-bold">Motivo de rechazo</label>
                <textarea id="motivo" name="motivo" class="form-control" rows="5" style="border:2px solid #b8c0cc;box-shadow:inset 0 1px 2px rgba(0,0,0,.04);" required></textarea>
                <div class="d-flex justify-content-end mt-3">
                  <button type="submit" class="btn btn-danger">Guardar rechazo</button>
                </div>
              </form>
            </div>
          </div>
        </main>
        <script>
          const rejectForm = document.getElementById("quote-reject-form");
          if (rejectForm) {{
            rejectForm.addEventListener("submit", () => {{
              const btn = rejectForm.querySelector('button[type="submit"]');
              if (btn) btn.disabled = true;
              Swal.fire({{
                title: "Enviando motivo...",
                text: "Se está guardando el rechazo y notificando por correo.",
                allowOutsideClick: false,
                allowEscapeKey: false,
                showConfirmButton: false,
                didOpen: () => Swal.showLoading(),
              }});
            }});
          }}
        </script>
      </body>
    </html>
    """.strip()


def _quote_decision_result_html(c: Cotizacion, selected_status: str, reason: str = "") -> str:
    reason_html = f"<p><b>Motivo:</b> {escape(reason)}</p>" if reason else ""
    return f"""
    <!doctype html>
    <html lang="es">
      <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <title>{escape(c.folio or str(c.id))}</title>
        <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css" rel="stylesheet">
      </head>
      <body class="bg-light">
        <main class="container py-5" style="max-width:760px;">
          <div class="card shadow-sm border-0">
            <div class="card-header bg-primary text-white">
              <h1 class="h5 mb-0">Respuesta registrada</h1>
            </div>
            <div class="card-body">
              <p class="mb-2">La cotización <b>{escape(c.folio or str(c.id))}</b> quedó con estatus <b>{escape(selected_status)}</b>.</p>
              {reason_html}
              <p class="text-muted mb-0">El seguimiento fue actualizado y se envió la respuesta por correo.</p>
            </div>
          </div>
        </main>
      </body>
    </html>
    """.strip()


@app.route("/api/cotizaciones/<int:cot_id>/send-email", methods=["POST"])
@login_required
def api_send_cotizacion_email(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    require_owner_or_admin(c)

    data = request.get_json(silent=True) or {}
    recipient = (data.get("to") or "").strip()
    if not recipient and c.cliente:
        recipient = (c.cliente.correo or "").strip()
    cc_raw = data.get("cc")
    bcc_raw = data.get("bcc")

    if not recipient:
        return jsonify({"ok": False, "error": "La cotización no tiene un correo destino."}), 400

    try:
        recipients = _parse_email_list(recipient)
        if not recipients:
            return jsonify({"ok": False, "error": "La cotización no tiene un correo destino."}), 400
        cc = _parse_email_list(cc_raw)
        bcc = _parse_email_list(bcc_raw)
        _send_cotizacion_email(c, recipients, cc=cc, bcc=bcc)
        _ensure_initial_cotizacion_version(c)
        latest_version = CotizacionVersion.query.filter_by(cotizacion_id=c.id).order_by(CotizacionVersion.numero_version.desc()).first()
        latest_version.es_version_enviada = True
        latest_version.enviada_en = now_cdmx_naive()
        db.session.commit()
        to_display = ", ".join(recipients)
        return jsonify({
            "ok": True,
            "folio": c.folio,
            "to": to_display,
            "cc": cc,
            "bcc_count": len(bcc),
            "message": f"Cotización {c.folio} enviada a {to_display}."
        })
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    except Exception as e:
        print(f"[MAIL] Error enviando cotización {c.folio} a {recipient}: {e}", file=sys.stderr)
        return jsonify({"ok": False, "error": f"No se pudo enviar el correo: {e}"}), 500

# ---------------------------------------------------------

@app.route("/cotizaciones/export/dashboard.xlsx")
@login_required
def export_dashboard_cotizaciones_xlsx():
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")

    folio = (request.args.get("folio") or "").strip()
    desde = (request.args.get("desde") or "").strip()
    hasta = (request.args.get("hasta") or "").strip()
    estatus = (request.args.get("estatus") or "").strip()
    cliente = (request.args.get("cliente") or "").strip()
    proyecto = (request.args.get("proyecto") or "").strip()
    especialidad = (request.args.get("especialidad") or "").strip()
    especialidad_descripcion = (request.args.get("especialidad_descripcion") or "").strip()
    responsable = (request.args.get("responsable") or "").strip()
    monto_mayor = (request.args.get("monto_mayor") or "").strip()
    monto_menor = (request.args.get("monto_menor") or "").strip()
    region = normalize_region(request.args.get("region"))
    vista = (request.args.get("vista") or "todos").strip().lower()

    try:
        cotizaciones = (_build_dashboard_cotizaciones_query(
            folio=folio,
            desde=desde,
            hasta=hasta,
            estatus=estatus,
            cliente=cliente,
            proyecto=proyecto,
            especialidad=especialidad,
            especialidad_descripcion=especialidad_descripcion,
            responsable=responsable,
            monto_mayor=monto_mayor,
            monto_menor=monto_menor,
            region=region,
            vista=vista,
        ).order_by(Cotizacion.fecha.desc()).all())
    except ValueError as exc:
        abort(400, description=str(exc))

    wb = Workbook()
    ws = wb.active
    ws.title = "Cotizaciones"

    bold = Font(bold=True)
    center = Alignment(horizontal="center", vertical="center", wrap_text=True)
    left = Alignment(horizontal="left", vertical="top", wrap_text=True)
    header_fill = PatternFill("solid", fgColor=MAR_BLUE_XLSX)
    white = Font(color="FFFFFF", bold=True)
    thin = Side(style="thin", color="DDDDDD")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    ws.merge_cells("A1:P1")
    ws["A1"] = "REPORTE DE COTIZACIONES"
    ws["A1"].font = Font(bold=True, size=14)
    ws["A1"].alignment = center

    filtros_texto = []
    if folio:
        filtros_texto.append(f"Folio: {folio}")
    if desde:
        filtros_texto.append(f"Desde: {desde}")
    if hasta:
        filtros_texto.append(f"Hasta: {hasta}")
    if estatus:
        filtros_texto.append(f"Estatus: {estatus}")
    if cliente:
        filtros_texto.append(f"Cliente/Empresa: {cliente}")
    if proyecto:
        filtros_texto.append(f"Proyecto: {proyecto}")
    if especialidad:
        filtros_texto.append(f"Especialidad: {especialidad}")
    if especialidad_descripcion:
        filtros_texto.append(f"Descripción: {especialidad_descripcion}")
    if responsable:
        filtros_texto.append(f"Usuario: {responsable}")
    if monto_mayor:
        filtros_texto.append(f"Monto > ${monto_mayor}")
    if monto_menor:
        filtros_texto.append(f"Monto < ${monto_menor}")
    if region:
        filtros_texto.append(f"Región: {region}")
    if not filtros_texto:
        filtros_texto.append("Sin filtros")

    ws.merge_cells("A2:P2")
    ws["A2"] = " | ".join(filtros_texto)
    ws["A2"].alignment = left

    headers = ["Folio", "Región", "Fecha", "Cliente", "Empresa", "Proyecto", "Telefono", "Responsable", "Especialidad", "Descripción", "Aprobacion", "Seguimiento", "Subtotal", "IVA %", "IVA $", "Total"]
    ws.append([])
    ws.append(headers)

    header_row = ws.max_row
    for col in range(1, len(headers) + 1):
        cell = ws.cell(row=header_row, column=col)
        cell.fill = header_fill
        cell.font = white
        cell.alignment = center
        cell.border = border

    for c in cotizaciones:
        ws.append([
            c.folio or "",
            c.region or "MÉXICO",
            c.fecha.strftime("%Y-%m-%d %H:%M") if c.fecha else "",
            c.cliente.nombre_cliente if c.cliente else "",
            c.cliente.empresa if c.cliente else "",
            c.proyecto or "",
            c.cliente.telefono if c.cliente and c.cliente.telefono else "",
            c.responsable or "",
            c.especialidad or "",
            c.especialidad_descripcion or "",
            c.estatus_aprobacion or "EN REVISIÓN",
            c.estatus or "",
            float(c.subtotal or 0),
            float(c.iva_porc or 0),
            float(c.iva_monto or 0),
            float(c.total or 0),
        ])
        row = ws.max_row
        for col in range(1, len(headers) + 1):
            ws.cell(row=row, column=col).border = border
        for col in (13, 15, 16):
            ws.cell(row=row, column=col).number_format = '"$"#,##0.00'
        ws.cell(row=row, column=14).number_format = '0.00'
        ws.cell(row=row, column=1).alignment = left
        ws.cell(row=row, column=2).alignment = center
        ws.cell(row=row, column=3).alignment = left
        ws.cell(row=row, column=4).alignment = left
        ws.cell(row=row, column=5).alignment = left
        ws.cell(row=row, column=6).alignment = left

    total_row = ws.max_row + 2
    ws.cell(row=total_row, column=15, value="Total exportado:").font = bold
    ws.cell(row=total_row, column=16, value=f"=SUM(P{header_row + 1}:P{ws.max_row})")
    ws.cell(row=total_row, column=16).font = bold
    ws.cell(row=total_row, column=16).number_format = '"$"#,##0.00'

    ws.auto_filter.ref = f"A{header_row}:P{max(header_row, ws.max_row)}"
    ws.freeze_panes = f"A{header_row + 1}"
    ws.column_dimensions["A"].width = 18
    ws.column_dimensions["B"].width = 18
    ws.column_dimensions["C"].width = 28
    ws.column_dimensions["D"].width = 28
    ws.column_dimensions["E"].width = 18
    ws.column_dimensions["F"].width = 28
    ws.column_dimensions["G"].width = 18
    ws.column_dimensions["H"].width = 18
    ws.column_dimensions["I"].width = 32
    ws.column_dimensions["J"].width = 14
    ws.column_dimensions["K"].width = 10
    ws.column_dimensions["L"].width = 14
    ws.column_dimensions["M"].width = 14
    ws.column_dimensions["N"].width = 14
    ws.column_dimensions["O"].width = 14
    ws.column_dimensions["P"].width = 14

    # Las graficas se construyen con la misma lista ya filtrada que alimenta
    # la tabla. De esta forma el archivo siempre representa exactamente lo que
    # el usuario estaba viendo al momento de exportar.
    monthly = {}
    status_counts = {status: 0 for status in VALID_ESTATUS}
    for cot in cotizaciones:
        if cot.fecha:
            month_key = cot.fecha.strftime("%Y-%m")
            month_values = monthly.setdefault(month_key, {"count": 0, "total": 0.0})
            month_values["count"] += 1
            month_values["total"] += float(cot.total or 0)

        status_key = (cot.estatus or "").strip().upper()
        if status_key in status_counts:
            status_counts[status_key] += 1

    charts_ws = wb.create_sheet("Graficas")
    charts_ws.sheet_view.showGridLines = False
    charts_ws.merge_cells("A1:N1")
    charts_ws["A1"] = "GRAFICAS DE COTIZACIONES"
    charts_ws["A1"].font = Font(bold=True, size=16, color="FFFFFF")
    charts_ws["A1"].fill = header_fill
    charts_ws["A1"].alignment = center
    charts_ws.merge_cells("A2:N2")
    charts_ws["A2"] = " | ".join(filtros_texto)
    charts_ws["A2"].alignment = left

    charts_ws["A4"] = "Indicador"
    charts_ws["B4"] = "Valor"
    charts_ws["A5"] = "Cotizaciones"
    charts_ws["B5"] = len(cotizaciones)
    charts_ws["A6"] = "Importe total"
    charts_ws["B6"] = sum(float(cot.total or 0) for cot in cotizaciones)
    charts_ws["B6"].number_format = '"$"#,##0.00'
    for row in charts_ws.iter_rows(min_row=4, max_row=6, min_col=1, max_col=2):
        for cell in row:
            cell.border = border
    for cell in charts_ws[4]:
        if cell.column <= 2:
            cell.fill = header_fill
            cell.font = white
            cell.alignment = center

    monthly_header_row = 9
    charts_ws.cell(monthly_header_row, 1, "Mes")
    charts_ws.cell(monthly_header_row, 2, "Cotizaciones")
    charts_ws.cell(monthly_header_row, 3, "Importe")
    for col in range(1, 4):
        cell = charts_ws.cell(monthly_header_row, col)
        cell.fill = header_fill
        cell.font = white
        cell.alignment = center
        cell.border = border

    for month_key in sorted(monthly):
        values = monthly[month_key]
        charts_ws.append([month_key, values["count"], values["total"]])
        charts_ws.cell(charts_ws.max_row, 3).number_format = '"$"#,##0.00'

    monthly_last_row = charts_ws.max_row
    if monthly_last_row > monthly_header_row:
        amount_chart = BarChart()
        amount_chart.type = "col"
        amount_chart.style = 10
        amount_chart.title = "Importe y cotizaciones por mes"
        amount_chart.y_axis.title = "Importe"
        amount_chart.x_axis.title = "Mes"
        amount_chart.height = 9
        amount_chart.width = 18
        amount_chart.add_data(
            Reference(charts_ws, min_col=3, min_row=monthly_header_row, max_row=monthly_last_row),
            titles_from_data=True,
        )
        amount_chart.set_categories(
            Reference(charts_ws, min_col=1, min_row=monthly_header_row + 1, max_row=monthly_last_row)
        )

        count_chart = LineChart()
        count_chart.add_data(
            Reference(charts_ws, min_col=2, min_row=monthly_header_row, max_row=monthly_last_row),
            titles_from_data=True,
        )
        count_chart.y_axis.title = "Cotizaciones"
        count_chart.y_axis.axId = 200
        count_chart.y_axis.crosses = "max"
        count_chart.graphicalProperties = None
        amount_chart += count_chart
        charts_ws.add_chart(amount_chart, "E4")

    status_header_row = max(monthly_last_row + 3, 18)
    charts_ws.cell(status_header_row, 1, "Estatus")
    charts_ws.cell(status_header_row, 2, "Cotizaciones")
    for col in range(1, 3):
        cell = charts_ws.cell(status_header_row, col)
        cell.fill = header_fill
        cell.font = white
        cell.alignment = center
        cell.border = border
    for status, count in status_counts.items():
        charts_ws.append([status, count])

    status_last_row = charts_ws.max_row
    if sum(status_counts.values()) > 0:
        status_chart = PieChart()
        status_chart.title = "Distribucion por estatus"
        status_chart.height = 9
        status_chart.width = 15
        status_chart.add_data(
            Reference(charts_ws, min_col=2, min_row=status_header_row, max_row=status_last_row),
            titles_from_data=True,
        )
        status_chart.set_categories(
            Reference(charts_ws, min_col=1, min_row=status_header_row + 1, max_row=status_last_row)
        )
        status_chart.dataLabels = DataLabelList()
        status_chart.dataLabels.showPercent = True
        status_chart.dataLabels.showLeaderLines = True
        charts_ws.add_chart(status_chart, f"E{status_header_row}")

    charts_ws.column_dimensions["A"].width = 24
    charts_ws.column_dimensions["B"].width = 16
    charts_ws.column_dimensions["C"].width = 18
    charts_ws.freeze_panes = "A4"

    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    return Response(
        bio.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="cotizaciones_dashboard_{stamp}.xlsx"'}
    )


@app.route("/cotizaciones/export/seguimientos.pdf")
@login_required
def export_dashboard_followups_pdf():
    folio = (request.args.get("folio") or "").strip()
    desde = (request.args.get("desde") or "").strip()
    hasta = (request.args.get("hasta") or "").strip()
    estatus = (request.args.get("estatus") or "").strip()
    cliente = (request.args.get("cliente") or "").strip()
    proyecto = (request.args.get("proyecto") or "").strip()
    especialidad = (request.args.get("especialidad") or "").strip()
    especialidad_descripcion = (request.args.get("especialidad_descripcion") or "").strip()
    responsable = (request.args.get("responsable") or "").strip()
    monto_mayor = (request.args.get("monto_mayor") or "").strip()
    monto_menor = (request.args.get("monto_menor") or "").strip()
    region = normalize_region(request.args.get("region"))
    vista = (request.args.get("vista") or "todos").strip().lower()

    try:
        cotizaciones = (
            _build_dashboard_cotizaciones_query(
                folio=folio,
                desde=desde,
                hasta=hasta,
                estatus=estatus,
                cliente=cliente,
                proyecto=proyecto,
                especialidad=especialidad,
                especialidad_descripcion=especialidad_descripcion,
                responsable=responsable,
                monto_mayor=monto_mayor,
                monto_menor=monto_menor,
                region=region,
                vista=vista,
            )
            .order_by(Cotizacion.fecha.desc())
            .all()
        )
    except ValueError as exc:
        abort(400, description=str(exc))

    total_con_seguimiento = sum(1 for cot in cotizaciones if cot.seguimientos)
    total_sin_seguimiento = max(0, len(cotizaciones) - total_con_seguimiento)
    total_importe = sum(float(c.total or 0) for c in cotizaciones)
    estatus_counts = {status: 0 for status in VALID_ESTATUS}
    for cot in cotizaciones:
        status = (cot.estatus or "").strip().upper()
        if status in estatus_counts:
            estatus_counts[status] += 1

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=A4,
        leftMargin=12 * mm,
        rightMargin=12 * mm,
        topMargin=22 * mm,
        bottomMargin=16 * mm,
    )
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="FollowupHeading", fontName="Helvetica-Bold", fontSize=11, leading=14, textColor=colors.HexColor(MAR_BLUE), spaceAfter=4))
    styles.add(ParagraphStyle(name="FollowupBody", fontName="Helvetica", fontSize=9, leading=12, textColor=colors.HexColor("#222222"), spaceAfter=2))
    styles.add(ParagraphStyle(name="FollowupMeta", fontName="Helvetica", fontSize=8.3, leading=10.5, textColor=colors.HexColor("#5f6b7a"), spaceAfter=2))
    styles.add(ParagraphStyle(name="FollowupComment", fontName="Helvetica", fontSize=9, leading=12, textColor=colors.HexColor("#222222"), spaceAfter=4))

    elems = []

    def _header_footer(canv, doc_):
        canv.saveState()
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.rect(0, A4[1] - 34, A4[0], 34, stroke=0, fill=1)

        logo_path = os.path.join(app.static_folder or "static", "logo.png")
        if os.path.exists(logo_path):
            try:
                img = ImageReader(logo_path)
                iw, ih = img.getSize()
                max_w = 18 * mm
                scale = max_w / iw
                canv.drawImage(img, 12, A4[1] - (ih * scale) - 8, width=max_w, height=ih * scale, mask="auto")
            except Exception:
                pass

        canv.setFont("Helvetica-Bold", 13)
        canv.setFillColor(colors.white)
        canv.drawRightString(A4[0] - 12, A4[1] - 14, "BITACORA DE SEGUIMIENTO")
        canv.setFont("Helvetica", 8.5)
        canv.drawRightString(A4[0] - 12, A4[1] - 25, "Comentarios de cotizaciones")

        canv.setFont("Helvetica", 8)
        canv.setFillColor(colors.HexColor("#555555"))
        canv.drawString(12 * mm, 8 * mm, f"Generado: {now_cdmx_naive().strftime('%d/%m/%Y %H:%M')}")
        canv.drawRightString(A4[0] - 12 * mm, 8 * mm, f"Pagina {doc_.page}")
        canv.restoreState()

    filtros_texto = []
    if folio:
        filtros_texto.append(f"Folio: {folio}")
    if desde:
        filtros_texto.append(f"Desde: {desde}")
    if hasta:
        filtros_texto.append(f"Hasta: {hasta}")
    if estatus:
        filtros_texto.append(f"Estatus: {estatus}")
    if cliente:
        filtros_texto.append(f"Cliente/Empresa: {cliente}")
    if proyecto:
        filtros_texto.append(f"Proyecto: {proyecto}")
    if especialidad:
        filtros_texto.append(f"Especialidad: {especialidad}")
    if monto_mayor:
        filtros_texto.append(f"Monto > ${monto_mayor}")
    if monto_menor:
        filtros_texto.append(f"Monto < ${monto_menor}")
    if region:
        filtros_texto.append(f"Región: {region}")
    if not filtros_texto:
        filtros_texto.append("Sin filtros")

    resumen_data = [
        [Paragraph(f"<b>Total cotizaciones:</b> {len(cotizaciones)}", styles["FollowupBody"]),
         Paragraph(f"<b>Con seguimiento:</b> {total_con_seguimiento}", styles["FollowupBody"])],
        [Paragraph(f"<b>Sin seguimiento:</b> {total_sin_seguimiento}", styles["FollowupBody"]),
         Paragraph(f"<b>Importe total:</b> {money(total_importe)}", styles["FollowupBody"])],
        [Paragraph(f"<b>Filtros:</b> {' | '.join(filtros_texto)}", styles["FollowupMeta"]),
         Paragraph(f"<b>Estatus:</b> {' | '.join(f'{k}: {v}' for k, v in estatus_counts.items())}", styles["FollowupMeta"])],
    ]
    resumen_tbl = Table(resumen_data, colWidths=[90 * mm, 90 * mm], hAlign="LEFT")
    resumen_tbl.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 1), colors.HexColor("#f3f7fb")),
        ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cfd9e5")),
        ("INNERGRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#d9e2ec")),
        ("LEFTPADDING", (0, 0), (-1, -1), 8),
        ("RIGHTPADDING", (0, 0), (-1, -1), 8),
        ("TOPPADDING", (0, 0), (-1, -1), 6),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
    ]))
    elems.append(Paragraph("Resumen", styles["FollowupHeading"]))
    elems.append(resumen_tbl)
    elems.append(Spacer(1, 8))

    if not cotizaciones:
        elems.append(Paragraph("No hay cotizaciones para los filtros seleccionados.", styles["FollowupBody"]))
    else:
        for idx, cot in enumerate(cotizaciones, start=1):
            cli = cot.cliente
            cliente_nombre = (cli.nombre_cliente if cli else "") or "Sin cliente"
            empresa_nombre = (cli.empresa if cli else "") or "-"
            fecha_cot = cot.fecha.strftime("%d/%m/%Y %H:%M") if cot.fecha else "-"

            block_items = [
                Paragraph(f"{idx}. {escape(cot.folio or '-')}", styles["FollowupHeading"]),
                Paragraph(
                    f"<b>Cliente:</b> {escape(cliente_nombre)} &nbsp;&nbsp;&nbsp; "
                    f"<b>Empresa:</b> {escape(empresa_nombre)} &nbsp;&nbsp;&nbsp; "
                    f"<b>Región:</b> {escape(cot.region or 'MÉXICO')} &nbsp;&nbsp;&nbsp; "
                    f"<b>Estatus:</b> {escape(cot.estatus or '-')}",
                    styles["FollowupBody"],
                ),
                Paragraph(
                    f"<b>Responsable:</b> {escape(cot.responsable or '-')} &nbsp;&nbsp;&nbsp; "
                    f"<b>Fecha:</b> {fecha_cot} &nbsp;&nbsp;&nbsp; "
                    f"<b>Total:</b> {money(cot.total)}",
                    styles["FollowupBody"],
                ),
                Spacer(1, 2),
            ]

            seguimientos = sorted(list(cot.seguimientos), key=lambda seg: seg.fecha_seguimiento or datetime.min)
            if seguimientos:
                for seg in seguimientos:
                    fecha_seg = seg.fecha_seguimiento.strftime("%d/%m/%Y %H:%M") if seg.fecha_seguimiento else "-"
                    editado = ""
                    if seg.actualizado_en and seg.fecha_seguimiento and seg.actualizado_en != seg.fecha_seguimiento:
                        editado = f" · Editado {seg.actualizado_en.strftime('%d/%m/%Y %H:%M')}"
                    block_items.append(Paragraph(f"<b>{fecha_seg}</b> · {escape(seg.autor or 'Sistema')}{editado}", styles["FollowupMeta"]))
                    comentario_html = escape(seg.comentario or "").replace("\n", "<br/>")
                    block_items.append(Paragraph(comentario_html, styles["FollowupComment"]))
            else:
                block_items.append(Paragraph("Sin seguimiento registrado.", styles["FollowupMeta"]))

            bloque = Table([[item] for item in block_items], colWidths=[180 * mm], hAlign="LEFT")
            bloque.setStyle(TableStyle([
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#edf4fb")),
                ("BOX", (0, 0), (-1, -1), 0.6, colors.HexColor("#c7d6e6")),
                ("LEFTPADDING", (0, 0), (-1, -1), 8),
                ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                ("TOPPADDING", (0, 0), (-1, -1), 5),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ]))
            elems.append(KeepTogether([bloque, Spacer(1, 6)]))

    doc.build(elems, onFirstPage=_header_footer, onLaterPages=_header_footer)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    return Response(
        buf.getvalue(),
        mimetype="application/pdf",
        headers={"Content-Disposition": f'attachment; filename="seguimientos_cotizaciones_{stamp}.pdf"'}
    )


@app.route("/api/dashboard/filter-summary")
@login_required
def api_dashboard_filter_summary():
    folio = (request.args.get("folio") or "").strip()
    desde = (request.args.get("desde") or "").strip()
    hasta = (request.args.get("hasta") or "").strip()
    estatus = (request.args.get("estatus") or "").strip()
    cliente = (request.args.get("cliente") or "").strip()
    proyecto = (request.args.get("proyecto") or "").strip()
    especialidad = (request.args.get("especialidad") or "").strip()
    especialidad_descripcion = (request.args.get("especialidad_descripcion") or "").strip()
    responsable = (request.args.get("responsable") or "").strip()
    asignado_a = (request.args.get("asignado_a") or "").strip()
    monto_mayor = (request.args.get("monto_mayor") or "").strip()
    monto_menor = (request.args.get("monto_menor") or "").strip()
    vista = (request.args.get("vista") or "todos").strip().lower()
    bandeja = (request.args.get("bandeja") or "").strip().lower()

    try:
        summary = _build_dashboard_summary(
            bandeja=bandeja,
            vista=vista,
            folio=folio,
            desde=desde,
            hasta=hasta,
            estatus=estatus,
            cliente=cliente,
            proyecto=proyecto,
            especialidad=especialidad,
            especialidad_descripcion=especialidad_descripcion,
            responsable=responsable,
            asignado_a=asignado_a,
            monto_mayor=monto_mayor,
            monto_menor=monto_menor,
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    # Los campos de primer nivel conservan compatibilidad con consumidores
    # anteriores; ahora siempre representan el total general, sin región.
    return jsonify({
        **summary["general"],
        "general": summary["general"],
        "regions": summary["regions"],
        "exchange_rate": summary["exchange_rate"],
    })

# PDF - Diseño corporativo
# - Quitar RFC
# - "Condiciones comerciales"
# - RESPONSABLE: poner valor debajo del label (rellena el “espacio en blanco”)
# ---------------------------------------------------------
def draw_watermark(canvas, app):
    try:
        import os
        watermark_path = os.path.join(app.static_folder, "watermark.png")
        if os.path.exists(watermark_path):
            canvas.saveState()
            canvas.setFillAlpha(0.08)
            img = ImageReader(watermark_path)
            page_width, page_height = canvas._pagesize
            width = 300
            height = 300
            x = (page_width - width) / 2
            y = (page_height / 2) - 150
            canvas.drawImage(img, x, y, width=width, height=height, mask='auto')
            canvas.restoreState()
    except Exception:
        pass


def _build_cotizacion_pdf_response(c: Cotizacion):
    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf, pagesize=A4,
        leftMargin=10*mm, rightMargin=10*mm,
        topMargin=24*mm, bottomMargin=38*mm
    )
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="Encabezado", fontName="Helvetica", fontSize=9, leading=12, spaceAfter=4, splitLongWords=False))
    styles.add(ParagraphStyle(name="EncabezadoCorreo", parent=styles["Encabezado"], splitLongWords=True, wordWrap="CJK"))
    styles.add(ParagraphStyle(name="NormalCell", fontName="Helvetica", fontSize=8, leading=10, splitLongWords=False))
    styles.add(ParagraphStyle(name="NormalRight", fontName="Helvetica", fontSize=8, leading=10, alignment=2, splitLongWords=False))
    styles.add(ParagraphStyle(name="NormalCenter", fontName="Helvetica", fontSize=8, leading=10, alignment=1, splitLongWords=False))
    styles.add(ParagraphStyle(
        name="UnitCell",
        fontName="Helvetica",
        fontSize=6.5,
        leading=7,
        alignment=1,
        splitLongWords=False,
    ))

    elems = []

    def encabezado(canv, doc_):
        canv.saveState()
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.rect(0, A4[1]-40, A4[0], 40, stroke=0, fill=1)

        logo_path = os.path.join(app.static_folder or "static", "logo.png")
        if os.path.exists(logo_path):
            try:
                img = ImageReader(logo_path)
                iw, ih = img.getSize()
                max_w = 22.5 * mm
                scale = max_w / iw
                w = max_w
                h = ih * scale
                x_logo = 12
                y_logo = A4[1] - h - 8
                canv.drawImage(img, x_logo, y_logo, width=w, height=h, mask="auto")
            except Exception:
                pass

        canv.setFont("Helvetica-Bold", 14)
        canv.setFillColor(colors.white)
        canv.drawRightString(A4[0]-12, A4[1]-18, "COTIZACIÓN POLIUTECH")
        canv.setFont("Helvetica", 10)
        canv.drawRightString(A4[0]-12, A4[1]-31, "Recubrimientos Especializados")
        canv.restoreState()

    def footer(canv, doc_):
        canv.saveState()
        y_firma = 80
        canv.setFont("Helvetica", 9)
        canv.setFillColor(colors.black)
        canv.drawCentredString(A4[0]/2, y_firma + 18, "Atte.")
        canv.setFont("Helvetica-Bold", 9)
        canv.drawCentredString(A4[0]/2, y_firma + 6, "Ing. César Antonio Garza Guerrero")
        canv.setFont("Helvetica", 9)
        canv.drawCentredString(A4[0]/2, y_firma - 6, "DIRECTOR GENERAL")

        division_path = os.path.join(app.static_folder or "static", "division.png")
        if os.path.exists(division_path):
            try:
                canv.drawImage(division_path, (A4[0]-155*mm)/2, 45, width=155*mm, height=3*mm, mask="auto")
            except Exception:
                pass

        canv.setFont("Helvetica-Bold", 9)
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.drawCentredString(A4[0]/2, 35, "POLIUTECH – Recubrimientos Especializados")

        canv.setFont("Helvetica", 8)
        canv.setFillColor(colors.HexColor("#333333"))
        line1 = "Campos Elíseos 223 Oficina 602 · Col. Polanco V Sección · Miguel Hidalgo, CDMX 11560"
        line2 = "Tel: 55 5938 6530 / 55 5938 0536 · info@poliutech.com · www.poliutech.com"
        canv.drawCentredString(A4[0]/2, 25, line1)
        canv.drawCentredString(A4[0]/2, 15, line2)

        try:
            canv.setTitle(c.folio or "Cotizacion")
        except Exception:
            pass

        canv.restoreState()

    # === DATOS PRINCIPALES ===
    cli = c.cliente
    cliente_nombre = cli.nombre_cliente if cli else ""
    cliente_empresa = cli.empresa if cli else ""
    cliente_correo = cli.correo if cli else ""
    cliente_telefono = cli.telefono if cli else ""
    ciudad_trabajo = (getattr(c, "ciudad_trabajo", "") or "").strip()
    region = normalize_region(getattr(c, "region", None))
    moneda = normalize_moneda(getattr(c, "moneda", None))
    try:
        correo_lineas = _parse_email_list(cliente_correo)
    except ValueError:
        correo_lineas = [part.strip() for part in str(cliente_correo or "").split(",") if part.strip()]
    correo_pdf = "<br/>".join(escape(correo) for correo in correo_lineas) if correo_lineas else ""

    meta_data = [
        [
            Paragraph(f"<b>Folio:</b> {c.folio}", styles["Encabezado"]),
            Paragraph(f"<b>Fecha:</b> {c.fecha.strftime('%d/%m/%Y %H:%M')}", styles["Encabezado"]),
        ],
        [
            Paragraph(f"<b>Responsable:</b> {escape(nombre_visible_usuario(c.responsable))}", styles["Encabezado"]),
            Paragraph(f"<b>Cliente:</b> {cliente_nombre}", styles["Encabezado"]),
        ],
        [
            Paragraph(f"<b>Empresa:</b> {cliente_empresa}", styles["Encabezado"]),
            Paragraph(f"<b>Correo:</b> {correo_pdf}", styles["EncabezadoCorreo"]),
        ],
        [
            Paragraph(f"<b>Teléfono:</b> {cliente_telefono}", styles["Encabezado"]),
            Paragraph(f"<b>Ciudad:</b> {escape(ciudad_trabajo)}", styles["Encabezado"]),
        ],
        [
            Paragraph(f"<b>Moneda:</b> {moneda_label(moneda)}", styles["Encabezado"]),
            Paragraph(f"<b>Región:</b> {escape(region)}", styles["Encabezado"]),
        ],
    ]
    meta_tbl = Table(meta_data, colWidths=[95*mm, 95*mm], hAlign="LEFT")
    meta_tbl.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 10),
        ("TOPPADDING", (0, 0), (-1, -1), 0),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 1),
    ]))
    elems.append(meta_tbl)
    elems.append(Spacer(1, 4))

    # === TABLA DE CONCEPTOS ===
    data = [["Ptda", "Concepto", "Uni.", "Cant.", "Sistema", "Precio Unitario", "Subtotal"]]
    for d in c.detalles:
        data.append([
            Paragraph(_truncate_pdf_text(getattr(d, "capitulo", "") or "-", 28), styles["NormalCenter"]),
            Paragraph((d.nombre_concepto or "-").strip(), styles["NormalCell"]),
            Paragraph(" ".join(str(d.unidad or "-").strip().splitlines()), styles["UnitCell"]),
            Paragraph(f"{(d.cantidad or 0):.2f}", styles["NormalCenter"]),
            Paragraph((d.sistema or "-").strip(), styles["NormalCell"]),
            Paragraph(money_currency(d.precio_unitario, moneda), styles["NormalRight"]),
            Paragraph(money_currency(d.subtotal, moneda), styles["NormalRight"]),
        ])

    tbl = Table(
        data,
        colWidths=[12*mm, 78*mm, 16*mm, 16*mm, 24*mm, 22*mm, 22*mm],
        repeatRows=1,
        hAlign="CENTER",
        # A concept can be taller than the printable frame. ReportLab cannot
        # move such a row to another page, so allow the row itself to split.
        splitByRow=1,
        splitInRow=1,
    )
    tbl.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(MAR_BLUE)),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("ALIGN", (0, 1), (-1, -1), "CENTER"),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("ALIGN", (1, 1), (1, -1), "LEFT"),
        ("ALIGN", (4, 1), (4, -1), "LEFT"),
        ("GRID", (0, 0), (-1, -1), 0.25, colors.grey),
        ("FONTSIZE", (0, 0), (-1, -1), 7.5),
        ("WORDWRAP", (0, 0), (-1, -1), True),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]))

    elems.append(tbl)
    elems.append(Spacer(1, 6))

    # === CANTIDAD EN LETRA ===
    resumen_elems = []
    try:
        cantidad_letra = cantidad_en_letra(float(c.total or 0), moneda).replace("Cantidad en letra: ", "", 1)
        resumen_elems.append(Paragraph(f"<b>Cantidad en letra:</b> {cantidad_letra}", styles["Encabezado"]))
        resumen_elems.append(Spacer(1, 4))
    except Exception as e:
        print(f"[PDF] num2words error: {e}", file=sys.stderr)

    # === TOTALES ===
    # === TOTALES (con descuento si aplica) ===
    subtotal = float(c.subtotal or 0)
    descuento = float(c.descuento_total or 0)
    subtotal_desc = subtotal - descuento
    descuento_porc_pdf = (descuento / subtotal * 100.0) if subtotal > 0 else 0.0

    tot_data = [["Subtotal:", money_currency(subtotal, moneda)]]
    if descuento and descuento > 0.0001:
        tot_data.append([f"Descuento ({descuento_porc_pdf:g}%):", "-" + money_currency(descuento, moneda)])
        tot_data.append(["Subtotal c/ desc.:", money_currency(subtotal_desc, moneda)])
    tot_data.extend([
        [f"IVA ({c.iva_porc:.2f}%):", money_currency(c.iva_monto, moneda)],
        ["Total:", money_currency(c.total, moneda)],
    ])
    t2 = Table(tot_data, colWidths=[45*mm, 35*mm], hAlign="RIGHT")
    t2.setStyle(TableStyle([
        ("FONTNAME", (0, 0), (-1, -1), "Helvetica-Bold"),
        ("ALIGN", (1, 0), (1, -1), "RIGHT"),
        ("BACKGROUND", (0, 0), (-1, -1), colors.whitesmoke),
        ("INNERGRID", (0, 0), (-1, -1), 0.25, colors.lightgrey),
        ("LINEBELOW", (0, -1), (-1, -1), 0.5, colors.black),
    ]))
    resumen_elems.append(t2)
    elems.append(KeepTogether(resumen_elems))
    elems.append(Spacer(1, 6))

    # === CONDICIONES COMERCIALES ===
    condiciones = _condiciones_comerciales_finales(c.notas or "")
    if condiciones:
        elems.append(Paragraph("<b>Condiciones Comerciales:</b>", styles["Encabezado"]))
        nota_style = ParagraphStyle(
            "NotasJustify",
            parent=styles["Normal"],
            alignment=TA_JUSTIFY,
            leading=11,
            fontSize=9,
            leftIndent=8,
        )
        bullets = format_pdf_condition_lines(condiciones)
        elems.append(Paragraph(bullets, nota_style))
        elems.append(Spacer(1, 8))

    doc.build(
        elems,
        onFirstPage=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d)),
        onLaterPages=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d))
    )

    buf.seek(0)
    response = Response(
        buf.getvalue(),
        mimetype="application/pdf",
        headers={'Content-Disposition': f'inline; filename="{c.folio}.pdf"'}
    )
    response.direct_passthrough = False
    return response


@app.route("/cotizaciones/<int:cot_id>/export.pdf")
def export_cotizacion_pdf(cot_id: int):
    c = _cotizacion_activa_or_404(cot_id)
    mobile_user = _mobile_user_from_token()
    if mobile_user:
        if not _mobile_user_can_access_quote(mobile_user, c):
            abort(403)
    elif current_user.is_authenticated:
        require_owner_or_admin(c)
    else:
        return login_manager.unauthorized()
    return _build_cotizacion_pdf_response(c)

@app.route("/cotizaciones/<int:cot_id>/pdf")
@login_required
def export_cotizacion_pdf_alias(cot_id: int):
    return export_cotizacion_pdf(cot_id)

# ---------------------------------------------------------
# PDF por FOLIO (compatibilidad)
# Soporta URLs tipo: /cotizaciones/PTCH-0002/export.pdf
# ---------------------------------------------------------
@app.route("/cotizaciones/<string:folio>/export.pdf")
@login_required
def export_cotizacion_pdf_by_folio(folio: str):
    folio = (folio or "").strip()
    if not folio:
        abort(404)
    query = _cotizaciones_activas_query()
    c = query.filter(Cotizacion.folio == folio).first()
    if not c:
        legacy_match = re.fullmatch(r"PTCH-(?:[A-Z]{3}-)?(\d{4,14})", folio.upper())
        if legacy_match:
            c = query.filter(Cotizacion.folio.like(f"PTCH-___-{legacy_match.group(1)}")).first()
    if not c:
        abort(404)
    require_owner_or_admin(c)
    return export_cotizacion_pdf(c.id)

# ---------------------------------------------------------
# API Dashboard (series / kpis / breakdown) — FILTRADO por responsable
# ---------------------------------------------------------
@app.route("/api/cotizaciones/search")
@login_required
def api_cotizaciones_search():
    q = Cotizacion.query.join(Cliente, isouter=True)
    q = q.filter(Cotizacion.eliminada_en.is_(None))

    if not is_admin():
        q = q.filter(Cotizacion.responsable == responsable_actual())

    estatus = (request.args.get("estatus") or "").strip()
    region = normalize_region(request.args.get("region"))
    fi = (request.args.get("fi") or "").strip()
    ff = (request.args.get("ff") or "").strip()
    mmin = (request.args.get("mmin") or "").strip()
    mmax = (request.args.get("mmax") or "").strip()

    if estatus:
        q = q.filter(Cotizacion.estatus == estatus)
    q = q.filter(_cotizacion_region_predicate(region))
    if fi:
        try: q = q.filter(Cotizacion.fecha >= datetime.fromisoformat(fi))
        except Exception: pass
    if ff:
        try: q = q.filter(Cotizacion.fecha <= datetime.fromisoformat(ff))
        except Exception: pass
    if mmin:
        try: q = q.filter(Cotizacion.total >= float(mmin))
        except Exception: pass
    if mmax:
        try: q = q.filter(Cotizacion.total <= float(mmax))
        except Exception: pass

    q = q.order_by(Cotizacion.fecha.desc()).limit(500)
    data = []
    for c in q.all():
        data.append({
            "id": c.id,
            "folio": c.folio,
            "cliente": c.cliente.nombre_cliente if c.cliente else "",
            "empresa": c.cliente.empresa if c.cliente else "",
            "fecha": c.fecha.strftime("%Y-%m-%d %H:%M"),
            "estatus": c.estatus,
            "estatus_aprobacion": c.estatus_aprobacion or "EN REVISIÓN",
            "region": c.region or "MÉXICO",
            "especialidad": c.especialidad or "",
            "especialidad_descripcion": c.especialidad_descripcion or "",
            "proyecto": c.proyecto or "",
            "total": round(c.total or 0, 2),
            "export_csv": url_for("export_cotizacion_csv", cot_id=c.id),
            "export_pdf": url_for("export_cotizacion_pdf", cot_id=c.id),
            "export_xlsx": url_for("export_cotizacion_xlsx", cot_id=c.id),
        })
    return jsonify(data)

@app.route("/api/dashboard/metrics")
@login_required
def api_dashboard_metrics():
    folio = (request.args.get("folio") or "").strip()
    desde = (request.args.get("desde") or "").strip()
    hasta = (request.args.get("hasta") or "").strip()
    estatus = (request.args.get("estatus") or "").strip()
    cliente = (request.args.get("cliente") or "").strip()
    proyecto = (request.args.get("proyecto") or "").strip()
    especialidad = (request.args.get("especialidad") or "").strip()
    especialidad_descripcion = (request.args.get("especialidad_descripcion") or "").strip()
    responsable = (request.args.get("responsable") or "").strip()
    monto_mayor = (request.args.get("monto_mayor") or "").strip()
    monto_menor = (request.args.get("monto_menor") or "").strip()
    region = normalize_region(request.args.get("region"))
    vista = (request.args.get("vista") or "todos").strip().lower()
    bandeja = (request.args.get("bandeja") or "").strip().lower()

    try:
        q = _build_dashboard_cotizaciones_query(
            folio=folio,
            desde=desde,
            hasta=hasta,
            estatus=estatus,
            cliente=cliente,
            proyecto=proyecto,
            especialidad=especialidad,
            especialidad_descripcion=especialidad_descripcion,
            responsable=responsable,
            monto_mayor=monto_mayor,
            monto_menor=monto_menor,
            region=region,
            vista=vista,
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    q = _apply_dashboard_bandeja(q, bandeja)

    rows = (
        q.with_entities(
            db.func.strftime("%Y-%m", Cotizacion.fecha).label("ym"),
            db.func.count(Cotizacion.id),
            db.func.coalesce(db.func.sum(Cotizacion.total), 0),
        )
        .filter(Cotizacion.fecha.isnot(None))
        .group_by("ym")
        .order_by("ym")
        .all()
    )
    series = [{"mes": ym, "cotizaciones": int(c), "total": float(t)} for ym, c, t in rows if ym]

    kpis = {
        "total_cotizaciones": q.count(),
        "total_importe": float(
            q.with_entities(db.func.coalesce(db.func.sum(Cotizacion.total), 0)).scalar() or 0
        ),
        "total_catalogo": Concepto.query.count(),
    }

    return jsonify({"series": series, "kpis": kpis})

@app.route("/api/dashboard/status_breakdown")
@login_required
def api_dashboard_status_breakdown():
    folio = (request.args.get("folio") or "").strip()
    desde = (request.args.get("desde") or "").strip()
    hasta = (request.args.get("hasta") or "").strip()
    estatus = (request.args.get("estatus") or "").strip()
    cliente = (request.args.get("cliente") or "").strip()
    proyecto = (request.args.get("proyecto") or "").strip()
    especialidad = (request.args.get("especialidad") or "").strip()
    especialidad_descripcion = (request.args.get("especialidad_descripcion") or "").strip()
    responsable = (request.args.get("responsable") or "").strip()
    monto_mayor = (request.args.get("monto_mayor") or "").strip()
    monto_menor = (request.args.get("monto_menor") or "").strip()
    region = normalize_region(request.args.get("region"))
    vista = (request.args.get("vista") or "todos").strip().lower()
    bandeja = (request.args.get("bandeja") or "").strip().lower()

    try:
        q = _build_dashboard_cotizaciones_query(
            folio=folio,
            desde=desde,
            hasta=hasta,
            estatus=estatus,
            cliente=cliente,
            proyecto=proyecto,
            especialidad=especialidad,
            especialidad_descripcion=especialidad_descripcion,
            responsable=responsable,
            monto_mayor=monto_mayor,
            monto_menor=monto_menor,
            region=region,
            vista=vista,
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    q = _apply_dashboard_bandeja(q, bandeja)

    rows = (
        q.with_entities(Cotizacion.estatus, db.func.count(Cotizacion.id))
        .group_by(Cotizacion.estatus)
        .all()
    )
    categorias = VALID_ESTATUS
    conteos_map = {(estatus or "").strip().upper(): cnt for estatus, cnt in rows}
    conteos = [int(conteos_map.get(cat, 0)) for cat in categorias]
    total = sum(conteos)
    porcentajes = [round((c * 100.0 / total), 2) if total > 0 else 0 for c in conteos]
    return jsonify({"labels": categorias, "counts": conteos, "percentages": porcentajes, "total": total})

@app.route("/api/dashboard/outcome_breakdown")
@login_required
def api_dashboard_outcome_breakdown():
    filtros = {
        "folio": (request.args.get("folio") or "").strip(),
        "desde": (request.args.get("desde") or "").strip(),
        "hasta": (request.args.get("hasta") or "").strip(),
        "estatus": (request.args.get("estatus") or "").strip(),
        "cliente": (request.args.get("cliente") or "").strip(),
        "proyecto": (request.args.get("proyecto") or "").strip(),
        "especialidad": (request.args.get("especialidad") or "").strip(),
        "especialidad_descripcion": (request.args.get("especialidad_descripcion") or "").strip(),
        "responsable": (request.args.get("responsable") or "").strip(),
        "monto_mayor": (request.args.get("monto_mayor") or "").strip(),
        "monto_menor": (request.args.get("monto_menor") or "").strip(),
        "region": normalize_region(request.args.get("region")),
    }

    try:
        bandeja = (request.args.get("bandeja") or "").strip().lower()
        conteos = [
            _apply_dashboard_bandeja(
                _build_dashboard_cotizaciones_query(**filtros, vista=vista),
                bandeja,
            ).count()
            for vista in ("ganadas", "activas", "perdidas")
        ]
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    return jsonify({
        "labels": ["Ganadas", "En proceso", "Perdidas"],
        "counts": [int(conteo) for conteo in conteos],
        "total": int(sum(conteos)),
    })

# ---------------------------------------------------------
# Salud / Debug / Recordatorios
# ---------------------------------------------------------
@app.route("/health")
def health():
    return jsonify({
        "status": "ok",
        "now_cdmx": now_cdmx_naive().isoformat(),
        "release": (os.getenv("RENDER_GIT_COMMIT") or "local")[:12],
    }), 200

@app.route("/debug/send_test")
@login_required
def debug_send_test():
    if not is_admin():
        abort(403)
    if WHATSAPP_PROVIDER != "green_api":
        return jsonify({
            "sent": False,
            "error": "La prueba interna requiere WHATSAPP_PROVIDER=green_api en Render.",
            "provider_detected": WHATSAPP_PROVIDER or "empty",
            "green_api_url": GREEN_API_API_URL,
            "green_api_id_configured": bool(GREEN_API_ID_INSTANCE),
            "green_api_token_configured": bool(GREEN_API_TOKEN_INSTANCE),
        }), 503
    if not can_send_whatsapp():
        return jsonify({
            "sent": False,
            "error": "GREEN-API está incompleta en Render.",
            "provider_detected": WHATSAPP_PROVIDER,
            "green_api_url": GREEN_API_API_URL,
            "green_api_id_configured": bool(GREEN_API_ID_INSTANCE),
            "green_api_token_configured": bool(GREEN_API_TOKEN_INSTANCE),
        }), 503
    msg = "✅ Mensaje de prueba - Sistema Poliutech (debug_send_test)."
    try:
        send_whatsapp_multi(ADMIN_LIST, msg)
    except Exception as exc:
        logger.exception("Falló la prueba GREEN-API: %s", exc)
        return jsonify({
            "sent": False,
            "provider": "green_api",
            "green_api_url_configured": GREEN_API_API_URL,
            "error": str(exc),
        }), 502
    return jsonify({"sent": True, "to": ADMIN_LIST})

@app.route("/debug/mobile_push_hansel")
@login_required
def debug_mobile_push_hansel():
    if not is_admin():
        abort(403)
    reviewer_ids = _mobile_push_user_ids_for_approval_reviewer()
    hansel_ids = [18]
    tokens = _mobile_push_tokens_for_users(hansel_ids)
    used_fallback = False
    if not tokens:
        tokens = _mobile_push_tokens_for_users(reviewer_ids)
    if not tokens:
        tokens = _mobile_all_active_push_tokens()
        used_fallback = bool(tokens)
    result = _send_push_notification_debug(
        tokens,
        title="Prueba de notificación Hansel",
        body="Si ves esto, el token móvil y Firebase están funcionando.",
        data={
            "type": "quote_pending_approval",
            "target_user": "Hansel",
            "target_user_name": "Hansel",
            "recipient_user_name": "Hansel",
            "approval_reviewer": "Hansel",
        },
    )
    return jsonify({
        "ok": True,
        "hansel_ids": hansel_ids,
        "reviewer_ids": reviewer_ids,
        "tokens": len(tokens),
        "used_fallback": used_fallback,
        "sent": result.get("sent", 0),
        "failed": result.get("failed", 0),
        "errors": result.get("errors", []),
    })

@app.route("/debug/mobile_devices_hansel")
@login_required
def debug_mobile_devices_hansel():
    if not is_admin():
        abort(403)
    rows = (
        MobileDevice.query
        .filter(MobileDevice.usuario_id.in_([18]))
        .order_by(MobileDevice.updated_at.desc())
        .all()
    )
    return jsonify({
        "ok": True,
        "user_id": 18,
        "devices": [
            {
                "id": row.id,
                "active": bool(row.is_active),
                "platform": row.plataforma,
                "device_name": row.device_name,
                "app_version": row.app_version,
                "token_prefix": (row.token or "")[:18],
                "created_at": row.created_at.isoformat() if row.created_at else None,
                "updated_at": row.updated_at.isoformat() if row.updated_at else None,
                "last_seen_at": row.last_seen_at.isoformat() if row.last_seen_at else None,
            }
            for row in rows
        ],
    })

def _activity_log_filters(args) -> dict[str, object]:
    """Normaliza una sola vez los filtros compartidos por pantalla y exportaciones."""
    filters: dict[str, object] = {
        "q": (args.get("q") or "").strip(),
        "usuario": (args.get("usuario") or "").strip(),
        "metodo": (args.get("metodo") or "").strip().upper(),
        "status": (args.get("status") or "").strip(),
        "modulo": (args.get("modulo") or "").strip(),
        "ip": (args.get("ip") or "").strip(),
        "dispositivo": (args.get("dispositivo") or "").strip(),
        "desde": (args.get("desde") or "").strip(),
        "hasta": (args.get("hasta") or "").strip(),
        "resultado": (args.get("resultado") or "").strip().lower(),
        "desde_dt": None,
        "hasta_dt": None,
    }
    if filters["desde"]:
        try:
            filters["desde_dt"] = datetime.strptime(str(filters["desde"]), "%Y-%m-%d")
        except ValueError:
            filters["desde"] = ""
    if filters["hasta"]:
        try:
            filters["hasta_dt"] = datetime.strptime(str(filters["hasta"]), "%Y-%m-%d") + timedelta(days=1)
        except ValueError:
            filters["hasta"] = ""
    return filters


def _build_activity_log_query(filters: dict[str, object]):
    """Aplica exactamente los mismos filtros a la vista, Excel y PDF."""
    query = ActivityLog.query
    cotizaciones_encontradas = []
    q = str(filters["q"])

    if q:
        like = f"%{q}%"
        filtros_busqueda = [
            ActivityLog.usuario.ilike(like),
            ActivityLog.ruta.ilike(like),
            ActivityLog.accion.ilike(like),
            ActivityLog.endpoint.ilike(like),
            ActivityLog.query_string.ilike(like),
            ActivityLog.ip.ilike(like),
            ActivityLog.usuario_email.ilike(like),
            ActivityLog.navegador.ilike(like),
            ActivityLog.sistema_operativo.ilike(like),
            ActivityLog.dispositivo.ilike(like),
            ActivityLog.device_id.ilike(like),
            ActivityLog.user_agent.ilike(like),
            ActivityLog.detalles.ilike(like),
            ActivityLog.modulo.ilike(like),
            ActivityLog.request_id.ilike(like),
        ]
        filtro_cotizacion = Cotizacion.folio.ilike(like)
        if q.isdigit():
            filtro_cotizacion = or_(filtro_cotizacion, Cotizacion.id == int(q))
        cotizaciones_encontradas = (
            Cotizacion.query.filter(filtro_cotizacion)
            .order_by(Cotizacion.fecha.desc()).limit(25).all()
        )
        for cotizacion in cotizaciones_encontradas:
            filtros_busqueda.extend([
                ActivityLog.ruta.ilike(f"%/cotizaciones/{cotizacion.id}%"),
                ActivityLog.ruta.ilike(f"%/api/cotizaciones/{cotizacion.id}%"),
                ActivityLog.accion.ilike(f"%id={cotizacion.id}%"),
            ])
        query = query.filter(or_(*filtros_busqueda))

    if filters["usuario"]:
        query = query.filter(ActivityLog.usuario == filters["usuario"])
    if filters["metodo"]:
        query = query.filter(ActivityLog.metodo == filters["metodo"])
    if str(filters["status"]).isdigit():
        query = query.filter(ActivityLog.status_code == int(str(filters["status"])))
    if filters["modulo"]:
        query = query.filter(ActivityLog.modulo == filters["modulo"])
    if filters["ip"]:
        query = query.filter(ActivityLog.ip.ilike(f"%{filters['ip']}%"))
    if filters["dispositivo"]:
        like_device = f"%{filters['dispositivo']}%"
        query = query.filter(or_(
            ActivityLog.dispositivo.ilike(like_device),
            ActivityLog.device_id.ilike(like_device),
            ActivityLog.navegador.ilike(like_device),
            ActivityLog.sistema_operativo.ilike(like_device),
            ActivityLog.user_agent.ilike(like_device),
        ))
    if filters["desde_dt"]:
        query = query.filter(ActivityLog.fecha >= filters["desde_dt"])
    if filters["hasta_dt"]:
        query = query.filter(ActivityLog.fecha < filters["hasta_dt"])
    if filters["resultado"] == "correctos":
        query = query.filter(ActivityLog.status_code < 400)
    elif filters["resultado"] == "errores":
        query = query.filter(ActivityLog.status_code >= 400)
    return query, cotizaciones_encontradas


def _activity_log_filter_summary(filters: dict[str, object]) -> str:
    labels = (
        ("Búsqueda", "q"), ("Usuario", "usuario"), ("Módulo", "modulo"),
        ("Resultado", "resultado"), ("Método", "metodo"), ("HTTP", "status"),
        ("Desde", "desde"), ("Hasta", "hasta"), ("IP", "ip"),
        ("Equipo/navegador", "dispositivo"),
    )
    parts = [f"{label}: {filters[key]}" for label, key in labels if filters[key]]
    return " | ".join(parts) if parts else "Sin filtros"


def _activity_log_excel_text(value: object) -> str:
    """Evita que texto capturado en la bitácora se interprete como fórmula."""
    text_value = ("" if value is None else str(value))[:32700]
    return f"'{text_value}" if text_value.lstrip().startswith(("=", "+", "-", "@")) else text_value


@app.route("/admin/bitacora")
@login_required
def admin_bitacora():
    if not is_admin_account():
        abort(403)

    page = max(1, request.args.get("page", type=int) or 1)
    per_page = request.args.get("per", type=int) or 100
    per_page = max(20, min(per_page, 300))

    filters = _activity_log_filters(request.args)
    q = str(filters["q"])
    usuario_f = str(filters["usuario"])
    metodo_f = str(filters["metodo"])
    status_f = str(filters["status"])
    modulo_f = str(filters["modulo"])
    ip_f = str(filters["ip"])
    dispositivo_f = str(filters["dispositivo"])
    desde_f = str(filters["desde"])
    hasta_f = str(filters["hasta"])
    resultado_f = str(filters["resultado"])

    query, cotizaciones_encontradas = _build_activity_log_query(filters)
    cotizacion_autores_originales = {}
    for cotizacion in cotizaciones_encontradas:
        primera_asignacion = (
            CotizacionAsignacion.query.filter_by(cotizacion_id=cotizacion.id)
            .order_by(CotizacionAsignacion.asignado_en.asc(), CotizacionAsignacion.id.asc()).first()
        )
        version_original = CotizacionVersion.query.filter_by(
            cotizacion_id=cotizacion.id, numero_version=0
        ).first()
        cotizacion_autores_originales[cotizacion.id] = (
            (primera_asignacion.usuario_anterior.nombre_representante
             if primera_asignacion and primera_asignacion.usuario_anterior else None)
            or (version_original.creada_por if version_original else None)
            or cotizacion.responsable or "No disponible"
        )

    total = query.count()
    unique_users = query.with_entities(db.func.count(db.distinct(ActivityLog.usuario))).scalar() or 0
    total_changes = query.filter(ActivityLog.metodo != "GET").count()
    total_errors = query.filter(ActivityLog.status_code >= 400).count()
    logs = (query.order_by(ActivityLog.fecha.desc())
                .offset((page - 1) * per_page)
                .limit(per_page)
                .all())

    now = now_cdmx_naive()
    entries = []
    for log in logs:
        parsed_client = _audit_parse_user_agent(log.user_agent or "")
        seconds = max(0, int((now - log.fecha).total_seconds())) if log.fecha else 0
        if seconds < 60:
            relative_time = "hace menos de un minuto"
        elif seconds < 3600:
            relative_time = f"hace {seconds // 60} min"
        elif seconds < 86400:
            relative_time = f"hace {seconds // 3600} h"
        elif seconds < 604800:
            relative_time = f"hace {seconds // 86400} día(s)"
        else:
            relative_time = f"hace {seconds // 604800} semana(s)"
        try:
            detail_data = json.loads(log.detalles or "{}")
            pretty_details = json.dumps(detail_data, ensure_ascii=False, indent=2) if detail_data else ""
        except (TypeError, ValueError):
            pretty_details = log.detalles or ""
        entries.append({
            "log": log,
            "relative_time": relative_time,
            "pretty_details": pretty_details,
            "device_label": log.dispositivo or parsed_client["device"],
            "browser_label": log.navegador or parsed_client["browser"],
            "os_label": log.sistema_operativo or parsed_client["os"],
        })

    # usuarios distintos para dropdown
    usuarios = [u[0] for u in db.session.query(ActivityLog.usuario).distinct().order_by(ActivityLog.usuario).all()]
    modulos = [m[0] for m in db.session.query(ActivityLog.modulo).filter(ActivityLog.modulo.isnot(None)).distinct().order_by(ActivityLog.modulo).all()]

    return render_template(
        "admin_bitacora.html",
        logs=logs,
        entries=entries,
        page=page,
        per_page=per_page,
        total=total,
        q=q,
        usuario_f=usuario_f,
        metodo_f=metodo_f,
        status_f=status_f,
        modulo_f=modulo_f,
        ip_f=ip_f,
        dispositivo_f=dispositivo_f,
        desde_f=desde_f,
        hasta_f=hasta_f,
        resultado_f=resultado_f,
        usuarios=usuarios,
        modulos=modulos,
        unique_users=unique_users,
        total_changes=total_changes,
        total_errors=total_errors,
        cotizaciones_encontradas=cotizaciones_encontradas,
        cotizacion_autores_originales=cotizacion_autores_originales,
    )


@app.route("/admin/bitacora/export.xlsx")
@login_required
def admin_bitacora_export_xlsx():
    if not is_admin_account():
        abort(403)
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")

    filters = _activity_log_filters(request.args)
    query, _ = _build_activity_log_query(filters)
    logs = query.order_by(ActivityLog.fecha.desc(), ActivityLog.id.desc()).all()

    wb = Workbook()
    ws = wb.active
    ws.title = "Bitácora"
    ws.sheet_view.showGridLines = False

    headers = [
        "ID", "Fecha", "Usuario", "Correo", "Rol", "Módulo", "Acción", "Método",
        "HTTP", "Ruta", "Endpoint", "Consulta", "IP", "Proxy", "Equipo", "ID equipo",
        "Sistema operativo", "Navegador", "Duración (ms)", "Respuesta (bytes)",
        "ID petición", "Página anterior", "Campos enviados", "Detalles", "Agente de usuario",
    ]
    last_col = get_column_letter(len(headers))
    title_fill = PatternFill("solid", fgColor=MAR_BLUE_XLSX)
    header_fill = PatternFill("solid", fgColor="1F5D99")
    white_bold = Font(color="FFFFFF", bold=True)
    thin = Side(style="thin", color="D8DEE8")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    ws.merge_cells(f"A1:{last_col}1")
    ws["A1"] = "BITÁCORA DE ACTIVIDAD"
    ws["A1"].font = Font(color="FFFFFF", bold=True, size=16)
    ws["A1"].fill = title_fill
    ws["A1"].alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 28

    ws.merge_cells(f"A2:{last_col}2")
    ws["A2"] = f"Filtros: {_activity_log_filter_summary(filters)}"
    ws["A2"].alignment = Alignment(wrap_text=True, vertical="top")
    ws.merge_cells(f"A3:{last_col}3")
    ws["A3"] = f"Generado: {now_cdmx_naive().strftime('%d/%m/%Y %H:%M:%S')} · Registros: {len(logs)}"
    ws["A3"].font = Font(italic=True, color="596579")

    header_row = 5
    for column, label in enumerate(headers, start=1):
        cell = ws.cell(header_row, column, label)
        cell.fill = header_fill
        cell.font = white_bold
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.border = border

    for log in logs:
        parsed_client = _audit_parse_user_agent(log.user_agent or "")
        sent_fields = " | ".join(value for value in (log.form_keys, log.json_keys) if value)
        ws.append([
            log.id,
            log.fecha,
            _activity_log_excel_text(log.usuario),
            _activity_log_excel_text(log.usuario_email),
            _activity_log_excel_text(log.rol),
            _activity_log_excel_text(log.modulo),
            _activity_log_excel_text(log.accion),
            _activity_log_excel_text(log.metodo),
            log.status_code,
            _activity_log_excel_text(log.ruta),
            _activity_log_excel_text(log.endpoint),
            _activity_log_excel_text(log.query_string),
            _activity_log_excel_text(log.ip),
            _activity_log_excel_text(log.forwarded_for),
            _activity_log_excel_text(log.dispositivo or parsed_client["device"]),
            _activity_log_excel_text(log.device_id),
            _activity_log_excel_text(log.sistema_operativo or parsed_client["os"]),
            _activity_log_excel_text(log.navegador or parsed_client["browser"]),
            log.duracion_ms,
            log.response_bytes,
            _activity_log_excel_text(log.request_id),
            _activity_log_excel_text(log.referer),
            _activity_log_excel_text(sent_fields),
            _activity_log_excel_text(log.detalles),
            _activity_log_excel_text(log.user_agent),
        ])
        row = ws.max_row
        for column in range(1, len(headers) + 1):
            cell = ws.cell(row, column)
            cell.border = border
            cell.alignment = Alignment(vertical="top", wrap_text=True)
        ws.cell(row, 2).number_format = "dd/mm/yyyy hh:mm:ss"
        if log.status_code is not None and log.status_code >= 400:
            ws.cell(row, 9).font = Font(color="C62828", bold=True)

    widths = [8, 21, 20, 28, 12, 18, 45, 12, 10, 42, 24, 36, 18, 24, 28, 18, 22, 24, 16, 18, 24, 36, 28, 50, 55]
    for column, width in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(column)].width = width
    ws.freeze_panes = f"A{header_row + 1}"
    ws.auto_filter.ref = f"A{header_row}:{last_col}{max(header_row, ws.max_row)}"

    output = io.BytesIO()
    wb.save(output)
    output.seek(0)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    return Response(
        output.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="bitacora_filtrada_{stamp}.xlsx"'},
    )


@app.route("/admin/bitacora/export.pdf")
@login_required
def admin_bitacora_export_pdf():
    if not is_admin_account():
        abort(403)

    filters = _activity_log_filters(request.args)
    query, _ = _build_activity_log_query(filters)
    logs = query.order_by(ActivityLog.fecha.desc(), ActivityLog.id.desc()).all()

    output = io.BytesIO()
    page_size = landscape(A4)
    doc = SimpleDocTemplate(
        output,
        pagesize=page_size,
        leftMargin=10 * mm,
        rightMargin=10 * mm,
        topMargin=20 * mm,
        bottomMargin=14 * mm,
        title="Bitácora de actividad",
        author="MAR",
    )
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(
        name="AuditPdfMeta", parent=styles["BodyText"], fontName="Helvetica",
        fontSize=7.5, leading=9.5, textColor=colors.HexColor("#4B5563"), spaceAfter=5,
    ))
    styles.add(ParagraphStyle(
        name="AuditPdfCell", parent=styles["BodyText"], fontName="Helvetica",
        fontSize=6.4, leading=7.8, textColor=colors.HexColor("#1F2937"),
        splitLongWords=True,
    ))
    styles.add(ParagraphStyle(
        name="AuditPdfHeader", parent=styles["BodyText"], fontName="Helvetica-Bold",
        fontSize=6.5, leading=7.5, textColor=colors.white, alignment=1,
    ))

    def _pdf_text(value: object, style_name: str = "AuditPdfCell"):
        text_value = escape("" if value is None else str(value)).replace("\n", "<br/>")
        return Paragraph(text_value or "—", styles[style_name])

    def _header_footer(canvas, document):
        canvas.saveState()
        width, height = page_size
        canvas.setFillColor(colors.HexColor(MAR_BLUE))
        canvas.rect(0, height - 14 * mm, width, 14 * mm, stroke=0, fill=1)
        canvas.setFillColor(colors.white)
        canvas.setFont("Helvetica-Bold", 13)
        canvas.drawString(10 * mm, height - 9 * mm, "BITÁCORA DE ACTIVIDAD")
        canvas.setFont("Helvetica", 8)
        canvas.drawRightString(width - 10 * mm, height - 9 * mm, f"{len(logs)} registro(s)")
        canvas.setFillColor(colors.HexColor("#5B6472"))
        canvas.setFont("Helvetica", 7.5)
        canvas.drawString(10 * mm, 7 * mm, f"Generado: {now_cdmx_naive().strftime('%d/%m/%Y %H:%M')}")
        canvas.drawRightString(width - 10 * mm, 7 * mm, f"Página {document.page}")
        canvas.restoreState()

    story = [
        Paragraph(
            f"<b>Filtros aplicados:</b> {escape(_activity_log_filter_summary(filters))}",
            styles["AuditPdfMeta"],
        ),
        Spacer(1, 2 * mm),
    ]
    if logs:
        table_data = [[
            _pdf_text("Fecha", "AuditPdfHeader"), _pdf_text("Usuario", "AuditPdfHeader"),
            _pdf_text("Módulo", "AuditPdfHeader"), _pdf_text("Método", "AuditPdfHeader"),
            _pdf_text("HTTP", "AuditPdfHeader"), _pdf_text("Acción", "AuditPdfHeader"),
            _pdf_text("Ruta", "AuditPdfHeader"), _pdf_text("IP", "AuditPdfHeader"),
            _pdf_text("Equipo / navegador", "AuditPdfHeader"),
        ]]
        for log in logs:
            parsed_client = _audit_parse_user_agent(log.user_agent or "")
            device = log.dispositivo or parsed_client["device"]
            browser = log.navegador or parsed_client["browser"]
            table_data.append([
                _pdf_text(log.fecha.strftime("%d/%m/%Y %H:%M:%S") if log.fecha else ""),
                _pdf_text(log.usuario),
                _pdf_text(log.modulo or "Sistema"),
                _pdf_text(log.metodo),
                _pdf_text(log.status_code),
                _pdf_text(log.accion),
                _pdf_text(log.ruta),
                _pdf_text(log.ip),
                _pdf_text(f"{device}\n{browser}"),
            ])
        table = Table(
            table_data,
            colWidths=[24 * mm, 23 * mm, 18 * mm, 13 * mm, 13 * mm, 49 * mm, 64 * mm, 21 * mm, 42 * mm],
            repeatRows=1,
            hAlign="LEFT",
        )
        table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(MAR_BLUE)),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("GRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#CBD5E1")),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F4F7FB")]),
            ("LEFTPADDING", (0, 0), (-1, -1), 2.5),
            ("RIGHTPADDING", (0, 0), (-1, -1), 2.5),
            ("TOPPADDING", (0, 0), (-1, -1), 3),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
        ]))
        story.append(table)
    else:
        story.append(Paragraph("No hay actividad que coincida con los filtros seleccionados.", styles["AuditPdfMeta"]))

    doc.build(story, onFirstPage=_header_footer, onLaterPages=_header_footer)
    output.seek(0)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    return Response(
        output.getvalue(),
        mimetype="application/pdf",
        headers={"Content-Disposition": f'attachment; filename="bitacora_filtrada_{stamp}.pdf"'},
    )

# ---------------------------------------------------------
def _valid_brand_color(value: str, fallback: str) -> str:
    value = (value or "").strip().upper()
    return value if re.fullmatch(r"#[0-9A-F]{6}", value) else fallback


def _save_brand_logo(uploaded, field_name: str) -> str | None:
    if not uploaded or not (uploaded.filename or "").strip():
        return None
    extension = Path(secure_filename(uploaded.filename)).suffix.lower()
    if extension not in {".png", ".jpg", ".jpeg", ".webp", ".svg"}:
        raise ValueError("El logotipo debe ser PNG, JPG, WEBP o SVG.")
    destination = Path(app.static_folder or "static") / "uploads" / "branding"
    destination.mkdir(parents=True, exist_ok=True)
    filename = f"{field_name}{extension}"
    uploaded.save(destination / filename)
    return f"uploads/branding/{filename}"


def _demo_username(empresa: str) -> str:
    normalized = unicodedata.normalize("NFKD", empresa or "demo")
    base = re.sub(r"[^a-z0-9]+", "", normalized.encode("ascii", "ignore").decode().lower())[:34] or "demo"
    candidate = f"demo_{base}"
    suffix = 2
    while Usuario.query.filter(db.func.lower(Usuario.nombre) == candidate.lower()).first():
        candidate = f"demo_{base[:30]}{suffix}"
        suffix += 1
    return candidate


def _requested_demo_modules() -> list[str]:
    raw_order = (request.form.get("modules_order") or "").strip()
    candidates = raw_order.split(",") if raw_order else request.form.getlist("modulos")
    modules = []
    for value in candidates:
        key = str(value).strip()
        if key in DEMO_MODULE_CATALOG and key not in modules:
            modules.append(key)
    if not modules:
        raise ValueError("Selecciona por lo menos un módulo para la demostración.")
    return modules


def _preventa_token_hash(token: str) -> str:
    return hashlib.sha256((token or "").encode("utf-8")).hexdigest()


def _create_demo_from_request() -> tuple[DemoEnvironment, dict]:
    empresa = (request.form.get("empresa") or "").strip()
    contacto = (request.form.get("contacto") or "").strip()
    correo = (request.form.get("correo") or "").strip()
    telefono = (request.form.get("telefono") or "").strip()
    days = max(1, min(request.form.get("dias", type=int) or 7, 30))
    modules = _requested_demo_modules()
    demo_logo = _read_demo_logo(request.files.get("demo_logo"))
    if not empresa or not contacto:
        raise ValueError("Empresa y contacto son obligatorios.")
    username = _demo_username(empresa)
    password = secrets.token_urlsafe(8)
    user = Usuario(nombre=username, nombre_visible=f"{contacto} · Demo", correo=correo or None, telefono=telefono or None, rol="USER")
    user.set_password(password)
    db.session.add(user)
    db.session.flush()
    demo = DemoEnvironment(
        empresa=empresa, contacto=contacto, correo=correo or None, telefono=telefono or None,
        logo_data=demo_logo[0] if demo_logo else None, logo_mime=demo_logo[1] if demo_logo else None,
        usuario_id=user.id, modulos=json.dumps(modules), estado="ACTIVA",
        fecha_inicio=now_cdmx_naive(), fecha_vencimiento=now_cdmx_naive() + timedelta(days=days),
        notas=(request.form.get("notas") or "").strip() or None,
    )
    db.session.add(demo)
    db.session.flush()
    return demo, {"username": username, "password": password, "empresa": empresa}


@app.route("/preventa/<token>", methods=["GET", "POST"])
def preventa_demo(token):
    invitation = DemoInvitation.query.filter_by(token_hash=_preventa_token_hash(token)).first()
    now = now_cdmx_naive()
    if invitation is None or invitation.used_at or invitation.expires_at < now:
        return render_template("preventa.html", invitation_valid=False, invitation=None), 410
    credentials = None
    if request.method == "POST":
        try:
            demo, credentials = _create_demo_from_request()
            invitation.used_at = now
            db.session.commit()
            _seed_demo_environment(demo)
        except ValueError as exc:
            db.session.rollback()
            flash(str(exc), "danger")
        except Exception:
            db.session.rollback()
            logger.exception("No se pudo crear la demo desde Preventa.")
            flash("No se pudo crear la demo. Intenta nuevamente.", "danger")
    return render_template(
        "preventa.html",
        invitation_valid=True,
        invitation=invitation,
        module_meta=DEMO_MODULE_META,
        generated_credentials=credentials,
    )


def _seed_demo_environment(demo: DemoEnvironment) -> None:
    user = demo.usuario
    responsable = user.nombre_representante
    client = Cliente(
        nombre_cliente="Mariana López",
        empresa=f"Cliente ejemplo de {demo.empresa}",
        responsable=responsable,
        correo="cliente.demo@example.com",
        telefono="+525500000000",
        direccion="Av. Ejemplo 123, Ciudad de México",
        rfc="XAXX010101000",
    )
    db.session.add(client)
    db.session.flush()
    quote = Cotizacion(
        folio=f"DEMO-{demo.id:04d}-001",
        cliente_id=client.id,
        fecha=now_cdmx_naive(),
        estatus="PENDIENTE",
        estatus_aprobacion="EN REVISIÓN",
        region="MÉXICO",
        especialidad="Construcción",
        subtotal=25000,
        iva_porc=16,
        iva_monto=4000,
        total=29000,
        moneda="MXN",
        responsable=responsable,
        responsable_usuario_id=user.id,
        proyecto="Proyecto demostrativo",
        ciudad_trabajo="Ciudad de México",
        notas="Cotización de ejemplo. Los envíos externos están simulados.",
    )
    db.session.add(quote)
    db.session.flush()
    db.session.add(CotizacionDetalle(
        cotizacion_id=quote.id,
        nombre_concepto="Servicio demostrativo MAR",
        unidad="servicio",
        cantidad=1,
        precio_unitario=25000,
        subtotal=25000,
        descripcion="Partida precargada para recorrer el flujo de cotización.",
        origen="DEMO",
    ))
    db.session.commit()


@app.route("/admin/demos", methods=["GET", "POST"])
@login_required
def admin_demos():
    if not is_admin_account():
        abort(403)
    generated_credentials = None
    generated_preventa_url = None
    generated_preventa_empresa = None
    if request.method == "POST":
        action = (request.form.get("action") or "create").strip()
        try:
            if action == "create_preventa_link":
                preventa_empresa = (request.form.get("preventa_empresa") or "").strip()
                if not preventa_empresa:
                    raise ValueError("Escribe la empresa a la que enviarás el enlace de Preventa.")
                raw_token = secrets.token_urlsafe(32)
                invitation = DemoInvitation(
                    token_hash=_preventa_token_hash(raw_token),
                    empresa=preventa_empresa,
                    expires_at=now_cdmx_naive() + timedelta(hours=48),
                    created_by_id=current_user.id,
                )
                db.session.add(invitation)
                db.session.commit()
                generated_preventa_url = url_for("preventa_demo", token=raw_token, _external=True)
                generated_preventa_empresa = preventa_empresa
                flash("Enlace privado de Preventa creado. Caduca en 48 horas y sólo puede usarse una vez.", "success")
            elif action == "create":
                empresa = (request.form.get("empresa") or "").strip()
                contacto = (request.form.get("contacto") or "").strip()
                correo = (request.form.get("correo") or "").strip()
                telefono = (request.form.get("telefono") or "").strip()
                days = max(1, min(request.form.get("dias", type=int) or 7, 60))
                modules = _requested_demo_modules()
                demo_logo = _read_demo_logo(request.files.get("demo_logo"))
                if not empresa or not contacto:
                    raise ValueError("Empresa y contacto son obligatorios.")
                username = _demo_username(empresa)
                password = secrets.token_urlsafe(8)
                user = Usuario(
                    nombre=username,
                    nombre_visible=f"{contacto} · Demo",
                    correo=correo or None,
                    telefono=telefono or None,
                    logo_data=demo_logo[0] if demo_logo else None,
                    logo_mime=demo_logo[1] if demo_logo else None,
                    rol="USER",
                )
                user.set_password(password)
                db.session.add(user)
                db.session.flush()
                demo = DemoEnvironment(
                    empresa=empresa,
                    contacto=contacto,
                    correo=correo or None,
                    telefono=telefono or None,
                    usuario_id=user.id,
                    modulos=json.dumps(modules),
                    estado="ACTIVA",
                    fecha_inicio=now_cdmx_naive(),
                    fecha_vencimiento=now_cdmx_naive() + timedelta(days=days),
                    notas=(request.form.get("notas") or "").strip() or None,
                )
                db.session.add(demo)
                db.session.commit()
                _seed_demo_environment(demo)
                generated_credentials = {"username": username, "password": password, "empresa": empresa}
                flash("Demo creada con datos de ejemplo. Copia las credenciales antes de salir.", "success")

            else:
                demo_id = request.form.get("demo_id", type=int)
                demo = db.session.get(DemoEnvironment, demo_id)
                if demo is None:
                    abort(404)
                if action == "extend":
                    days = max(1, min(request.form.get("dias", type=int) or 7, 60))
                    base_date = max(demo.fecha_vencimiento, now_cdmx_naive())
                    demo.fecha_vencimiento = base_date + timedelta(days=days)
                    demo.estado = "ACTIVA"
                    flash(f"Demo de {demo.empresa} extendida {days} días.", "success")
                elif action == "pause":
                    demo.estado = "PAUSADA"
                    flash(f"Demo de {demo.empresa} pausada.", "success")
                elif action == "activate":
                    demo.estado = "ACTIVA"
                    if demo.fecha_vencimiento < now_cdmx_naive():
                        demo.fecha_vencimiento = now_cdmx_naive() + timedelta(days=7)
                    flash(f"Demo de {demo.empresa} activada.", "success")
                elif action == "convert":
                    demo.estado = "CONVERTIDA"
                    demo.convertida_en = now_cdmx_naive()
                    demo.usuario.nombre_visible = demo.contacto
                    flash(f"{demo.empresa} convertida en cuenta normal.", "success")
                elif action == "reset_password":
                    password = secrets.token_urlsafe(8)
                    demo.usuario.set_password(password)
                    generated_credentials = {
                        "username": demo.usuario.nombre,
                        "password": password,
                        "empresa": demo.empresa,
                    }
                    flash("Contraseña temporal restablecida. Cópiala antes de salir.", "success")
                elif action == "update_config":
                    demo.modulos = json.dumps(_requested_demo_modules())
                    demo_logo = _read_demo_logo(request.files.get("demo_logo"))
                    if demo_logo:
                        demo.logo_data, demo.logo_mime = demo_logo
                    flash(f"Configuración de {demo.empresa} actualizada.", "success")
                else:
                    raise ValueError("Acción de demo no reconocida.")
                db.session.commit()
        except ValueError as exc:
            db.session.rollback()
            flash(str(exc), "danger")
        except Exception:
            db.session.rollback()
            logger.exception("No se pudo gestionar la demostración.")
            flash("No se pudo guardar la demostración.", "danger")
        if generated_credentials is None and generated_preventa_url is None:
            return redirect(url_for("admin_demos"))

    demos = DemoEnvironment.query.order_by(DemoEnvironment.creado_en.desc()).all()
    now = now_cdmx_naive()
    for demo in demos:
        if demo.estado == "ACTIVA" and demo.fecha_vencimiento < now:
            demo.estado = "VENCIDA"
    db.session.commit()
    return render_template(
        "admin_demos.html",
        demos=demos,
        module_catalog=DEMO_MODULE_CATALOG,
        module_meta=DEMO_MODULE_META,
        demo_module_orders={demo.id: _demo_module_order(demo) for demo in demos},
        generated_credentials=generated_credentials,
        generated_preventa_url=generated_preventa_url,
        generated_preventa_empresa=generated_preventa_empresa,
        now=now,
    )


@app.route("/admin/personalizacion", methods=["GET", "POST"])
@login_required
def admin_personalizacion():
    if not is_admin_account():
        abort(403)
    branding = _company_branding()
    if request.method == "POST":
        try:
            branding.nombre_comercial = (request.form.get("nombre_comercial") or "").strip() or "MAR"
            branding.razon_social = (request.form.get("razon_social") or "").strip() or None
            branding.rfc = (request.form.get("rfc") or "").strip().upper() or None
            branding.direccion = (request.form.get("direccion") or "").strip() or None
            branding.telefono = (request.form.get("telefono") or "").strip() or None
            branding.correo = (request.form.get("correo") or "").strip() or None
            branding.sitio_web = (request.form.get("sitio_web") or "").strip() or None
            branding.encabezado = (request.form.get("encabezado") or "").strip() or None
            branding.pie_pagina = (request.form.get("pie_pagina") or "").strip() or None
            branding.leyenda_legal = (request.form.get("leyenda_legal") or "").strip() or None
            branding.color_primario = _valid_brand_color(request.form.get("color_primario"), "#0C3C78")
            branding.color_secundario = _valid_brand_color(request.form.get("color_secundario"), "#082F60")
            branding.color_acento = _valid_brand_color(request.form.get("color_acento"), "#FFC107")
            logo_path = _save_brand_logo(request.files.get("logo"), "logo")
            dark_logo_path = _save_brand_logo(request.files.get("logo_oscuro"), "logo_oscuro")
            if logo_path:
                branding.logo_path = logo_path
            if dark_logo_path:
                branding.logo_oscuro_path = dark_logo_path
            db.session.commit()
            flash("Identidad de la empresa actualizada.", "success")
        except ValueError as exc:
            db.session.rollback()
            flash(str(exc), "danger")
        except Exception:
            db.session.rollback()
            logger.exception("No se pudo guardar la identidad de la empresa.")
            flash("No se pudo guardar la personalización.", "danger")
        return redirect(url_for("admin_personalizacion"))
    return render_template("admin_personalizacion.html", branding=branding)


@app.route("/admin/notificaciones", methods=["GET", "POST"])
@login_required
def admin_notificaciones():
    if not is_admin_account():
        abort(403)

    if request.method == "POST":
        action = (request.form.get("action") or "").strip()
        try:
            if action == "save_recipient":
                recipient_id = request.form.get("recipient_id", type=int)
                recipient = NotificationRecipient.query.get(recipient_id) if recipient_id else NotificationRecipient()
                if recipient_id and recipient is None:
                    abort(404)
                user_id = request.form.get("usuario_id", type=int)
                user = db.session.get(Usuario, user_id) if user_id else None
                nombre = (request.form.get("nombre") or "").strip()
                correo = (request.form.get("correo") or "").strip()
                telefono = (request.form.get("telefono") or "").strip()
                if user:
                    nombre = nombre or user.nombre_representante
                if not nombre:
                    raise ValueError("Indica el nombre del destinatario o selecciona un usuario.")
                if not any([user, correo, telefono]):
                    raise ValueError("El destinatario necesita un usuario, correo o teléfono.")
                recipient.nombre = nombre
                recipient.usuario_id = user.id if user else None
                recipient.correo = correo or None
                recipient.telefono = telefono or None
                recipient.activo = request.form.get("activo") == "1"
                db.session.add(recipient)
                db.session.commit()
                flash("Destinatario guardado. Ahora selecciona los avisos que recibirá.", "success")

            elif action == "save_rules":
                recipient_id = request.form.get("recipient_id", type=int)
                recipient = db.session.get(NotificationRecipient, recipient_id)
                if recipient is None:
                    abort(404)
                NotificationSubscription.query.filter_by(destinatario_id=recipient.id).delete()
                for evento in NOTIFICATION_EVENT_CATALOG:
                    for canal in NOTIFICATION_CHANNEL_CATALOG:
                        if request.form.get(f"rule:{evento}:{canal}") == "1":
                            db.session.add(NotificationSubscription(
                                destinatario_id=recipient.id,
                                evento=evento,
                                canal=canal,
                                activo=True,
                            ))
                db.session.commit()
                flash(f"Notificaciones de {recipient.nombre} actualizadas.", "success")

            elif action == "delete_recipient":
                recipient_id = request.form.get("recipient_id", type=int)
                recipient = db.session.get(NotificationRecipient, recipient_id)
                if recipient is None:
                    abort(404)
                nombre = recipient.nombre
                db.session.delete(recipient)
                db.session.commit()
                flash(f"Destinatario {nombre} eliminado.", "success")
            else:
                raise ValueError("Acción de configuración no reconocida.")
        except ValueError as exc:
            db.session.rollback()
            flash(str(exc), "danger")
        except Exception:
            db.session.rollback()
            logger.exception("No se pudo guardar la configuración de notificaciones.")
            flash("No se pudo guardar la configuración.", "danger")
        return redirect(url_for("admin_notificaciones"))

    recipients = NotificationRecipient.query.order_by(
        NotificationRecipient.activo.desc(),
        NotificationRecipient.nombre.asc(),
    ).all()
    users = Usuario.query.order_by(Usuario.nombre_visible.asc(), Usuario.nombre.asc()).all()
    selected = {
        recipient.id: {
            (subscription.evento, subscription.canal)
            for subscription in recipient.suscripciones
            if subscription.activo
        }
        for recipient in recipients
    }
    legacy_defaults = [
        ("Cotizaciones · revisión", COTIZACION_REVIEW_EMAIL, "Correo/WhatsApp"),
        ("Cotizaciones · resultado", COTIZACION_RESPONSE_EMAIL, "Correo/WhatsApp"),
        ("Gastos · revisión", GASTOS_REVIEW_EMAIL, "Correo/WhatsApp"),
        ("Finanzas · autorizaciones", FINANZAS_AUTH_NOTIFY_EMAILS, "Correo/WhatsApp"),
        ("Soporte", SUPPORT_TICKET_EMAIL, "Correo/WhatsApp"),
        ("Usuarios · altas y cambios", USER_CREATION_EMAIL, "Correo/WhatsApp"),
        ("Avisos generales", ", ".join(ADMIN_LIST), "WhatsApp"),
    ]
    return render_template(
        "admin_notificaciones.html",
        recipients=recipients,
        users=users,
        selected=selected,
        event_catalog=NOTIFICATION_EVENT_CATALOG,
        channel_catalog=NOTIFICATION_CHANNEL_CATALOG,
        legacy_defaults=legacy_defaults,
    )


@app.route("/admin/usuarios", methods=["GET", "POST"])
@login_required
def admin_usuarios():
    if not is_admin_account():
        abort(403)

    if request.method == "POST":
        nombre = (request.form.get("nombre") or "").strip()
        nombre_visible = (request.form.get("nombre_visible") or "").strip()
        correo = (request.form.get("correo") or "").strip()
        telefono = (request.form.get("telefono") or "").strip()
        password = (request.form.get("password") or "").strip()
        rol = normalize_user_role(request.form.get("rol"))

        if not nombre:
            flash("El usuario es obligatorio.", "danger")
            return redirect(url_for("admin_usuarios"))
        if not nombre_visible:
            flash("El nombre es obligatorio.", "danger")
            return redirect(url_for("admin_usuarios"))
        if not correo:
            flash("El correo del usuario es obligatorio.", "danger")
            return redirect(url_for("admin_usuarios"))
        try:
            correos_usuario = _parse_email_list(correo)
        except ValueError as exc:
            flash(str(exc), "danger")
            return redirect(url_for("admin_usuarios"))
        if len(correos_usuario) != 1:
            flash("Captura un solo correo para el usuario.", "danger")
            return redirect(url_for("admin_usuarios"))
        correo = correos_usuario[0]
        if telefono and not normalize_whatsapp(telefono):
            flash("El teléfono debe ser mexicano, por ejemplo 56-1003-5643.", "danger")
            return redirect(url_for("admin_usuarios"))
        if not password:
            flash("La contrasena es obligatoria para crear un usuario.", "danger")
            return redirect(url_for("admin_usuarios"))

        exists = Usuario.query.filter(db.func.lower(Usuario.nombre) == nombre.lower()).first()
        if exists:
            flash("Ya existe un usuario con ese usuario.", "danger")
            return redirect(url_for("admin_usuarios"))

        nuevo = Usuario(nombre=nombre, nombre_visible=nombre_visible, correo=correo, telefono=telefono or None, rol=rol)
        nuevo.set_password(password)
        db.session.add(nuevo)
        db.session.commit()
        try:
            _send_user_created_email(nuevo, current_user, password)
            flash(f"Usuario '{nombre}' creado correctamente y notificado a sistemas.", "success")
        except Exception as exc:
            try:
                logger.exception("No se pudo enviar correo de alta de usuario %s", nuevo.id)
            except Exception:
                pass
            flash(f"Usuario '{nombre}' creado correctamente, pero no se pudo enviar el correo a sistemas: {exc}", "warning")
        return redirect(url_for("admin_usuarios"))

    q = (request.args.get("q") or "").strip()
    usuarios_query = admin_users_base_query()
    if q:
        usuarios_query = usuarios_query.filter(
            or_(
                Usuario.nombre.ilike(f"%{q}%"),
                Usuario.nombre_visible.ilike(f"%{q}%"),
            )
        )

    usuarios = usuarios_query.all()
    total_admins = Usuario.query.filter(db.func.upper(Usuario.rol) == "ADMIN").count()
    return render_template(
        "admin_usuarios.html",
        usuarios=usuarios,
        q=q,
        total=len(usuarios),
        total_admins=total_admins,
    )

@app.route("/admin/usuarios/<int:user_id>/editar", methods=["POST"])
@login_required
def admin_usuario_editar(user_id: int):
    if not is_admin_account():
        abort(403)

    usuario = Usuario.query.get_or_404(user_id)
    nombre = (request.form.get("nombre") or "").strip()
    nombre_visible = (request.form.get("nombre_visible") or "").strip()
    correo = (request.form.get("correo") or "").strip()
    telefono = (request.form.get("telefono") or "").strip()
    password = (request.form.get("password") or "").strip()
    rol = normalize_user_role(request.form.get("rol"))
    previous_nombre = usuario.nombre or ""
    previous_nombre_visible = _usuario_nombre_representante(usuario)
    previous_correo = usuario.correo or ""
    previous_rol = usuario.rol or "USER"

    if not nombre:
        flash("El usuario es obligatorio.", "danger")
        return redirect(url_for("admin_usuarios"))
    if not nombre_visible:
        flash("El nombre es obligatorio.", "danger")
        return redirect(url_for("admin_usuarios"))
    if not correo:
        flash("El correo del usuario es obligatorio.", "danger")
        return redirect(url_for("admin_usuarios"))
    try:
        correos_usuario = _parse_email_list(correo)
    except ValueError as exc:
        flash(str(exc), "danger")
        return redirect(url_for("admin_usuarios"))
    if len(correos_usuario) != 1:
        flash("Captura un solo correo para el usuario.", "danger")
        return redirect(url_for("admin_usuarios"))
    correo = correos_usuario[0]
    if telefono and not normalize_whatsapp(telefono):
        flash("El teléfono debe ser mexicano, por ejemplo 56-1003-5643.", "danger")
        return redirect(url_for("admin_usuarios"))

    duplicado = Usuario.query.filter(
        db.func.lower(Usuario.nombre) == nombre.lower(),
        Usuario.id != usuario.id,
    ).first()
    if duplicado:
        flash("Ya existe otro usuario con ese nombre.", "danger")
        return redirect(url_for("admin_usuarios"))

    if usuario.id == current_user.id and rol != "ADMIN":
        admins_restantes = Usuario.query.filter(
            db.func.upper(Usuario.rol) == "ADMIN",
            Usuario.id != usuario.id,
        ).count()
        if admins_restantes == 0:
            flash("No puedes quitar el rol ADMIN al unico administrador del sistema.", "danger")
            return redirect(url_for("admin_usuarios"))

    usuario.nombre = nombre
    usuario.nombre_visible = nombre_visible
    usuario.correo = correo
    usuario.telefono = telefono or None
    usuario.rol = rol
    if password:
        usuario.set_password(password)

    db.session.commit()
    try:
        _send_user_updated_email(usuario, current_user, previous_nombre, previous_nombre_visible, previous_rol, previous_correo, password)
        flash(f"Usuario '{nombre}' actualizado correctamente y notificado a sistemas.", "success")
    except Exception as exc:
        try:
            logger.exception("No se pudo enviar correo de cambio de usuario %s", usuario.id)
        except Exception:
            pass
        flash(f"Usuario '{nombre}' actualizado correctamente, pero no se pudo enviar el correo a sistemas: {exc}", "warning")
    return redirect(url_for("admin_usuarios"))

@app.route("/admin/usuarios/<int:user_id>/eliminar", methods=["POST"])
@login_required
def admin_usuario_eliminar(user_id: int):
    if not is_admin_account():
        abort(403)

    usuario = Usuario.query.get_or_404(user_id)

    if usuario.id == current_user.id:
        flash("No puedes eliminar tu propio usuario mientras tienes la sesion activa.", "danger")
        return redirect(url_for("admin_usuarios"))

    if (usuario.rol or "").upper() == "ADMIN":
        admins_restantes = Usuario.query.filter(
            db.func.upper(Usuario.rol) == "ADMIN",
            Usuario.id != usuario.id,
        ).count()
        if admins_restantes == 0:
            flash("No puedes eliminar al ultimo administrador del sistema.", "danger")
            return redirect(url_for("admin_usuarios"))

    nombre = usuario.nombre
    db.session.delete(usuario)
    db.session.commit()
    flash(f"Usuario '{nombre}' eliminado correctamente.", "success")
    return redirect(url_for("admin_usuarios"))


@app.route("/admin/permisos")
@login_required
def admin_permisos():
    if not is_admin_account():
        abort(403)
    usuarios = admin_users_base_query().all()
    selected_user_id = request.args.get("user_id", type=int)
    usuario_seleccionado = next(
        (usuario for usuario in usuarios if usuario.id == selected_user_id),
        None,
    )
    return render_template(
        "admin_permisos.html",
        title="Permisos por cuenta",
        usuarios=usuarios,
        usuario_seleccionado=usuario_seleccionado,
        permisos_asignados=_usuario_permisos(usuario_seleccionado) if usuario_seleccionado else set(),
        permission_catalog=PERMISSION_CATALOG,
    )


@app.route("/admin/permisos/<int:user_id>", methods=["POST"])
@login_required
def admin_permisos_actualizar(user_id: int):
    if not is_admin_account():
        abort(403)
    usuario = Usuario.query.get_or_404(user_id)
    seleccionados = {
        value for value in request.form.getlist("permisos")
        if value in VALID_PERMISSION_KEYS
    }
    usuario.permisos = json.dumps(sorted(seleccionados), ensure_ascii=False)
    db.session.commit()
    flash(
        f"Permisos de '{usuario.nombre_visible or usuario.nombre}' actualizados: "
        f"{len(seleccionados)} asignado(s).",
        "success",
    )
    return redirect(url_for("admin_permisos", user_id=usuario.id))


# ---------------------------------------------------------
# Ordenes de compra
# ---------------------------------------------------------
ORDEN_COMPRA_ESTATUS = (
    "BORRADOR",
    "ENVIADA",
    "PARCIALMENTE RECIBIDA",
    "RECIBIDA COMPLETA",
    "CANCELADA",
    "FACTURADA",
    "PAGADA",
)
ORDEN_COMPRA_UPLOAD_EXTS = {"pdf", "png", "jpg", "jpeg", "webp"}
SOLICITUD_RECURSO_ESTATUS = ("SOLICITADA", "AUTORIZADA", "RECHAZADA", "ENTREGADA", "CANCELADA")
SOLICITUD_RECURSO_EMAILS = ("sistemas@poliutech.com", "hjaramillo@poliutech.com")
REPORTE_DIARIO_TO_EMAIL = "hjaramillo@poliutech.com"
REPORTE_DIARIO_BCC_EMAIL = "sistemas@poliutech.com"
REPORTE_DIARIO_CUMPLIMIENTO = ("100%", "80-99%", "60-79%", "MENOR A 60%")
REPORTE_DIARIO_ACTIVIDAD_ESTATUS = ("TERMINADA", "EN PROCESO", "PENDIENTE")
REPORTE_DIARIO_SEMAFORO = ("SIN INCIDENCIAS", "RIESGOS IDENTIFICADOS", "REQUIERE INTERVENCION INMEDIATA")


def _parse_date_or_none(raw: str):
    raw = (raw or "").strip()
    if not raw:
        return None
    try:
        return datetime.strptime(raw, "%Y-%m-%d")
    except ValueError:
        return None


def _solicitud_recurso_next_folio() -> str:
    year = now_cdmx_naive().year
    prefix = f"SR-{year}-"
    latest = (
        SolicitudRecurso.query
        .filter(SolicitudRecurso.folio.like(f"{prefix}%"))
        .order_by(SolicitudRecurso.id.desc())
        .first()
    )
    if latest and latest.folio:
        try:
            seq = int(latest.folio.rsplit("-", 1)[-1]) + 1
        except Exception:
            seq = latest.id + 1
    else:
        seq = 1
    return f"{prefix}{seq:04d}"


def _reporte_diario_next_folio() -> str:
    """Genera folios RS sin renombrar el modelo/tabla históricos."""
    year = now_cdmx_naive().year
    prefix = f"RS-{year}-"
    latest = (
        ReporteDiario.query
        .filter(ReporteDiario.folio.like(f"{prefix}%"))
        .order_by(ReporteDiario.id.desc())
        .first()
    )
    if latest and latest.folio:
        try:
            seq = int(latest.folio.rsplit("-", 1)[-1]) + 1
        except Exception:
            seq = latest.id + 1
    else:
        seq = 1
    return f"{prefix}{seq:04d}"


def _reporte_semanal_rango(fecha: datetime) -> tuple[datetime, datetime]:
    """Devuelve el intervalo [lunes, lunes siguiente) de la semana elegida."""
    dia = fecha.replace(hour=0, minute=0, second=0, microsecond=0)
    inicio = dia - timedelta(days=dia.weekday())
    return inicio, inicio + timedelta(days=7)


def _reporte_semanal_periodo(reporte: ReporteDiario) -> str:
    if not reporte.fecha:
        return ""
    inicio = reporte.fecha.replace(hour=0, minute=0, second=0, microsecond=0)
    if reporte.fecha_fin:
        fin = reporte.fecha_fin.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        _, fin_exclusivo = _reporte_semanal_rango(reporte.fecha)
        fin = fin_exclusivo - timedelta(days=1)
    return f"Del {inicio.strftime('%d/%m/%Y')} al {fin.strftime('%d/%m/%Y')}"


def _json_dumps(value) -> str:
    return json.dumps(value or [], ensure_ascii=False)


def _json_loads_list(value: str | None) -> list:
    if not value:
        return []
    try:
        data = json.loads(value)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _reporte_diario_payload(reporte: ReporteDiario) -> dict:
    return {
        "actividades": _json_loads_list(reporte.actividades_json),
        "puntos": _json_loads_list(reporte.puntos_importantes_json),
        "prioridades": _json_loads_list(reporte.prioridades_siguientes_json),
        "tiempos": _json_loads_list(reporte.tiempos_json),
        "riesgos": _json_loads_list(reporte.problemas_riesgos_json),
    }


def _clean_parallel_rows(*columns: list[str]) -> list[tuple[str, ...]]:
    total = max((len(col) for col in columns), default=0)
    rows = []
    for idx in range(total):
        row = tuple((col[idx] if idx < len(col) else "").strip() for col in columns)
        if any(row):
            rows.append(row)
    return rows


def _reporte_diario_from_form(f) -> ReporteDiario:
    fecha = _parse_date_or_none(f.get("fecha_desde") or f.get("fecha")) or now_cdmx_naive()
    fecha_fin = _parse_date_or_none(f.get("fecha_hasta")) or fecha
    colaborador = (f.get("colaborador") or responsable_actual() or "").strip()
    puesto = (f.get("puesto") or "").strip()
    cumplimiento = (f.get("cumplimiento") or "").strip().upper()
    if cumplimiento not in REPORTE_DIARIO_CUMPLIMIENTO:
        cumplimiento = ""
    semaforo = (f.get("semaforo") or "SIN INCIDENCIAS").strip().upper()
    if semaforo not in REPORTE_DIARIO_SEMAFORO:
        semaforo = "SIN INCIDENCIAS"

    actividades = []
    for idx, (actividad, estatus, avance) in enumerate(_clean_parallel_rows(
        f.getlist("actividad[]"),
        f.getlist("actividad_estatus[]"),
        f.getlist("actividad_avance[]"),
    ), start=1):
        estatus = estatus.upper()
        actividades.append({
            "no": idx,
            "actividad": actividad,
            "estatus": estatus if estatus in REPORTE_DIARIO_ACTIVIDAD_ESTATUS else "PENDIENTE",
            "avance": avance,
        })

    puntos = []
    for idx, (prioridad, resultado, impacto) in enumerate(_clean_parallel_rows(
        f.getlist("punto_prioridad[]"),
        f.getlist("punto_resultado[]"),
        f.getlist("punto_impacto[]"),
    ), start=1):
        puntos.append({"no": idx, "prioridad": prioridad, "resultado": resultado, "impacto": impacto})

    prioridades = []
    for idx, (actividad, objetivo) in enumerate(_clean_parallel_rows(
        f.getlist("prioridad_actividad[]"),
        f.getlist("prioridad_objetivo[]"),
    ), start=1):
        prioridades.append({"no": idx, "actividad": actividad, "objetivo": objetivo})

    tiempos = []
    for tipo, horas in _clean_parallel_rows(f.getlist("tiempo_tipo[]"), f.getlist("tiempo_horas[]")):
        tiempos.append({"tipo": tipo, "horas": horas})

    riesgos = []
    for situacion, impacto, apoyo in _clean_parallel_rows(
        f.getlist("riesgo_situacion[]"),
        f.getlist("riesgo_impacto[]"),
        f.getlist("riesgo_apoyo[]"),
    ):
        riesgos.append({"situacion": situacion, "impacto": impacto, "apoyo": apoyo})

    return ReporteDiario(
        folio=_reporte_diario_next_folio(),
        colaborador=colaborador,
        puesto=puesto or None,
        fecha=fecha,
        fecha_fin=fecha_fin,
        hora_envio=now_cdmx_naive(),
        estatus="ENVIADO",
        cumplimiento=cumplimiento or None,
        semaforo=semaforo,
        actividades_json=_json_dumps(actividades),
        puntos_importantes_json=_json_dumps(puntos),
        prioridades_siguientes_json=_json_dumps(prioridades),
        tiempos_json=_json_dumps(tiempos),
        problemas_riesgos_json=_json_dumps(riesgos),
        apoyo_direccion=(f.get("apoyo_direccion") or "").strip() or None,
        observaciones=(f.get("observaciones") or "").strip() or None,
        usuario_id=getattr(current_user, "id", None),
    )


def _reporte_diario_mail_html(reporte: ReporteDiario, detail_url: str) -> str:
    payload = _reporte_diario_payload(reporte)

    def rows(items, cols):
        body = []
        for item in items:
            body.append("<tr>" + "".join(
                f"<td style='padding:9px;border-bottom:1px solid #e5e7eb;vertical-align:top;'>{escape(str(item.get(col, '') or ''))}</td>"
                for col in cols
            ) + "</tr>")
        return "".join(body) or f"<tr><td colspan='{len(cols)}' style='padding:9px;color:#64748b;'>Sin registros.</td></tr>"

    return f"""
    <div style="font-family:Arial,sans-serif;color:#0f172a;max-width:820px;margin:0 auto;">
      <h2 style="margin:0 0 8px;color:#0C3C78;">Reporte semanal de actividades</h2>
      <p style="margin:0 0 18px;color:#475569;"><b>{escape(reporte.folio or str(reporte.id))}</b> enviado por {escape(reporte.colaborador or '')}.</p>
      <table style="width:100%;border-collapse:collapse;margin-bottom:16px;">
        <tr><td style="padding:7px;color:#64748b;font-weight:700;">Colaborador</td><td style="padding:7px;">{escape(reporte.colaborador or '-')}</td></tr>
        <tr><td style="padding:7px;color:#64748b;font-weight:700;">Puesto</td><td style="padding:7px;">{escape(reporte.puesto or '-')}</td></tr>
        <tr><td style="padding:7px;color:#64748b;font-weight:700;">Periodo</td><td style="padding:7px;">{_reporte_semanal_periodo(reporte)}</td></tr>
        <tr><td style="padding:7px;color:#64748b;font-weight:700;">Cumplimiento</td><td style="padding:7px;">{escape(reporte.cumplimiento or '-')}</td></tr>
        <tr><td style="padding:7px;color:#64748b;font-weight:700;">Semaforo</td><td style="padding:7px;font-weight:700;">{escape(reporte.semaforo or '-')}</td></tr>
      </table>
      <h3 style="font-size:16px;color:#0C3C78;">Actividades realizadas</h3>
      <table style="width:100%;border-collapse:collapse;border:1px solid #e5e7eb;margin-bottom:16px;">{rows(payload['actividades'], ['no', 'actividad', 'estatus', 'avance'])}</table>
      <h3 style="font-size:16px;color:#0C3C78;">Puntos importantes de la semana</h3>
      <table style="width:100%;border-collapse:collapse;border:1px solid #e5e7eb;margin-bottom:16px;">{rows(payload['puntos'], ['no', 'prioridad', 'resultado', 'impacto'])}</table>
      <h3 style="font-size:16px;color:#0C3C78;">Prioridades de la siguiente semana</h3>
      <table style="width:100%;border-collapse:collapse;border:1px solid #e5e7eb;margin-bottom:16px;">{rows(payload['prioridades'], ['no', 'actividad', 'objetivo'])}</table>
      <p><b>Apoyo requerido:</b> {escape(reporte.apoyo_direccion or '-')}</p>
      <p><b>Observaciones:</b> {escape(reporte.observaciones or '-')}</p>
      <p style="margin:18px 0;"><a href="{detail_url}" style="background:#0C3C78;color:#fff;text-decoration:none;padding:10px 14px;border-radius:6px;display:inline-block;">Ver reporte</a></p>
    </div>
    """


def _send_reporte_diario_email(reporte: ReporteDiario) -> None:
    recipients = notification_targets("reporte_diario", "email") or _parse_email_list(REPORTE_DIARIO_TO_EMAIL)
    bcc = _parse_email_list(REPORTE_DIARIO_BCC_EMAIL)
    detail_url = url_for("reporte_diario_detalle", reporte_id=reporte.id, _external=True)
    msg = EmailMessage()
    msg["Subject"] = f"Reporte semanal {reporte.folio or reporte.id} - {reporte.colaborador}"
    msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Reporte semanal {reporte.folio or reporte.id}\n"
        f"Colaborador: {reporte.colaborador}\n"
        f"Periodo: {_reporte_semanal_periodo(reporte)}\n"
        f"Cumplimiento: {reporte.cumplimiento or '-'}\n"
        f"Semaforo: {reporte.semaforo or '-'}\n"
        f"Ver: {detail_url}\n"
    )
    msg.add_alternative(_reporte_diario_mail_html(reporte, detail_url), subtype="html")
    _send_smtp_message(msg, to_addrs=[*recipients, *bcc])


def _send_reporte_diario_push_hansel(reporte: ReporteDiario) -> dict[str, int]:
    user_ids = notification_targets("reporte_diario", "push") or _mobile_push_user_ids_for_hansel_only()
    tokens = _mobile_push_tokens_for_users(user_ids)
    if not tokens:
        logger.warning("Push reporte semanal %s: Hjaramillo no tiene token movil activo.", reporte.folio or reporte.id)
    return _send_push_notification(
        tokens,
        title="Nuevo reporte semanal",
        body=f"{reporte.colaborador} - {reporte.semaforo}",
        data={
            "type": "reporte_diario",
            "reporte_id": str(reporte.id),
            "folio": reporte.folio or "",
            "url": url_for("reporte_diario_detalle", reporte_id=reporte.id, _external=True),
        },
        recipient_user_ids=user_ids,
    )


def _notify_reporte_diario_created(reporte: ReporteDiario) -> str | None:
    email_error = None
    try:
        _send_reporte_diario_email(reporte)
    except Exception as exc:
        email_error = str(exc)
        logger.warning("Correo de reporte semanal %s fallo: %s", reporte.folio or reporte.id, exc)
    try:
        _send_reporte_diario_push_hansel(reporte)
    except Exception as exc:
        logger.warning("Push de reporte semanal %s fallo: %s", reporte.folio or reporte.id, exc)
    _send_configured_sms(
        "reporte_diario",
        f"Nuevo reporte semanal {reporte.folio or reporte.id}: {reporte.colaborador} - {reporte.semaforo}",
    )
    return email_error


def _solicitud_recurso_recalcular(solicitud: SolicitudRecurso) -> None:
    total = 0.0
    for partida in solicitud.partidas:
        partida.cantidad = fmt(partida.cantidad or 0)
        partida.importe = fmt(partida.importe or 0)
        row_total = getattr(partida, "total", None)
        if row_total is None or float(row_total or 0) <= 0:
            row_total = partida.cantidad * partida.importe
        partida.total = fmt(row_total)
        total += partida.total
    solicitud.total = fmt(total)
    solicitud.actualizado_en = now_cdmx_naive()


def _solicitud_recurso_can_edit(solicitud: SolicitudRecurso) -> bool:
    """Una solicitud pendiente puede corregirse antes de que produzca movimientos financieros."""
    if (solicitud.estatus or "").strip().upper() != "SOLICITADA":
        return False
    return is_hansel_or_admin() or solicitud.usuario_id == getattr(current_user, "id", None)


def _solicitud_recurso_can_edit_notes(solicitud: SolicitudRecurso) -> bool:
    """Las notas no cambian importes y pueden mantenerse durante todo el seguimiento."""
    return (
        is_hansel_or_admin()
        or has_permission("fondos.gestionar_solicitudes")
        or solicitud.usuario_id == getattr(current_user, "id", None)
    )


def _mobile_push_user_ids_for_hansel_only() -> list[int]:
    hansel_aliases = {"hansel", "hansel alejandro", "hansel angel", "hansel ángel"}
    hansel_emails = {"hjaramillo@poliutech.com"}
    fixed_hansel_ids = {18}
    user_ids: set[int] = set()
    for user in Usuario.query.all():
        user_name = (getattr(user, "nombre", "") or "").strip().lower()
        visible_name = (_mobile_user_responsable(user) or "").strip().lower()
        raw_visible_name = (getattr(user, "nombre_visible", "") or "").strip().lower()
        user_email = (getattr(user, "correo", "") or "").strip().lower()
        identity_parts = {user_name, visible_name, raw_visible_name}
        if (
            user.id in fixed_hansel_ids
            or user_email in hansel_emails
            or any(part in hansel_aliases or part.startswith("hansel ") for part in identity_parts if part)
        ):
            if user.id:
                user_ids.add(user.id)
    if not user_ids:
        logger.warning("Push solicitud de fondos: no se encontro usuario Hansel.")
    return list(user_ids)


def _solicitud_recurso_mail_html(solicitud: SolicitudRecurso, detail_url: str) -> str:
    rows = []
    for idx, partida in enumerate(solicitud.partidas, start=1):
        row_total = getattr(partida, "total", None)
        if row_total is None:
            row_total = float(partida.cantidad or 0) * float(partida.importe or 0)
        rows.append(
            "<tr>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;text-align:right;'>{idx}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;text-align:right;'>{float(partida.cantidad or 0):,.2f}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;'>{escape(partida.concepto or '')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;text-align:right;'>${float(partida.importe or 0):,.2f}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;text-align:right;font-weight:700;'>${float(row_total or 0):,.2f}</td>"
            "</tr>"
        )
    partidas_html = "".join(rows) or "<tr><td colspan='5' style='padding:10px;'>Sin partidas.</td></tr>"
    return f"""
    <div style="font-family:Arial,sans-serif;color:#0f172a;max-width:760px;margin:0 auto;">
      <h2 style="margin:0 0 10px;color:#0C3C78;">Solicitud de fondos</h2>
      <p style="margin:0 0 18px;color:#475569;">Se registro la solicitud <b>{escape(solicitud.folio or str(solicitud.id))}</b>.</p>
      <table style="width:100%;border-collapse:collapse;margin-bottom:18px;">
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Solicitante</td><td style="padding:8px;">{escape(solicitud.solicitante or '-')}</td></tr>
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Proyecto / obra</td><td style="padding:8px;">{escape(solicitud.proyecto or '-')}</td></tr>
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Fecha</td><td style="padding:8px;">{solicitud.fecha.strftime('%d/%m/%Y %H:%M') if solicitud.fecha else ''}</td></tr>
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Total</td><td style="padding:8px;font-weight:700;">${float(solicitud.total or 0):,.2f}</td></tr>
      </table>
      <table style="width:100%;border-collapse:collapse;border:1px solid #e5e7eb;">
        <thead>
          <tr style="background:#f8fafc;">
            <th style="padding:10px;text-align:right;">Partida</th>
            <th style="padding:10px;text-align:right;">Cantidad</th>
            <th style="padding:10px;text-align:left;">Descripcion</th>
            <th style="padding:10px;text-align:right;">Importe</th>
            <th style="padding:10px;text-align:right;">Total</th>
          </tr>
        </thead>
        <tbody>{partidas_html}</tbody>
      </table>
      <p style="margin:18px 0;"> <a href="{detail_url}" style="background:#0C3C78;color:#fff;text-decoration:none;padding:10px 14px;border-radius:6px;display:inline-block;">Ver solicitud</a></p>
      <p style="margin:0;color:#64748b;">{escape(solicitud.notas or '')}</p>
    </div>
    """


def _solicitud_recurso_email_recipients() -> list[str]:
    """Return configured recipients while always keeping the systems mailbox copied."""
    configured = notification_targets("solicitud_fondos", "email")
    recipients = configured or list(SOLICITUD_RECURSO_EMAILS)
    required = "sistemas@poliutech.com"
    if required not in {email.strip().lower() for email in recipients}:
        recipients.append(required)
    return recipients


def _send_solicitud_recurso_email(solicitud: SolicitudRecurso) -> list[str]:
    recipients = _solicitud_recurso_email_recipients()
    detail_url = url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id, _external=True)
    msg = EmailMessage()
    msg["Subject"] = f"Solicitud de fondos {solicitud.folio or solicitud.id}"
    msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Solicitud de fondos {solicitud.folio or solicitud.id}\n"
        f"Solicitante: {solicitud.solicitante or '-'}\n"
        f"Proyecto / obra: {solicitud.proyecto or '-'}\n"
        f"Total: ${float(solicitud.total or 0):,.2f}\n"
        f"Ver: {detail_url}\n"
    )
    msg.add_alternative(_solicitud_recurso_mail_html(solicitud, detail_url), subtype="html")
    _send_smtp_message(msg, to_addrs=recipients)
    return recipients


def _send_solicitud_recurso_push_hansel(solicitud: SolicitudRecurso) -> dict[str, int]:
    user_ids = notification_targets("solicitud_fondos", "push") or _mobile_push_user_ids_for_hansel_only()
    tokens = _mobile_push_tokens_for_users(user_ids)
    if not tokens:
        logger.warning(
            "Push solicitud de fondos %s: Hansel no tiene token movil activo.",
            solicitud.folio or solicitud.id,
        )
    return _send_push_notification(
        tokens,
        title="Solicitud de fondos",
        body=f"{solicitud.folio or solicitud.id} - ${float(solicitud.total or 0):,.2f}",
        data={
            "type": "solicitud_recurso",
            "solicitud_id": str(solicitud.id),
            "folio": solicitud.folio or "",
            "url": url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id, _external=True),
        },
        recipient_user_ids=user_ids,
    )


def _notify_solicitud_recurso_created(solicitud: SolicitudRecurso) -> tuple[list[str], str | None]:
    recipients: list[str] = []
    email_error: str | None = None
    try:
        recipients = _send_solicitud_recurso_email(solicitud)
    except Exception as exc:
        email_error = str(exc)
        logger.warning("Correo de solicitud de fondos %s fallo: %s", solicitud.folio or solicitud.id, exc)

    try:
        _send_solicitud_recurso_push_hansel(solicitud)
    except Exception as exc:
        logger.warning("Push de solicitud de fondos %s fallo: %s", solicitud.folio or solicitud.id, exc)
    _send_configured_sms(
        "solicitud_fondos",
        f"Nueva solicitud de fondos {solicitud.folio or solicitud.id} por ${float(solicitud.total or 0):,.2f}.",
    )
    return recipients, email_error


def _solicitud_recurso_solicitante_user(solicitud: SolicitudRecurso) -> Usuario | None:
    user = getattr(solicitud, "usuario", None)
    if user:
        return user
    user_id = getattr(solicitud, "usuario_id", None)
    if not user_id:
        return None
    return Usuario.query.get(user_id)


def _solicitud_recurso_resultado_mail_html(solicitud: SolicitudRecurso, detail_url: str) -> str:
    estatus = (solicitud.estatus or "").strip().upper()
    aprobada = estatus == "AUTORIZADA"
    titulo = "Solicitud de fondos autorizada" if aprobada else "Solicitud de fondos rechazada"
    color = "#15803d" if aprobada else "#b91c1c"
    mensaje = (
        "Tu solicitud fue autorizada y quedo registrada para seguimiento."
        if aprobada
        else "Tu solicitud fue rechazada. Revisa el detalle para dar seguimiento."
    )
    gasto_html = ""
    motivo = (solicitud.motivo_rechazo or "").strip()
    motivo_html = (
        f"<tr><td style='padding:8px;color:#64748b;font-weight:700;'>Motivo del rechazo</td>"
        f"<td style='padding:8px;color:#991b1b;font-weight:700;'>{escape(motivo)}</td></tr>"
        if not aprobada and motivo else ""
    )
    if aprobada and getattr(solicitud, "gasto_generado", None):
        gasto_html = (
            f"<tr><td style='padding:8px;color:#64748b;font-weight:700;'>Gasto generado</td>"
            f"<td style='padding:8px;'>{escape(solicitud.gasto_generado.folio or str(solicitud.gasto_generado.id))}</td></tr>"
        )
    return f"""
    <div style="font-family:Arial,sans-serif;color:#0f172a;max-width:680px;margin:0 auto;">
      <h2 style="margin:0 0 10px;color:{color};">{titulo}</h2>
      <p style="margin:0 0 18px;color:#475569;">{mensaje}</p>
      <table style="width:100%;border-collapse:collapse;margin-bottom:18px;">
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Folio</td><td style="padding:8px;">{escape(solicitud.folio or str(solicitud.id))}</td></tr>
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Estatus</td><td style="padding:8px;font-weight:700;color:{color};">{escape(estatus)}</td></tr>
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Proyecto / obra</td><td style="padding:8px;">{escape(solicitud.proyecto or '-')}</td></tr>
        <tr><td style="padding:8px;color:#64748b;font-weight:700;">Total</td><td style="padding:8px;font-weight:700;">${float(solicitud.total or 0):,.2f}</td></tr>
        {motivo_html}
        {gasto_html}
      </table>
      <p style="margin:18px 0;"> <a href="{detail_url}" style="background:#0C3C78;color:#fff;text-decoration:none;padding:10px 14px;border-radius:6px;display:inline-block;">Ver solicitud</a></p>
    </div>
    """


def _send_solicitud_recurso_resultado_email(solicitud: SolicitudRecurso) -> None:
    solicitante = _solicitud_recurso_solicitante_user(solicitud)
    recipients = _parse_email_list(getattr(solicitante, "correo", None))
    if not recipients:
        raise ValueError("La solicitud no tiene correo del usuario solicitante.")

    estatus = (solicitud.estatus or "").strip().upper()
    accion = "autorizada" if estatus == "AUTORIZADA" else "rechazada"
    motivo = (solicitud.motivo_rechazo or "").strip()
    motivo_line = f"Motivo del rechazo: {motivo}\n" if estatus == "RECHAZADA" else ""
    detail_url = url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id, _external=True)
    msg = EmailMessage()
    msg["Subject"] = f"Solicitud de fondos {accion} {solicitud.folio or solicitud.id}"
    msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Tu solicitud de fondos {solicitud.folio or solicitud.id} fue {accion}.\n"
        f"Proyecto / obra: {solicitud.proyecto or '-'}\n"
        f"Total: ${float(solicitud.total or 0):,.2f}\n"
        f"{motivo_line}"
        f"Ver: {detail_url}\n"
    )
    msg.add_alternative(_solicitud_recurso_resultado_mail_html(solicitud, detail_url), subtype="html")
    _send_smtp_message(msg, to_addrs=recipients)


def _send_solicitud_recurso_resultado_push(solicitud: SolicitudRecurso) -> dict[str, int]:
    solicitante = _solicitud_recurso_solicitante_user(solicitud)
    user_ids = [solicitante.id] if solicitante and solicitante.id else []
    tokens = _mobile_push_tokens_for_users(user_ids)
    if not tokens:
        logger.warning(
            "Push resultado solicitud de fondos %s: solicitante %s no tiene token movil activo.",
            solicitud.folio or solicitud.id,
            user_ids,
        )
    estatus = (solicitud.estatus or "").strip().upper()
    title = "Solicitud de fondos autorizada" if estatus == "AUTORIZADA" else "Solicitud de fondos rechazada"
    motivo = (solicitud.motivo_rechazo or "").strip()
    body = (f"{solicitud.folio or solicitud.id}: {motivo}" if estatus == "RECHAZADA" and motivo
            else f"{solicitud.folio or solicitud.id} - ${float(solicitud.total or 0):,.2f}")
    return _send_push_notification(
        tokens,
        title=title,
        body=body,
        data={
            "type": "solicitud_recurso_resultado",
            "solicitud_id": str(solicitud.id),
            "folio": solicitud.folio or "",
            "estatus": estatus,
            "motivo_rechazo": motivo,
            "url": url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id, _external=True),
            "target_user_id": str(user_ids[0]) if len(user_ids) == 1 else "",
        },
        recipient_user_ids=user_ids,
    )


def _notify_solicitud_recurso_resultado(solicitud: SolicitudRecurso) -> str | None:
    email_error = None
    try:
        _send_solicitud_recurso_resultado_email(solicitud)
    except Exception as exc:
        email_error = str(exc)
        logger.warning("Correo resultado solicitud de fondos %s fallo: %s", solicitud.folio or solicitud.id, exc)

    try:
        _send_solicitud_recurso_resultado_push(solicitud)
    except Exception as exc:
        logger.warning("Push resultado solicitud de fondos %s fallo: %s", solicitud.folio or solicitud.id, exc)
    _send_configured_sms(
        "solicitud_fondos_resultado",
        f"Solicitud {solicitud.folio or solicitud.id}: {solicitud.estatus or 'actualizada'}.",
    )
    return email_error


def _send_solicitud_recurso_autorizada_finanzas_email(solicitud: SolicitudRecurso) -> None:
    recipients = _finanzas_auth_notify_recipients()
    if not recipients:
        raise ValueError("No hay correos configurados para autorizaciones de finanzas.")

    detail_url = url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id, _external=True)
    gasto_line = ""
    if getattr(solicitud, "gasto_generado", None):
        gasto_line = f"Gasto generado: {solicitud.gasto_generado.folio or solicitud.gasto_generado.id}\n"
    msg = EmailMessage()
    msg["Subject"] = f"Solicitud de fondos autorizada {solicitud.folio or solicitud.id}"
    msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Solicitud de fondos autorizada {solicitud.folio or solicitud.id}\n"
        f"Solicitante: {solicitud.solicitante or '-'}\n"
        f"Proyecto / obra: {solicitud.proyecto or '-'}\n"
        f"Total: ${float(solicitud.total or 0):,.2f}\n"
        f"{gasto_line}"
        f"Ver: {detail_url}\n"
    )
    msg.add_alternative(_solicitud_recurso_resultado_mail_html(solicitud, detail_url), subtype="html")
    _send_smtp_message(msg, to_addrs=recipients)


def _send_solicitud_recurso_autorizada_finanzas_push(solicitud: SolicitudRecurso) -> dict[str, int]:
    user_ids = _mobile_push_user_ids_for_finanzas_auth_notify()
    tokens = _mobile_push_tokens_for_users(user_ids)
    if not tokens:
        logger.warning(
            "Push solicitud de fondos autorizada %s: Mescalera/Miguel sin token movil activo.",
            solicitud.folio or solicitud.id,
        )
    return _send_push_notification(
        tokens,
        title="Solicitud de fondos autorizada",
        body=f"{solicitud.folio or solicitud.id} - ${float(solicitud.total or 0):,.2f}",
        data={
            "type": "solicitud_recurso_autorizada_finanzas",
            "solicitud_id": str(solicitud.id),
            "folio": solicitud.folio or "",
            "estatus": solicitud.estatus or "",
            "url": url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id, _external=True),
            "target_user_ids": ",".join(str(user_id) for user_id in user_ids),
        },
        recipient_user_ids=user_ids,
    )


def _notify_solicitud_recurso_autorizada_finanzas(solicitud: SolicitudRecurso) -> str | None:
    email_error = None
    try:
        _send_solicitud_recurso_autorizada_finanzas_email(solicitud)
    except Exception as exc:
        email_error = str(exc)
        logger.warning("Correo finanzas solicitud de fondos %s fallo: %s", solicitud.folio or solicitud.id, exc)

    try:
        _send_solicitud_recurso_autorizada_finanzas_push(solicitud)
    except Exception as exc:
        logger.warning("Push finanzas solicitud de fondos %s fallo: %s", solicitud.folio or solicitud.id, exc)
    return email_error


FINANZAS_CATEGORIA_CREDITO = "CREDITO_RECIBIDO"
FINANZAS_ESTATUS = ("PENDIENTE", "PARCIAL", "PAGADO", "VENCIDO", "CANCELADO")
GASTOS_ESTATUS = ("PENDIENTE", "EN REVISION", "APROBADO", "RECHAZADO", "REEMBOLSADO")
GASTOS_TIPOS = ("GASTO", "VIATICO", "RECURSO")
GASTOS_AGRUPACIONES = ("PROYECTO", "EVENTO")
GASTOS_UPLOAD_EXTS = {"pdf", "png", "jpg", "jpeg", "webp"}


def _finanzas_next_folio() -> str:
    year = now_cdmx_naive().year
    prefix = f"CRED-{year}-"
    latest = (
        MovimientoFinanciero.query
        .filter(MovimientoFinanciero.folio.like(f"{prefix}%"))
        .order_by(MovimientoFinanciero.id.desc())
        .first()
    )
    if latest and latest.folio:
        try:
            seq = int(latest.folio.rsplit("-", 1)[-1]) + 1
        except Exception:
            seq = latest.id + 1
    else:
        seq = 1
    return f"{prefix}{seq:04d}"


def _finanzas_estatus_real(mov: MovimientoFinanciero) -> str:
    estatus = (mov.estatus or "PENDIENTE").upper()
    if estatus in {"PAGADO", "CANCELADO"}:
        return estatus
    if float(mov.saldo or 0) <= 0:
        return "PAGADO"
    if mov.fecha_vencimiento and mov.fecha_vencimiento.date() < now_cdmx_naive().date():
        return "VENCIDO"
    if float(mov.saldo or 0) < float(mov.monto or 0):
        return "PARCIAL"
    return estatus


def _finanzas_badge_class(estatus: str) -> str:
    return {
        "PAGADO": "success",
        "PARCIAL": "info",
        "VENCIDO": "danger",
        "CANCELADO": "secondary",
    }.get((estatus or "").upper(), "warning")


def _finanzas_category_label(categoria: str) -> str:
    return "Credito recibido" if (categoria or "").upper() == FINANZAS_CATEGORIA_CREDITO else (categoria or "")


def _finanzas_fecha_input(fecha) -> str:
    return fecha.strftime("%Y-%m-%d") if fecha else ""


def _finanzas_dias_restantes(mov: MovimientoFinanciero):
    if not mov.fecha_vencimiento:
        return None
    return (mov.fecha_vencimiento.date() - now_cdmx_naive().date()).days


def _finanzas_pagado(mov: MovimientoFinanciero) -> float:
    return max(0.0, float(mov.monto or 0) - float(mov.saldo or 0))


def _finanzas_porcentaje_pagado(mov: MovimientoFinanciero) -> float:
    monto = float(mov.monto or 0)
    if monto <= 0:
        return 0.0
    return min(100.0, max(0.0, (_finanzas_pagado(mov) / monto) * 100.0))


def _finanzas_porcentaje_tiempo(mov: MovimientoFinanciero) -> float:
    if not mov.fecha or not mov.fecha_vencimiento:
        return 0.0
    inicio = mov.fecha.date()
    fin = mov.fecha_vencimiento.date()
    total = max(1, (fin - inicio).days)
    transcurridos = (now_cdmx_naive().date() - inicio).days
    return min(100.0, max(0.0, (transcurridos / total) * 100.0))


def _finanzas_tiempo_estado(mov: MovimientoFinanciero) -> dict:
    if _finanzas_estatus_real(mov) == "PAGADO":
        return {"texto": "Liquidado", "clase": "primary", "detalle": "Credito pagado"}
    dias = _finanzas_dias_restantes(mov)
    if dias is None:
        return {"texto": "Sin vencimiento", "clase": "secondary", "detalle": ""}
    if dias < 0:
        return {"texto": "Vencido", "clase": "danger", "detalle": f"Hace {abs(dias)} dias"}
    if dias <= 7:
        return {"texto": "Urgente", "clase": "danger", "detalle": f"{dias} dias restantes"}
    if dias <= 30:
        return {"texto": "Por vencer", "clase": "warning", "detalle": f"{dias} dias restantes"}
    return {"texto": "A tiempo", "clase": "success", "detalle": f"{dias} dias restantes"}


def _gastos_next_folio() -> str:
    year = now_cdmx_naive().year
    prefix = f"GAS-{year}-"
    latest = (
        ComprobacionGasto.query
        .filter(ComprobacionGasto.folio.like(f"{prefix}%"))
        .order_by(ComprobacionGasto.id.desc())
        .first()
    )
    if latest and latest.folio:
        try:
            seq = int(latest.folio.rsplit("-", 1)[-1]) + 1
        except Exception:
            seq = latest.id + 1
    else:
        seq = 1
    return f"{prefix}{seq:04d}"


def _solicitud_recurso_gasto_referencia(solicitud: SolicitudRecurso) -> str:
    return f"SR:{solicitud.folio or solicitud.id}"


def _solicitud_recurso_concepto_gasto(solicitud: SolicitudRecurso) -> str:
    conceptos = []
    for idx, partida in enumerate(solicitud.partidas, start=1):
        cantidad = float(partida.cantidad or 0)
        conceptos.append(f"{idx}. {cantidad:,.2f} x {partida.concepto}")
    return "Solicitud de fondos " + (solicitud.folio or f"#{solicitud.id}") + (": " + "; ".join(conceptos) if conceptos else "")


def _solicitud_recurso_registrar_gasto(solicitud: SolicitudRecurso) -> ComprobacionGasto:
    _solicitud_recurso_recalcular(solicitud)
    referencia = _solicitud_recurso_gasto_referencia(solicitud)
    gasto = None
    if getattr(solicitud, "gasto_generado_id", None):
        gasto = ComprobacionGasto.query.get(solicitud.gasto_generado_id)
    if gasto is None:
        gasto = ComprobacionGasto.query.filter_by(referencia=referencia).first()

    now = now_cdmx_naive()
    if gasto is None:
        gasto = ComprobacionGasto(
            folio=_gastos_next_folio(),
            fecha_registro=now,
            creado_en=now,
        )
        db.session.add(gasto)

    gasto.tipo_agrupacion = "PROYECTO"
    gasto.proyecto = (solicitud.nombre or solicitud.proyecto or "").strip() or None
    gasto.evento = None
    gasto.tipo_gasto = "RECURSO"
    gasto.estatus = "APROBADO"
    gasto.proveedor = "Solicitud de dinero aprobada"
    gasto.concepto = _solicitud_recurso_concepto_gasto(solicitud)[:260]
    gasto.referencia = referencia
    gasto.solicitud_recurso_id = solicitud.id
    gasto.fecha_comprobante = solicitud.fecha or now
    gasto.subtotal = fmt(solicitud.total or 0)
    gasto.iva = 0.0
    gasto.total = fmt(solicitud.total or 0)
    gasto.moneda = "MXN"
    gasto.metodo_pago = None
    gasto.notas = (f"Generado automaticamente al autorizar {solicitud.folio or solicitud.id}. " + (solicitud.notas or "")).strip()
    gasto.ai_confianza = 0
    gasto.ai_resultado = None
    gasto.responsable = (solicitud.solicitante or "").strip() or responsable_actual() or None
    gasto.usuario_id = solicitud.usuario_id or getattr(current_user, "id", None)
    gasto.actualizado_en = now
    db.session.flush()

    solicitud.gasto_generado_id = gasto.id
    solicitud.gasto_generado_en = solicitud.gasto_generado_en or now
    return gasto


def _gastos_badge_class(estatus: str) -> str:
    return {
        "APROBADO": "success",
        "REEMBOLSADO": "primary",
        "RECHAZADO": "danger",
        "EN REVISION": "info",
    }.get((estatus or "").upper(), "warning")


def _gastos_status_row_class(estatus: str) -> str:
    return {
        "APROBADO": "gasto-row-aprobado",
        "RECHAZADO": "gasto-row-rechazado",
        "EN REVISION": "gasto-row-revision",
        "PENDIENTE": "gasto-row-revision",
        "REEMBOLSADO": "gasto-row-reembolsado",
    }.get((estatus or "").upper(), "")


def _gastos_es_recurso(gasto: "ComprobacionGasto") -> bool:
    tipo = (getattr(gasto, "tipo_gasto", "") or "").strip().upper()
    return tipo == "RECURSO"


def _gastos_monto_saldo(gasto: "ComprobacionGasto") -> float:
    if (gasto.estatus or "").upper() == "RECHAZADO":
        return 0.0
    total = float(gasto.total or 0)
    return total if _gastos_es_recurso(gasto) else -total


def _estado_cuenta_user_label(user: Usuario | None, fallback: str = "") -> str:
    if user:
        label = _usuario_nombre_representante(user)
        if label:
            return label
        if getattr(user, "correo", None):
            return user.correo
        return f"Usuario {user.id}"
    return (fallback or "").strip() or "Sin usuario"


def _estado_cuenta_user_key(user: Usuario | None, fallback: str = "") -> str:
    if user and user.id:
        return f"u-{user.id}"
    value = re.sub(r"[^a-z0-9]+", "-", (fallback or "sin-usuario").strip().lower()).strip("-")
    return f"r-{value or 'sin-usuario'}"


def _estado_cuenta_user_from_responsable(nombre: str) -> Usuario | None:
    nombre_l = (nombre or "").strip().lower()
    if not nombre_l:
        return None
    return Usuario.query.filter(
        or_(
            db.func.lower(Usuario.nombre) == nombre_l,
            db.func.lower(db.func.coalesce(Usuario.nombre_visible, "")) == nombre_l,
        )
    ).first()


def _estado_cuenta_user_for_gasto(gasto: "ComprobacionGasto") -> tuple[Usuario | None, str]:
    solicitud = getattr(gasto, "solicitud_recurso", None)
    if solicitud and getattr(solicitud, "usuario", None):
        return solicitud.usuario, solicitud.solicitante or gasto.responsable or ""
    if getattr(gasto, "usuario", None):
        return gasto.usuario, gasto.responsable or ""
    user = _estado_cuenta_user_from_responsable(gasto.responsable or "")
    return user, gasto.responsable or ""


def _estado_cuenta_new_bucket(user: Usuario | None, fallback: str = "") -> dict:
    label = _estado_cuenta_user_label(user, fallback)
    return {
        "key": _estado_cuenta_user_key(user, fallback or label),
        "usuario": user,
        "nombre": label,
        "correo": getattr(user, "correo", "") if user else "",
        "enviado": 0.0,
        "comprobado": 0.0,
        "saldo": 0.0,
        "recursos_count": 0,
        "comprobaciones_count": 0,
        "ultimo": None,
        "movimientos": [],
    }


def _estado_cuenta_recursos_data(user_key: str | None = None) -> list[dict]:
    buckets: dict[str, dict] = {}

    solicitudes = (
        SolicitudRecurso.query
        .filter(SolicitudRecurso.estatus == "AUTORIZADA")
        .order_by(SolicitudRecurso.fecha.asc(), SolicitudRecurso.id.asc())
        .all()
    )
    for solicitud in solicitudes:
        user = getattr(solicitud, "usuario", None)
        fallback = solicitud.solicitante or ""
        key = _estado_cuenta_user_key(user, fallback)
        bucket = buckets.setdefault(key, _estado_cuenta_new_bucket(user, fallback))
        monto = float(solicitud.total or 0)
        fecha = solicitud.gasto_generado_en or solicitud.actualizado_en or solicitud.fecha
        bucket["enviado"] += monto
        bucket["recursos_count"] += 1
        bucket["ultimo"] = max([d for d in [bucket["ultimo"], fecha] if d], default=None)
        bucket["movimientos"].append({
            "fecha": fecha,
            "tipo": "FONDO AUTORIZADO",
            "folio": solicitud.folio or f"#{solicitud.id}",
            "concepto": solicitud.proyecto or "Solicitud de fondos",
            "referencia": solicitud.gasto_generado.folio if getattr(solicitud, "gasto_generado", None) else "",
            "estatus": solicitud.estatus,
            "monto_enviado": monto,
            "monto_comprobado": 0.0,
            "saldo_delta": monto,
            "url": url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id),
        })

    comprobaciones = (
        ComprobacionGasto.query
        .filter(
            ComprobacionGasto.estatus.in_(("APROBADO", "REEMBOLSADO")),
            ComprobacionGasto.tipo_gasto != "RECURSO",
        )
        .order_by(ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
        .all()
    )
    for gasto in comprobaciones:
        user, fallback = _estado_cuenta_user_for_gasto(gasto)
        key = _estado_cuenta_user_key(user, fallback)
        bucket = buckets.setdefault(key, _estado_cuenta_new_bucket(user, fallback))
        monto = float(gasto.total or 0)
        fecha = gasto.fecha_comprobante or gasto.actualizado_en or gasto.fecha_registro
        bucket["comprobado"] += monto
        bucket["comprobaciones_count"] += 1
        bucket["ultimo"] = max([d for d in [bucket["ultimo"], fecha] if d], default=None)
        bucket["movimientos"].append({
            "fecha": fecha,
            "tipo": f"{gasto.tipo_gasto or 'GASTO'} COMPROBADO",
            "folio": gasto.folio or f"#{gasto.id}",
            "concepto": gasto.concepto or "",
            "referencia": gasto.proyecto or gasto.evento or gasto.referencia or "",
            "estatus": gasto.estatus,
            "monto_enviado": 0.0,
            "monto_comprobado": monto,
            "saldo_delta": -monto,
            "url": url_for("gastos_viaticos_detalle", gasto_id=gasto.id),
        })

    for bucket in buckets.values():
        bucket["enviado"] = fmt(bucket["enviado"])
        bucket["comprobado"] = fmt(bucket["comprobado"])
        bucket["saldo"] = fmt(bucket["enviado"] - bucket["comprobado"])
        bucket["movimientos"].sort(key=lambda item: (item["fecha"] or datetime.min, item["folio"]))
        saldo = 0.0
        for mov in bucket["movimientos"]:
            saldo = fmt(saldo + float(mov["saldo_delta"] or 0))
            mov["saldo"] = saldo

    rows = sorted(buckets.values(), key=lambda item: (float(item["saldo"] or 0), item["nombre"]), reverse=True)
    if user_key:
        rows = [item for item in rows if item["key"] == user_key]
    return rows


def _solicitudes_recurso_saldos(comprobaciones: list["ComprobacionGasto"]) -> list[dict]:
    by_id: dict[int, dict] = {}
    for solicitud in (
        SolicitudRecurso.query
        .filter(SolicitudRecurso.estatus == "AUTORIZADA")
        .order_by(SolicitudRecurso.fecha.desc(), SolicitudRecurso.id.desc())
        .all()
    ):
        if not solicitud.id:
            continue
        by_id[solicitud.id] = {
            "id": solicitud.id,
            "folio": solicitud.folio or f"#{solicitud.id}",
            "nombre": (solicitud.nombre or "").strip() or solicitud.folio or f"Solicitud {solicitud.id}",
            "proyecto": (solicitud.proyecto or "").strip() or "Sin proyecto",
            "solicitante": solicitud.solicitante or "",
            "aprobado": float(solicitud.total or 0),
            "comprobado": 0.0,
            "pendiente_revision": 0.0,
            "saldo": float(solicitud.total or 0),
            "movimientos": 0,
            "partidas": [
                {
                    "cantidad": float(partida.cantidad or 0),
                    "concepto": partida.concepto or "",
                    "importe": float(partida.importe or 0),
                    "total": float(partida.total or 0),
                }
                for partida in (solicitud.partidas or [])
            ],
        }

    for gasto in comprobaciones:
        solicitud_id = getattr(gasto, "solicitud_recurso_id", None)
        if not solicitud_id and (gasto.referencia or "").startswith("SR:"):
            folio = (gasto.referencia or "")[3:]
            solicitud = SolicitudRecurso.query.filter_by(folio=folio).first()
            solicitud_id = solicitud.id if solicitud else None
        if not solicitud_id or solicitud_id not in by_id or _gastos_es_recurso(gasto):
            continue
        by_id[solicitud_id]["movimientos"] += 1
        if (gasto.estatus or "") == "RECHAZADO":
            continue
        by_id[solicitud_id]["comprobado"] += float(gasto.total or 0)
        by_id[solicitud_id]["saldo"] -= float(gasto.total or 0)
        if (gasto.estatus or "") in {"PENDIENTE", "EN REVISION"}:
            by_id[solicitud_id]["pendiente_revision"] += float(gasto.total or 0)

    return list(by_id.values())


def _gastos_user_scope_filter():
    if _gastos_can_view_all():
        return None
    current_user_id = getattr(current_user, "id", None)
    responsable = responsable_actual()
    filters = []
    if current_user_id:
        filters.append(ComprobacionGasto.usuario_id == current_user_id)
    if responsable:
        filters.append(ComprobacionGasto.responsable == responsable)
    if not filters:
        return ComprobacionGasto.id == -1
    return or_(*filters)


def _gastos_apply_user_scope(query):
    scope = _gastos_user_scope_filter()
    if scope is not None:
        query = query.filter(scope)
    return query


def _gasto_can_manage(gasto: "ComprobacionGasto") -> bool:
    if has_permission("gastos.gestionar_todos"):
        return True
    current_user_id = getattr(current_user, "id", None)
    if current_user_id and gasto.usuario_id == current_user_id:
        return True
    responsable = responsable_actual()
    if responsable and (gasto.responsable or "") == responsable:
        return True
    return False


def require_gasto_owner_or_admin(gasto: "ComprobacionGasto") -> None:
    if _gasto_can_manage(gasto):
        return
    abort(403)


def require_gastos_admin() -> None:
    """Restringe las acciones destructivas de gastos al rol ADMIN."""
    if not is_admin():
        abort(403)


def require_gasto_view_access(gasto: "ComprobacionGasto") -> None:
    if _gastos_can_view_all():
        return
    require_gasto_owner_or_admin(gasto)


def _gastos_file_ext(filename: str) -> str:
    return (filename or "").rsplit(".", 1)[-1].lower() if "." in (filename or "") else ""


def _upload_storage_path(relative_path: str) -> Path:
    """Resuelve una ruta guardada en DB dentro del almacén persistente."""
    normalized = str(relative_path or "").replace("\\", "/").lstrip("/")
    if normalized == "uploads":
        normalized = ""
    elif normalized.startswith("uploads/"):
        normalized = normalized[len("uploads/"):]
    candidate = (UPLOAD_STORAGE_ROOT / normalized).resolve()
    root = UPLOAD_STORAGE_ROOT.resolve()
    if candidate != root and root not in candidate.parents:
        abort(404)
    return candidate


def _gastos_save_upload(uploaded, comprobacion_id: int) -> ComprobacionAdjunto | None:
    if not uploaded or not (uploaded.filename or "").strip():
        return None
    ext = _gastos_file_ext(uploaded.filename)
    if ext not in GASTOS_UPLOAD_EXTS:
        raise ValueError("Adjunta un PDF o imagen valida: pdf, png, jpg, jpeg o webp.")

    upload_dir = UPLOAD_STORAGE_ROOT / "gastos_viaticos" / str(comprobacion_id)
    upload_dir.mkdir(parents=True, exist_ok=True)
    original = secure_filename(uploaded.filename) or f"comprobante.{ext}"
    stem = Path(original).stem[:80] or "comprobante"
    filename = f"{datetime.utcnow().strftime('%Y%m%d%H%M%S%f')}_{stem}.{ext}"
    disk_path = upload_dir / filename
    uploaded.save(disk_path)
    rel_path = f"uploads/gastos_viaticos/{comprobacion_id}/{filename}"
    return ComprobacionAdjunto(
        comprobacion_id=comprobacion_id,
        nombre_original=uploaded.filename,
        nombre_archivo=filename,
        ruta=rel_path,
        mime_type=uploaded.mimetype or mimetypes.guess_type(uploaded.filename)[0],
        tamano=disk_path.stat().st_size if disk_path.exists() else 0,
    )


def _gastos_pdf_text(file_bytes: bytes) -> str:
    try:
        import pdfplumber
        text_parts: list[str] = []
        with pdfplumber.open(io.BytesIO(file_bytes)) as pdf:
            for page in pdf.pages[:4]:
                text_parts.append(page.extract_text() or "")
        return "\n".join(text_parts).strip()
    except Exception:
        return ""


def _gastos_pdf_first_page_png(file_bytes: bytes) -> bytes:
    try:
        import pypdfium2 as pdfium
        pdf = pdfium.PdfDocument(file_bytes)
        if len(pdf) <= 0:
            return b""
        page = pdf[0]
        bitmap = page.render(scale=2.0)
        pil_image = bitmap.to_pil()
        out = io.BytesIO()
        pil_image.save(out, format="PNG")
        return out.getvalue()
    except Exception:
        return b""


def _gastos_parse_json(raw: str) -> dict:
    raw = (raw or "").strip()
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except Exception:
        match = re.search(r"\{.*\}", raw, re.S)
        if match:
            try:
                return json.loads(match.group(0))
            except Exception:
                return {}
    return {}


def _gastos_guess_concepts_from_text(text: str) -> list[str]:
    skip_words = (
        "total", "subtotal", "iva", "importe", "cambio", "efectivo", "tarjeta",
        "rfc", "uuid", "folio", "factura", "ticket", "fecha", "hora", "cajero",
        "cliente", "regimen", "lugar", "expedicion", "metodo", "pago", "moneda",
    )
    concepts: list[str] = []
    for raw_line in (text or "").splitlines():
        line = re.sub(r"\s+", " ", raw_line or "").strip(" -:\t")
        if not line or len(line) < 4 or len(line) > 120:
            continue
        norm = line.lower()
        if any(word in norm for word in skip_words):
            continue
        if not re.search(r"[a-zA-ZáéíóúÁÉÍÓÚñÑ]", line):
            continue
        if re.fullmatch(r"[\d\s,.$%/:-]+", line):
            continue
        if re.search(r"\b\d{2,4}[-/]\d{1,2}[-/]\d{1,2}\b", line):
            continue
        cleaned = re.sub(r"\s+\$?\d{1,3}(?:,\d{3})*(?:\.\d{2})\s*$", "", line).strip(" -:")
        if len(cleaned) < 4:
            continue
        if cleaned.lower() in {item.lower() for item in concepts}:
            continue
        concepts.append(cleaned[:100])
        if len(concepts) >= 8:
            break
    return concepts


def _gastos_heuristic_extract(text: str) -> dict:
    amounts = []
    for match in re.finditer(r"(?:\$|MXN|M\.N\.)?\s*([0-9]{1,3}(?:,[0-9]{3})*(?:\.[0-9]{2})|[0-9]+(?:\.[0-9]{2}))", text or "", re.I):
        amounts.append(parse_float(match.group(1), 0))
    amounts = [a for a in amounts if a > 0]

    date_value = ""
    date_match = re.search(r"\b(\d{4}[-/]\d{1,2}[-/]\d{1,2}|\d{1,2}[-/]\d{1,2}[-/]\d{2,4})\b", text or "")
    if date_match:
        raw = date_match.group(1).replace("/", "-")
        for fmt_date in ("%Y-%m-%d", "%d-%m-%Y", "%d-%m-%y"):
            try:
                date_value = datetime.strptime(raw, fmt_date).strftime("%Y-%m-%d")
                break
            except ValueError:
                continue

    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    total = max(amounts) if amounts else 0.0
    iva = round(total * 0.16 / 1.16, 2) if total else 0.0
    subtotal = round(total - iva, 2) if total else 0.0
    concepts = _gastos_guess_concepts_from_text(text)
    concept_text = "; ".join(concepts) if concepts else "Comprobante de gasto"
    return {
        "proveedor": lines[0][:160] if lines else "",
        "concepto": concept_text[:260],
        "conceptos": concepts or ["Comprobante de gasto"],
        "referencia": "",
        "fecha_comprobante": date_value,
        "subtotal": subtotal,
        "iva": iva,
        "total": total,
        "moneda": "MXN",
        "metodo_pago": "",
        "tipo_gasto": "GASTO",
        "confianza": 0.45 if total or date_value else 0.0,
        "observaciones": "Extraccion automatica basica; revisa y ajusta los campos.",
    }


def _gastos_ai_extract(file_bytes: bytes, filename: str, mime_type: str, text: str = "") -> dict:
    prompt = (
        "Extrae datos de un comprobante de gastos o viaticos en Mexico. "
        "Responde solo JSON valido con estas llaves: proveedor, concepto, conceptos, referencia, "
        "fecha_comprobante en formato YYYY-MM-DD, subtotal, iva, total, moneda, metodo_pago, "
        "tipo_gasto como GASTO o VIATICO, confianza de 0 a 1, observaciones. "
        "conceptos debe ser una lista con cada concepto comprado o consumido detectado en el ticket/PDF, "
        "por ejemplo alimentos, gasolina, hospedaje o cada partida visible. No uses solo una categoria generica "
        "si hay articulos o partidas visibles. "
        "Si un dato no existe usa cadena vacia o 0."
    )
    if not OPENAI_API_KEY:
        return _gastos_heuristic_extract(text)

    headers = {"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"}
    content = [{"type": "text", "text": prompt}]
    if text:
        content.append({"type": "text", "text": f"Texto extraido del PDF:\n{text[:12000]}"})
    elif (mime_type or "").startswith("image/"):
        b64 = base64.b64encode(file_bytes).decode("ascii")
        content.append({"type": "image_url", "image_url": {"url": f"data:{mime_type};base64,{b64}"}})
    elif (mime_type or "").lower() == "application/pdf":
        png_bytes = _gastos_pdf_first_page_png(file_bytes)
        if not png_bytes:
            return _gastos_heuristic_extract(text)
        b64 = base64.b64encode(png_bytes).decode("ascii")
        content.append({"type": "image_url", "image_url": {"url": f"data:image/png;base64,{b64}"}})
    else:
        return _gastos_heuristic_extract(text)

    payload = {
        "model": os.getenv("OPENAI_RECEIPT_MODEL", "gpt-4o-mini"),
        "messages": [{"role": "user", "content": content}],
        "temperature": 0,
        "response_format": {"type": "json_object"},
    }
    resp = requests.post("https://api.openai.com/v1/chat/completions", headers=headers, json=payload, timeout=60)
    if resp.status_code >= 400:
        raise RuntimeError(resp.text[:500])
    message = ((resp.json().get("choices") or [{}])[0].get("message") or {}).get("content") or "{}"
    data = _gastos_parse_json(message)
    fallback = _gastos_heuristic_extract(text)
    fallback.update({k: v for k, v in data.items() if v not in (None, "", [], {})})
    return fallback


def _gastos_normalize_ai(data: dict) -> dict:
    data = data or {}
    conceptos_raw = data.get("conceptos")
    conceptos = []
    if isinstance(conceptos_raw, list):
        conceptos = [str(item).strip() for item in conceptos_raw if str(item or "").strip()]
    elif conceptos_raw:
        conceptos = [str(conceptos_raw).strip()]
    concepto_text = "; ".join(conceptos) or str(data.get("concepto") or "Comprobante de gasto")
    normalized = {
        "proveedor": str(data.get("proveedor") or "")[:180],
        "concepto": concepto_text[:260],
        "conceptos": conceptos[:20],
        "referencia": str(data.get("referencia") or "")[:120],
        "fecha_comprobante": str(data.get("fecha_comprobante") or "")[:10],
        "subtotal": fmt(parse_float(data.get("subtotal"), 0)),
        "iva": fmt(parse_float(data.get("iva"), 0)),
        "total": fmt(parse_float(data.get("total"), 0)),
        "moneda": (str(data.get("moneda") or "MXN").upper()[:10] or "MXN"),
        "metodo_pago": str(data.get("metodo_pago") or "")[:80],
        "tipo_gasto": (str(data.get("tipo_gasto") or "GASTO").upper()[:20] or "GASTO"),
        "confianza": min(1.0, max(0.0, parse_float(data.get("confianza"), 0))),
        "observaciones": str(data.get("observaciones") or "")[:500],
    }
    if normalized["tipo_gasto"] not in GASTOS_TIPOS:
        normalized["tipo_gasto"] = "GASTO"
    if not normalized["subtotal"] and normalized["total"] and normalized["iva"]:
        normalized["subtotal"] = fmt(normalized["total"] - normalized["iva"])
    return normalized


def _gastos_redirect():
    return redirect(request.referrer or url_for("gastos_viaticos_index"))


def _gastos_review_serializer() -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(app.secret_key, salt="gastos-viaticos-review")


def _gastos_review_token(gasto: "ComprobacionGasto", action: str = "view") -> str:
    return _gastos_review_serializer().dumps({"gasto_id": gasto.id, "action": action})


def _gastos_group_review_token(gastos: list["ComprobacionGasto"], action: str = "view") -> str:
    ids = [int(gasto.id) for gasto in gastos if getattr(gasto, "id", None)]
    return _gastos_review_serializer().dumps({"gasto_ids": ids, "action": action})


def _gastos_load_from_token(gasto_id: int, token: str, action: str = "view") -> "ComprobacionGasto":
    try:
        payload = _gastos_review_serializer().loads(token or "", max_age=60 * 60 * 24 * 45)
    except (BadSignature, SignatureExpired):
        abort(403)
    if int(payload.get("gasto_id") or 0) != int(gasto_id):
        abort(403)
    token_action = (payload.get("action") or "").strip()
    if action == "approve":
        if token_action != "approve":
            abort(403)
    elif token_action not in {action, "approve"}:
        abort(403)
    return ComprobacionGasto.query.get_or_404(gasto_id)


def _gastos_load_group_from_token(token: str, action: str = "view") -> list["ComprobacionGasto"]:
    try:
        payload = _gastos_review_serializer().loads(token or "", max_age=60 * 60 * 24 * 45)
    except (BadSignature, SignatureExpired):
        abort(403)
    ids = [int(item) for item in (payload.get("gasto_ids") or []) if str(item).isdigit()]
    if not ids:
        abort(403)
    token_action = (payload.get("action") or "").strip()
    if action == "approve":
        if token_action != "approve":
            abort(403)
    elif token_action not in {action, "approve"}:
        abort(403)
    gastos = (
        ComprobacionGasto.query
        .filter(ComprobacionGasto.id.in_(ids))
        .order_by(ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
        .all()
    )
    by_id = {gasto.id: gasto for gasto in gastos}
    return [by_id[item_id] for item_id in ids if item_id in by_id]


def _gastos_fecha_base(gasto: "ComprobacionGasto") -> datetime:
    return gasto.fecha_comprobante or gasto.fecha_registro or gasto.creado_en or now_cdmx_naive()


def _gastos_fecha_key(gasto: "ComprobacionGasto") -> str:
    return _gastos_fecha_base(gasto).strftime("%Y-%m-%d")


def _gastos_group_name(gasto: "ComprobacionGasto") -> str:
    if (gasto.tipo_agrupacion or "").upper() == "PROYECTO":
        return (gasto.proyecto or "").strip() or "Sin proyecto"
    return (gasto.evento or "").strip() or "Sin evento"


def _gastos_group_query(tipo_agrupacion: str, grupo: str, fecha: str, responsable: str):
    fecha_dt = _parse_date_or_none(fecha)
    if not fecha_dt:
        abort(400)
    tipo_agrupacion = (tipo_agrupacion or "").strip().upper()
    if tipo_agrupacion not in GASTOS_AGRUPACIONES:
        abort(400)
    field = ComprobacionGasto.proyecto if tipo_agrupacion == "PROYECTO" else ComprobacionGasto.evento
    query = _gastos_apply_user_scope(ComprobacionGasto.query).filter(
        ComprobacionGasto.tipo_agrupacion == tipo_agrupacion,
        ComprobacionGasto.estatus == "PENDIENTE",
        ComprobacionGasto.tipo_gasto != "RECURSO",
        field == (grupo or "").strip(),
    )
    if (responsable or "").strip():
        query = query.filter(ComprobacionGasto.responsable == responsable.strip())
    else:
        query = query.filter(or_(ComprobacionGasto.responsable.is_(None), ComprobacionGasto.responsable == ""))
    next_day = fecha_dt + timedelta(days=1)
    return query.filter(or_(
        and_(ComprobacionGasto.fecha_comprobante >= fecha_dt, ComprobacionGasto.fecha_comprobante < next_day),
        and_(ComprobacionGasto.fecha_comprobante.is_(None), ComprobacionGasto.fecha_registro >= fecha_dt, ComprobacionGasto.fecha_registro < next_day),
    ))


def _gastos_group_all_query(tipo_agrupacion: str, grupo: str, fecha: str, responsable: str):
    fecha_dt = _parse_date_or_none(fecha)
    if not fecha_dt:
        abort(400)
    tipo_agrupacion = (tipo_agrupacion or "").strip().upper()
    if tipo_agrupacion not in GASTOS_AGRUPACIONES:
        abort(400)
    field = ComprobacionGasto.proyecto if tipo_agrupacion == "PROYECTO" else ComprobacionGasto.evento
    query = _gastos_apply_user_scope(ComprobacionGasto.query).filter(
        ComprobacionGasto.tipo_agrupacion == tipo_agrupacion,
        field == (grupo or "").strip(),
    )
    if (responsable or "").strip():
        query = query.filter(ComprobacionGasto.responsable == responsable.strip())
    else:
        query = query.filter(or_(ComprobacionGasto.responsable.is_(None), ComprobacionGasto.responsable == ""))
    next_day = fecha_dt + timedelta(days=1)
    return query.filter(or_(
        and_(ComprobacionGasto.fecha_comprobante >= fecha_dt, ComprobacionGasto.fecha_comprobante < next_day),
        and_(ComprobacionGasto.fecha_comprobante.is_(None), ComprobacionGasto.fecha_registro >= fecha_dt, ComprobacionGasto.fecha_registro < next_day),
    ))


def _gastos_mail_html(gasto: "ComprobacionGasto", view_url: str, approve_url: str) -> str:
    concepto = escape(gasto.concepto or "")
    proveedor = escape(gasto.proveedor or "Sin proveedor")
    folio = escape(gasto.folio or f"#{gasto.id}")
    responsable = escape(gasto.responsable or "Sin responsable")
    total = f"${float(gasto.total or 0):,.2f} {escape(gasto.moneda or 'MXN')}"
    grupo = escape((gasto.proyecto if gasto.tipo_agrupacion == "PROYECTO" else gasto.evento) or "Sin grupo")
    fecha = escape(gasto.fecha_comprobante.strftime("%d/%m/%Y") if gasto.fecha_comprobante else "Sin fecha")
    referencia = escape(gasto.referencia or "Sin referencia")
    button_base = (
        "display:inline-block;min-width:156px;text-align:center;padding:15px 24px;"
        "border-radius:8px;text-decoration:none;font-weight:700;font-size:16px;"
        "letter-spacing:.2px;margin:0 8px 10px 0;"
    )
    return f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:760px;margin:0 auto;padding:30px 16px;">
          <div style="background:#ffffff;border:1px solid #d9e2ec;border-radius:10px;overflow:hidden;box-shadow:0 8px 24px rgba(15,45,80,.08);">
            <div style="background:#0C3C78;color:#ffffff;padding:22px 26px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;opacity:.9;">MAR · Poliutech</div>
              <div style="font-size:23px;font-weight:800;margin-top:5px;">Comprobante pendiente de revision</div>
              <div style="font-size:14px;opacity:.92;margin-top:6px;">Gastos y viaticos</div>
            </div>
            <div style="padding:26px;">
              <p style="margin:0 0 20px 0;font-size:15px;color:#475569;">Se registro un comprobante y requiere validacion administrativa.</p>

              <div style="border:1px solid #dbe4ef;border-radius:10px;overflow:hidden;margin-bottom:22px;">
                <div style="background:#f8fafc;padding:14px 18px;border-bottom:1px solid #dbe4ef;">
                  <div style="font-size:12px;text-transform:uppercase;letter-spacing:.7px;color:#64748b;font-weight:700;">Folio</div>
                  <div style="font-size:20px;font-weight:800;color:#0C3C78;margin-top:2px;">{folio}</div>
                </div>
                <table style="border-collapse:collapse;width:100%;background:#ffffff;">
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;width:34%;color:#64748b;font-weight:700;">Proveedor</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;font-weight:600;">{proveedor}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Concepto(s)</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;">{concepto}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Grupo</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;">{grupo}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Quien hizo la compra</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;">{responsable}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#64748b;font-weight:700;">Fecha</td>
                    <td style="padding:13px 16px;border-bottom:1px solid #edf2f7;color:#111827;">{fecha}</td>
                  </tr>
                  <tr>
                    <td style="padding:13px 16px;color:#64748b;font-weight:700;">Referencia</td>
                    <td style="padding:13px 16px;color:#111827;">{referencia}</td>
                  </tr>
                </table>
              </div>

              <div style="background:#f0f7ff;border:1px solid #cfe3ff;border-radius:10px;padding:16px 18px;margin-bottom:24px;">
                <div style="font-size:12px;text-transform:uppercase;letter-spacing:.7px;color:#0C3C78;font-weight:800;">Total del comprobante</div>
                <div style="font-size:30px;font-weight:900;color:#0C3C78;margin-top:3px;">{total}</div>
              </div>

              <div style="margin-top:4px;">
                <a href="{view_url}" style="{button_base}background:#0C3C78;color:#ffffff;border:1px solid #0C3C78;">Ver Detalle</a>
                <a href="{approve_url}" style="{button_base}background:#16854f;color:#ffffff;border:1px solid #16854f;">Aprobar</a>
              </div>

              <div style="margin-top:18px;padding-top:16px;border-top:1px solid #e5e7eb;color:#64748b;font-size:12px;">
                Este mensaje fue generado automaticamente por MAR. Si los botones no abren, usa la vista HTML del correo.
              </div>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _gastos_group_mail_html(gastos: list["ComprobacionGasto"], view_url: str, approve_url: str) -> str:
    first = gastos[0]
    titulo = _gastos_review_title(gastos)
    grupo = escape(_gastos_group_name(first))
    tipo = escape(first.tipo_agrupacion or "")
    responsable = escape(first.responsable or "Sin responsable")
    fecha = escape(_gastos_fecha_base(first).strftime("%d/%m/%Y"))
    total = sum(float(gasto.total or 0) for gasto in gastos)
    rows = []
    for gasto in gastos:
        rows.append(
            "<tr>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;font-weight:700;color:#0C3C78;'>{escape(gasto.folio or f'#{gasto.id}')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;'>{escape(gasto.proveedor or 'Sin proveedor')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;'>{escape(gasto.concepto or '')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;text-align:right;font-weight:700;'>${float(gasto.total or 0):,.2f} {escape(gasto.moneda or 'MXN')}</td>"
            "</tr>"
        )
    button_base = (
        "display:inline-block;min-width:156px;text-align:center;padding:15px 24px;"
        "border-radius:8px;text-decoration:none;font-weight:700;font-size:16px;"
        "letter-spacing:.2px;margin:0 8px 10px 0;"
    )
    return f"""
    <html>
      <body style="margin:0;padding:0;background:#eef2f7;font-family:Arial,Helvetica,sans-serif;color:#1f2937;">
        <div style="max-width:860px;margin:0 auto;padding:30px 16px;">
          <div style="background:#ffffff;border:1px solid #d9e2ec;border-radius:10px;overflow:hidden;box-shadow:0 8px 24px rgba(15,45,80,.08);">
            <div style="background:#0C3C78;color:#ffffff;padding:22px 26px;">
              <div style="font-size:12px;font-weight:700;letter-spacing:.9px;text-transform:uppercase;opacity:.9;">MAR · Poliutech</div>
              <div style="font-size:23px;font-weight:800;margin-top:5px;">{escape(titulo)}</div>
              <div style="font-size:14px;opacity:.92;margin-top:6px;">Grupo pendiente de revisión</div>
            </div>
            <div style="padding:26px;">
              <p style="margin:0 0 20px 0;font-size:15px;color:#475569;">Se envio una salida agrupada con {len(gastos)} comprobante(s) para validacion administrativa.</p>
              <div style="background:#f8fafc;border:1px solid #dbe4ef;border-radius:10px;padding:16px 18px;margin-bottom:20px;">
                <div style="font-size:20px;font-weight:900;color:#0C3C78;">{grupo}</div>
                <div style="margin-top:6px;color:#475569;">{tipo} · {fecha} · {responsable}</div>
              </div>
              <table style="border-collapse:collapse;width:100%;background:#ffffff;border:1px solid #dbe4ef;margin-bottom:22px;">
                <thead>
                  <tr style="background:#f1f5f9;color:#334155;">
                    <th style="padding:10px;text-align:left;">Folio</th>
                    <th style="padding:10px;text-align:left;">Proveedor</th>
                    <th style="padding:10px;text-align:left;">Concepto(s)</th>
                    <th style="padding:10px;text-align:right;">Total</th>
                  </tr>
                </thead>
                <tbody>{''.join(rows)}</tbody>
              </table>
              <div style="background:#f0f7ff;border:1px solid #cfe3ff;border-radius:10px;padding:16px 18px;margin-bottom:24px;">
                <div style="font-size:12px;text-transform:uppercase;letter-spacing:.7px;color:#0C3C78;font-weight:800;">Total de la salida</div>
                <div style="font-size:30px;font-weight:900;color:#0C3C78;margin-top:3px;">${total:,.2f}</div>
              </div>
              <div style="margin-top:4px;">
                <a href="{view_url}" style="{button_base}background:#0C3C78;color:#ffffff;border:1px solid #0C3C78;">Ver Salida</a>
                <a href="{approve_url}" style="{button_base}background:#16854f;color:#ffffff;border:1px solid #16854f;">Aprobar Salida</a>
              </div>
            </div>
          </div>
        </div>
      </body>
    </html>
    """.strip()


def _gastos_add_email_attachments(msg: EmailMessage, gasto: "ComprobacionGasto") -> None:
    for adj in getattr(gasto, "adjuntos", []) or []:
        rel_path = (getattr(adj, "ruta", "") or "").replace("\\", "/").lstrip("/")
        if not rel_path:
            continue
        file_path = Path(app.static_folder or "static") / rel_path
        if not file_path.exists() or not file_path.is_file():
            logger.warning("Adjunto de gasto no encontrado: %s", file_path)
            continue
        mime_type = getattr(adj, "mime_type", None) or mimetypes.guess_type(str(file_path))[0] or "application/octet-stream"
        maintype, subtype = (mime_type.split("/", 1) + ["octet-stream"])[:2] if "/" in mime_type else ("application", "octet-stream")
        filename = getattr(adj, "nombre_original", None) or file_path.name
        msg.add_attachment(file_path.read_bytes(), maintype=maintype, subtype=subtype, filename=filename)


def _send_gastos_review_push_hansel(gasto: "ComprobacionGasto") -> dict[str, int]:
    user_ids = notification_targets("gastos_revision", "push") or _mobile_push_user_ids_for_hansel_only()
    tokens = _mobile_push_tokens_for_users(user_ids)
    if not tokens:
        logger.warning("Push gasto %s: Hansel no tiene token movil activo.", gasto.folio or gasto.id)
    return _send_push_notification(
        tokens,
        title="Nuevo comprobante de gasto",
        body=f"{gasto.folio or gasto.id} - ${float(gasto.total or 0):,.2f} {gasto.moneda or 'MXN'}",
        data={
            "type": "gasto_viatico",
            "gasto_id": str(gasto.id),
            "folio": gasto.folio or "",
            "url": url_for("gastos_viaticos_detalle", gasto_id=gasto.id, _external=True),
        },
        recipient_user_ids=user_ids,
    )


def _gastos_review_title(gastos: list["ComprobacionGasto"]) -> str:
    if any(getattr(gasto, "solicitud_recurso_id", None) for gasto in gastos):
        return "Comprobación de fondos gastados"
    return "Gastos"


def _send_gastos_group_review_push_hansel(gastos: list["ComprobacionGasto"]) -> dict[str, int]:
    if not gastos:
        return {"sent": 0, "failed": 0}
    user_ids = notification_targets("gastos_revision", "push") or _mobile_push_user_ids_for_hansel_only()
    tokens = _mobile_push_tokens_for_users(user_ids)
    if not tokens:
        logger.warning("Push de grupo de gastos: Hansel no tiene token movil activo.")
    first = gastos[0]
    total = sum(float(gasto.total or 0) for gasto in gastos)
    return _send_push_notification(
        tokens,
        title=_gastos_review_title(gastos),
        body=f"{_gastos_group_name(first)} · {len(gastos)} comprobante(s) · ${total:,.2f}",
        data={
            "type": "gastos_viaticos_grupo",
            "gasto_id": str(first.id),
            "count": str(len(gastos)),
            "total": f"{total:.2f}",
            "url": url_for(
                "gastos_viaticos_revision_grupo",
                token=_gastos_group_review_token(gastos, "view"),
                _external=True,
            ),
        },
        recipient_user_ids=user_ids,
    )


def _notify_gasto_created_for_review(gasto: "ComprobacionGasto") -> None:
    try:
        _send_gastos_review_email(gasto)
    except Exception as exc:
        logger.exception("No se pudo enviar correo de revision de gasto %s", gasto.folio or gasto.id)
        raise exc
    try:
        _send_gastos_review_push_hansel(gasto)
    except Exception as exc:
        logger.warning("Push de gasto %s fallo: %s", gasto.folio or gasto.id, exc)
    _send_configured_sms(
        "gastos_revision",
        f"Comprobante {gasto.folio or gasto.id} enviado a revisión por ${float(gasto.total or 0):,.2f}.",
    )


def _send_gastos_review_email(gasto: "ComprobacionGasto") -> None:
    recipients = notification_targets("gastos_revision", "email") or _parse_email_list(GASTOS_REVIEW_EMAIL)
    bcc = _parse_email_list(GASTOS_REVIEW_BCC_EMAIL)
    if not recipients:
        raise ValueError("No hay correo configurado para revision de gastos.")
    view_url = url_for("gastos_viaticos_revision", gasto_id=gasto.id, token=_gastos_review_token(gasto, "view"), _external=True)
    approve_url = url_for("gastos_viaticos_revision_aprobar", gasto_id=gasto.id, token=_gastos_review_token(gasto, "approve"), _external=True)

    msg = EmailMessage()
    msg["Subject"] = f"Revision de comprobante {gasto.folio or gasto.id}"
    msg["From"] = f"REGISTRO DE GASTOS Y/O VIATICOS <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        f"Nuevo comprobante {gasto.folio or gasto.id}\n"
        f"Proveedor: {gasto.proveedor or 'Sin proveedor'}\n"
        f"Concepto(s): {gasto.concepto or ''}\n"
        f"Total: ${float(gasto.total or 0):,.2f} {gasto.moneda or 'MXN'}\n\n"
        "Abre este correo en vista HTML para usar los botones Ver y Aprobar.\n"
        f"Ver: {view_url}\n"
        f"Aprobar: {approve_url}\n"
    )
    msg.add_alternative(_gastos_mail_html(gasto, view_url, approve_url), subtype="html")
    _gastos_add_email_attachments(msg, gasto)

    _send_smtp_message(msg, to_addrs=[*recipients, *bcc])


def _send_gastos_group_review_email(gastos: list["ComprobacionGasto"]) -> None:
    recipients = notification_targets("gastos_revision", "email") or _parse_email_list(GASTOS_REVIEW_EMAIL)
    bcc = _parse_email_list(GASTOS_REVIEW_BCC_EMAIL)
    if not recipients:
        raise ValueError("No hay correo configurado para revision de gastos.")
    if not gastos:
        raise ValueError("No hay gastos para enviar a revision.")

    view_url = url_for("gastos_viaticos_revision_grupo", token=_gastos_group_review_token(gastos, "view"), _external=True)
    approve_url = url_for("gastos_viaticos_revision_grupo_aprobar", token=_gastos_group_review_token(gastos, "approve"), _external=True)
    first = gastos[0]
    titulo = _gastos_review_title(gastos)
    grupo = _gastos_group_name(first)
    fecha = _gastos_fecha_base(first).strftime("%d/%m/%Y")
    total = sum(float(gasto.total or 0) for gasto in gastos)
    lines = [
        f"{titulo}: {grupo}",
        f"Fecha: {fecha}",
        f"Comprobantes: {len(gastos)}",
        f"Total: ${total:,.2f}",
        "",
    ]
    for gasto in gastos:
        lines.append(f"- {gasto.folio or gasto.id}: {gasto.proveedor or 'Sin proveedor'} | {gasto.concepto or ''} | ${float(gasto.total or 0):,.2f} {gasto.moneda or 'MXN'}")
    lines.extend(["", "Abre este correo en vista HTML para usar los botones Ver y Aprobar.", f"Ver: {view_url}", f"Aprobar: {approve_url}"])

    msg = EmailMessage()
    msg["Subject"] = f"{titulo} - {grupo} - {fecha} ({len(gastos)} comprobantes)"
    msg["From"] = f"REGISTRO DE GASTOS Y/O VIATICOS <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content("\n".join(lines))
    msg.add_alternative(_gastos_group_mail_html(gastos, view_url, approve_url), subtype="html")
    for gasto in gastos:
        _gastos_add_email_attachments(msg, gasto)

    _send_smtp_message(msg, to_addrs=[*recipients, *bcc])


def _gastos_authorized_mail_html(gastos: list["ComprobacionGasto"], detail_url: str) -> str:
    total = sum(float(gasto.total or 0) for gasto in gastos)
    rows = []
    for gasto in gastos:
        grupo = gasto.proyecto or gasto.evento or "-"
        rows.append(
            "<tr>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;font-weight:700;color:#0C3C78;'>{escape(gasto.folio or f'#{gasto.id}')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;'>{escape(gasto.tipo_gasto or 'GASTO')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;'>{escape(grupo)}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;'>{escape(gasto.responsable or '-')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;'>{escape(gasto.concepto or '')}</td>"
            f"<td style='padding:10px;border-bottom:1px solid #e5e7eb;text-align:right;font-weight:700;'>${float(gasto.total or 0):,.2f} {escape(gasto.moneda or 'MXN')}</td>"
            "</tr>"
        )
    title = "Comprobante autorizado" if len(gastos) == 1 else "Comprobantes autorizados"
    return f"""
    <div style="font-family:Arial,sans-serif;color:#0f172a;max-width:860px;margin:0 auto;">
      <h2 style="margin:0 0 10px;color:#15803d;">{title}</h2>
      <p style="margin:0 0 18px;color:#475569;">Se autorizo {len(gastos)} comprobante(s) de gasto/viatico.</p>
      <table style="width:100%;border-collapse:collapse;border:1px solid #e5e7eb;">
        <thead>
          <tr style="background:#f8fafc;color:#334155;">
            <th style="padding:10px;text-align:left;">Folio</th>
            <th style="padding:10px;text-align:left;">Tipo</th>
            <th style="padding:10px;text-align:left;">Proyecto / evento</th>
            <th style="padding:10px;text-align:left;">Responsable</th>
            <th style="padding:10px;text-align:left;">Concepto</th>
            <th style="padding:10px;text-align:right;">Total</th>
          </tr>
        </thead>
        <tbody>{''.join(rows)}</tbody>
      </table>
      <div style="margin:18px 0;padding:14px 16px;border:1px solid #bbf7d0;background:#f0fdf4;border-radius:8px;">
        <div style="font-size:12px;text-transform:uppercase;color:#166534;font-weight:800;">Total autorizado</div>
        <div style="font-size:24px;font-weight:900;color:#166534;">${total:,.2f}</div>
      </div>
      <p style="margin:18px 0;"> <a href="{detail_url}" style="background:#0C3C78;color:#fff;text-decoration:none;padding:10px 14px;border-radius:6px;display:inline-block;">Ver detalle</a></p>
    </div>
    """


def _send_gastos_authorized_finanzas_email(gastos: list["ComprobacionGasto"]) -> None:
    gastos = [gasto for gasto in gastos if not _gastos_es_recurso(gasto)]
    if not gastos:
        return
    recipients = _finanzas_auth_notify_recipients()
    if not recipients:
        raise ValueError("No hay correos configurados para autorizaciones de finanzas.")

    first = gastos[0]
    detail_url = url_for("gastos_viaticos_detalle", gasto_id=first.id, _external=True)
    total = sum(float(gasto.total or 0) for gasto in gastos)
    subject = (
        f"Comprobante autorizado {first.folio or first.id}"
        if len(gastos) == 1
        else f"{len(gastos)} comprobantes autorizados - ${total:,.2f}"
    )
    lines = [
        subject,
        f"Total autorizado: ${total:,.2f}",
        "",
    ]
    for gasto in gastos:
        lines.append(
            f"- {gasto.folio or gasto.id}: {gasto.tipo_gasto or 'GASTO'} | "
            f"{gasto.proyecto or gasto.evento or '-'} | {gasto.responsable or '-'} | "
            f"${float(gasto.total or 0):,.2f} {gasto.moneda or 'MXN'}"
        )
    lines.extend(["", f"Ver detalle: {detail_url}"])

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"REGISTRO DE GASTOS Y/O VIATICOS <{SMTP_FROM or SMTP_USERNAME}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content("\n".join(lines))
    msg.add_alternative(_gastos_authorized_mail_html(gastos, detail_url), subtype="html")

    _send_smtp_message(msg, to_addrs=recipients)


def _send_gastos_authorized_finanzas_push(gastos: list["ComprobacionGasto"]) -> dict[str, int]:
    gastos = [gasto for gasto in gastos if not _gastos_es_recurso(gasto)]
    if not gastos:
        return {"sent": 0, "failed": 0}
    user_ids = _mobile_push_user_ids_for_finanzas_auth_notify()
    tokens = _mobile_push_tokens_for_users(user_ids)
    if not tokens:
        logger.warning("Push gastos autorizados: Mescalera/Miguel sin token movil activo.")
    total = sum(float(gasto.total or 0) for gasto in gastos)
    first = gastos[0]
    title = "Comprobante autorizado" if len(gastos) == 1 else "Comprobantes autorizados"
    body = (
        f"{first.folio or first.id} - ${float(first.total or 0):,.2f} {first.moneda or 'MXN'}"
        if len(gastos) == 1
        else f"{len(gastos)} comprobantes - ${total:,.2f}"
    )
    return _send_push_notification(
        tokens,
        title=title,
        body=body,
        data={
            "type": "gastos_viaticos_autorizados_finanzas",
            "gasto_id": str(first.id),
            "folio": first.folio or "",
            "count": str(len(gastos)),
            "total": f"{total:.2f}",
            "url": url_for("gastos_viaticos_detalle", gasto_id=first.id, _external=True),
            "target_user_ids": ",".join(str(user_id) for user_id in user_ids),
        },
        recipient_user_ids=user_ids,
    )


def _notify_gastos_authorized_finanzas(gastos: list["ComprobacionGasto"]) -> None:
    gastos = [gasto for gasto in gastos if not _gastos_es_recurso(gasto)]
    if not gastos:
        return
    try:
        _send_gastos_authorized_finanzas_email(gastos)
    except Exception as exc:
        logger.warning("Correo finanzas gastos autorizados fallo: %s", exc)
        flash(f"El gasto quedó autorizado, pero no se pudo enviar el correo a Finanzas: {exc}", "warning")

    try:
        _send_gastos_authorized_finanzas_push(gastos)
    except Exception as exc:
        logger.warning("Push finanzas gastos autorizados fallo: %s", exc)


def _notify_gasto_resultado_solicitante(gasto: "ComprobacionGasto") -> None:
    usuario = getattr(gasto, "usuario", None) or (Usuario.query.get(gasto.usuario_id) if gasto.usuario_id else None)
    estatus = (gasto.estatus or "").strip().upper()
    rechazado = estatus == "RECHAZADO"
    motivo = (gasto.motivo_rechazo or "").strip()
    accion = "rechazado" if rechazado else "aprobado"
    detail_url = url_for("gastos_viaticos_detalle", gasto_id=gasto.id, _external=True)
    recipients = _parse_email_list(getattr(usuario, "correo", None))
    if recipients:
        try:
            msg = EmailMessage()
            msg["Subject"] = f"Gasto {accion} {gasto.folio or gasto.id}"
            msg["From"] = f"SISTEMA MAR <{SMTP_FROM or SMTP_USERNAME}>"
            msg["To"] = ", ".join(recipients)
            motivo_line = f"\nMotivo del rechazo: {motivo}" if rechazado else ""
            msg.set_content(f"Tu comprobante {gasto.folio or gasto.id} fue {accion}.\nTotal: ${float(gasto.total or 0):,.2f} {gasto.moneda or 'MXN'}{motivo_line}\nVer detalle: {detail_url}\n")
            reason_html = f"<p style='color:#991b1b'><b>Motivo del rechazo:</b> {escape(motivo)}</p>" if rechazado else ""
            msg.add_alternative(f"<div style='font-family:Arial,sans-serif'><h2>Tu gasto fue {accion}</h2><p><b>{escape(gasto.folio or str(gasto.id))}</b></p>{reason_html}<p><a href='{detail_url}'>Ver detalle</a></p></div>", subtype="html")
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as smtp:
                smtp.ehlo(); smtp.login(SMTP_USERNAME, SMTP_PASSWORD); smtp.send_message(msg, to_addrs=recipients)
        except Exception as exc:
            logger.warning("Correo resultado gasto %s fallo: %s", gasto.folio or gasto.id, exc)
    user_ids = [usuario.id] if usuario and usuario.id else []
    try:
        _send_push_notification(
            _mobile_push_tokens_for_users(user_ids), title=f"Gasto {accion}",
            body=(f"{gasto.folio or gasto.id}: {motivo}" if rechazado else f"{gasto.folio or gasto.id} - ${float(gasto.total or 0):,.2f}"),
            data={"type": "gasto_resultado", "gasto_id": str(gasto.id), "estatus": estatus,
                  "motivo_rechazo": motivo, "url": detail_url,
                  "target_user_id": str(user_ids[0]) if user_ids else ""},
            recipient_user_ids=user_ids,
        )
    except Exception as exc:
        logger.warning("Push resultado gasto %s fallo: %s", gasto.folio or gasto.id, exc)


def _gastos_query_from_request():
    q = (request.args.get("q") or "").strip()
    agrupacion = (request.args.get("agrupacion") or "").strip().upper()
    estatus = (request.args.get("estatus") or "").strip().upper()

    query = _gastos_apply_user_scope(ComprobacionGasto.query)
    if q:
        like = f"%{q}%"
        query = query.filter(or_(
            ComprobacionGasto.folio.ilike(like),
            ComprobacionGasto.proveedor.ilike(like),
            ComprobacionGasto.concepto.ilike(like),
            ComprobacionGasto.proyecto.ilike(like),
            ComprobacionGasto.evento.ilike(like),
            ComprobacionGasto.referencia.ilike(like),
            ComprobacionGasto.responsable.ilike(like),
        ))
    if agrupacion in GASTOS_AGRUPACIONES:
        query = query.filter(ComprobacionGasto.tipo_agrupacion == agrupacion)
    if estatus in GASTOS_ESTATUS:
        query = query.filter(ComprobacionGasto.estatus == estatus)
    return query, q, agrupacion, estatus


@app.route("/gastos-viaticos")
@login_required
def gastos_viaticos_index():
    query, q, agrupacion, estatus = _gastos_query_from_request()
    query = query.filter(ComprobacionGasto.tipo_gasto != "RECURSO")
    comprobaciones = query.order_by(ComprobacionGasto.fecha_registro.desc(), ComprobacionGasto.id.desc()).all()
    total_recursos = sum(float(g.total or 0) for g in comprobaciones if _gastos_es_recurso(g) and (g.estatus or "") != "RECHAZADO")
    total_gastos = sum(float(g.total or 0) for g in comprobaciones if not _gastos_es_recurso(g) and (g.estatus or "") != "RECHAZADO")
    saldo_total = sum(_gastos_monto_saldo(g) for g in comprobaciones)
    total_general = total_gastos
    total_pendiente = sum(float(g.total or 0) for g in comprobaciones if not _gastos_es_recurso(g) and (g.estatus or "") in {"PENDIENTE", "EN REVISION"})
    total_aprobado = sum(float(g.total or 0) for g in comprobaciones if not _gastos_es_recurso(g) and (g.estatus or "") in {"APROBADO", "REEMBOLSADO"})
    solicitudes_saldo = _solicitudes_recurso_saldos(comprobaciones)

    proyectos_saldo: dict[str, dict] = {}
    grupos: dict[tuple[str, str, str, str], dict] = {}
    for gasto in comprobaciones:
        if (gasto.tipo_agrupacion or "").upper() == "PROYECTO":
            proyecto_nombre = (gasto.proyecto or "").strip() or "Sin proyecto"
            proyecto_item = proyectos_saldo.setdefault(proyecto_nombre.lower(), {
                "nombre": proyecto_nombre,
                "recursos": 0.0,
                "gastos": 0.0,
                "saldo": 0.0,
                "movimientos": 0,
                "pendientes": 0.0,
            })
            proyecto_item["movimientos"] += 1
            proyecto_item["saldo"] += _gastos_monto_saldo(gasto)
            if _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
                proyecto_item["recursos"] += float(gasto.total or 0)
            elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
                proyecto_item["gastos"] += float(gasto.total or 0)
                if (gasto.estatus or "") in {"PENDIENTE", "EN REVISION"}:
                    proyecto_item["pendientes"] += float(gasto.total or 0)

        nombre = _gastos_group_name(gasto)
        fecha = _gastos_fecha_key(gasto)
        responsable = (gasto.responsable or "").strip()
        key = (gasto.tipo_agrupacion or "PROYECTO", nombre, fecha, responsable)
        item = grupos.setdefault(key, {
            "nombre": nombre,
            "ids": [],
            "conteo": 0,
            "pendientes": 0,
            "en_revision": 0,
            "total": 0.0,
            "recursos": 0.0,
            "gastos": 0.0,
            "saldo": 0.0,
            "tipo": gasto.tipo_agrupacion,
            "fecha": fecha,
            "responsable": responsable,
        })
        item["ids"].append(gasto.id)
        item["conteo"] += 1
        item["total"] += float(gasto.total or 0)
        item["saldo"] += _gastos_monto_saldo(gasto)
        if _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
            item["recursos"] += float(gasto.total or 0)
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
            item["gastos"] += float(gasto.total or 0)
        if not _gastos_es_recurso(gasto) and (gasto.estatus or "") == "PENDIENTE":
            item["pendientes"] += 1
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") == "EN REVISION":
            item["en_revision"] += 1

    return render_template(
        "gastos_viaticos.html",
        title="Gastos y viaticos",
        comprobaciones=comprobaciones,
        grupos=sorted(grupos.values(), key=lambda item: (item["fecha"], item["total"]), reverse=True),
        total_general=total_general,
        total_pendiente=total_pendiente,
        total_aprobado=total_aprobado,
        total_recursos=total_recursos,
        total_gastos=total_gastos,
        saldo_total=saldo_total,
        proyectos_saldo=sorted(proyectos_saldo.values(), key=lambda item: item["nombre"].lower()),
        solicitudes_saldo=solicitudes_saldo,
        solicitud_options=solicitudes_saldo,
        q=q,
        agrupacion=agrupacion,
        estatus=estatus,
        estatus_options=GASTOS_ESTATUS,
        gasto_tipos=GASTOS_TIPOS,
        agrupaciones=GASTOS_AGRUPACIONES,
        gastos_badge_class=_gastos_badge_class,
        gastos_row_class=_gastos_status_row_class,
        gastos_es_recurso=_gastos_es_recurso,
        gastos_monto_saldo=_gastos_monto_saldo,
        fecha_input=_finanzas_fecha_input,
        responsable_default=responsable_actual() or "",
        gastos_can_view_all=is_admin(),
        mostrar_consolidados=False,
        project_options=_known_project_names(),
    )


@app.route("/comprobar-gastos-fondos")
@login_required
def comprobar_gastos_fondos():
    comprobaciones = (
        _gastos_apply_user_scope(ComprobacionGasto.query)
        .order_by(ComprobacionGasto.fecha_registro.desc(), ComprobacionGasto.id.desc())
        .all()
    )
    solicitudes_saldo = _solicitudes_recurso_saldos(comprobaciones)
    if not _gastos_can_view_all():
        allowed_ids = {
            solicitud.id
            for solicitud in SolicitudRecurso.query.filter_by(
                usuario_id=getattr(current_user, "id", None),
                estatus="AUTORIZADA",
            ).all()
        }
        solicitudes_saldo = [item for item in solicitudes_saldo if item["id"] in allowed_ids]
    grupos: dict[tuple[str, str, str, str], dict] = {}
    for gasto in comprobaciones:
        nombre = _gastos_group_name(gasto)
        fecha = _gastos_fecha_key(gasto)
        responsable = (gasto.responsable or "").strip()
        key = (gasto.tipo_agrupacion or "PROYECTO", nombre, fecha, responsable)
        item = grupos.setdefault(key, {
            "nombre": nombre,
            "ids": [],
            "conteo": 0,
            "pendientes": 0,
            "en_revision": 0,
            "aprobados": 0,
            "rechazados": 0,
            "reembolsados": 0,
            "recursos": 0.0,
            "gastos": 0.0,
            "saldo": 0.0,
            "tipo": gasto.tipo_agrupacion or "PROYECTO",
            "fecha": fecha,
            "responsable": responsable,
        })
        item["ids"].append(gasto.id)
        item["conteo"] += 1
        item["saldo"] += _gastos_monto_saldo(gasto)
        if _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
            item["recursos"] += float(gasto.total or 0)
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
            item["gastos"] += float(gasto.total or 0)
        if not _gastos_es_recurso(gasto) and (gasto.estatus or "") == "PENDIENTE":
            item["pendientes"] += 1
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") == "EN REVISION":
            item["en_revision"] += 1
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") == "APROBADO":
            item["aprobados"] += 1
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") == "RECHAZADO":
            item["rechazados"] += 1
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") == "REEMBOLSADO":
            item["reembolsados"] += 1

    grupos_ordenados = sorted(
        grupos.values(),
        key=lambda item: (item["fecha"], item["conteo"]),
        reverse=True,
    )
    for item in grupos_ordenados:
        if item["pendientes"]:
            item["estado_filtro"] = "pendiente-envio"
            item["estado_label"] = "Pendiente de envío"
        elif item["en_revision"]:
            item["estado_filtro"] = "revision"
            item["estado_label"] = "En revisión"
        elif item["rechazados"]:
            item["estado_filtro"] = "rechazado"
            item["estado_label"] = "Rechazado"
        else:
            item["estado_filtro"] = "cerrado"
            item["estado_label"] = "Cerrado"
        item["es_pendiente"] = bool(item["pendientes"] or item["en_revision"])
        item["es_enviado"] = bool(
            item["en_revision"]
            or item["aprobados"]
            or item["rechazados"]
            or item["reembolsados"]
        )

    conteos_grupos = {
        "todos": len(grupos_ordenados),
        "pendiente": sum(1 for item in grupos_ordenados if item["es_pendiente"]),
        "pendiente-envio": sum(1 for item in grupos_ordenados if item["estado_filtro"] == "pendiente-envio"),
        "revision": sum(1 for item in grupos_ordenados if item["estado_filtro"] == "revision"),
        "enviado": sum(1 for item in grupos_ordenados if item["es_enviado"]),
        "rechazado": sum(1 for item in grupos_ordenados if item["estado_filtro"] == "rechazado"),
        "cerrado": sum(1 for item in grupos_ordenados if item["estado_filtro"] == "cerrado"),
    }

    return render_template(
        "comprobar_gastos_fondos.html",
        title="Comprobar gastos de fondos",
        grupos=grupos_ordenados,
        conteos_grupos=conteos_grupos,
        solicitudes_saldo=solicitudes_saldo,
        total_fondos=sum(float(item["aprobado"] or 0) for item in solicitudes_saldo),
        total_comprobado=sum(float(item["comprobado"] or 0) for item in solicitudes_saldo),
        total_saldo=sum(float(item["saldo"] or 0) for item in solicitudes_saldo),
        is_admin_gastos=is_admin(),
        gasto_tipos=tuple(item for item in GASTOS_TIPOS if item != "RECURSO"),
        fecha_hoy=now_cdmx_naive().strftime("%Y-%m-%d"),
        responsable_default=responsable_actual() or "",
    )


def _comprobar_fondos_group_from_form():
    tipo = (request.form.get("tipo_agrupacion_original") or "").strip().upper()
    grupo = (request.form.get("grupo_original") or "").strip()
    fecha = (request.form.get("fecha_original") or "").strip()
    responsable = (request.form.get("responsable_original") or "").strip()
    gastos = _gastos_group_all_query(tipo, grupo, fecha, responsable).all()
    if not gastos:
        abort(404)
    return gastos


@app.route("/comprobar-gastos-fondos/grupo/actualizar", methods=["POST"])
@login_required
def comprobar_gastos_fondos_grupo_actualizar():
    require_gastos_admin()
    gastos = _comprobar_fondos_group_from_form()
    nuevo_tipo = (request.form.get("tipo_agrupacion") or "").strip().upper()
    nuevo_grupo = (request.form.get("grupo") or "").strip()
    nuevo_responsable = (request.form.get("responsable") or "").strip()
    nueva_fecha = _parse_date_or_none(request.form.get("fecha"))
    if nuevo_tipo not in GASTOS_AGRUPACIONES or not nuevo_grupo or not nueva_fecha:
        flash("Completa el tipo, nombre y fecha del expediente.", "warning")
        return redirect(url_for("comprobar_gastos_fondos"))

    solicitudes = {}
    now = now_cdmx_naive()
    for gasto in gastos:
        gasto.tipo_agrupacion = nuevo_tipo
        gasto.proyecto = nuevo_grupo if nuevo_tipo == "PROYECTO" else None
        gasto.evento = nuevo_grupo if nuevo_tipo == "EVENTO" else None
        gasto.responsable = nuevo_responsable or None
        gasto.fecha_comprobante = nueva_fecha
        gasto.actualizado_en = now
        if getattr(gasto, "solicitud_recurso", None):
            solicitudes[gasto.solicitud_recurso.id] = gasto.solicitud_recurso
    for solicitud in solicitudes.values():
        solicitud.nombre = nuevo_grupo
        solicitud.solicitante = nuevo_responsable or solicitud.solicitante
        solicitud.actualizado_en = now
    db.session.commit()
    flash(f"Expediente '{nuevo_grupo}' actualizado.", "success")
    return redirect(url_for("comprobar_gastos_fondos"))


def _comprobar_fondos_eliminar_gastos(gastos):
    unique_gastos = {gasto.id: gasto for gasto in gastos if getattr(gasto, "id", None)}
    gastos = list(unique_gastos.values())
    if not gastos:
        return 0
    gasto_ids = list(unique_gastos)
    rutas_adjuntos = [adjunto.ruta for gasto in gastos for adjunto in (gasto.adjuntos or [])]
    solicitudes = SolicitudRecurso.query.filter(
        SolicitudRecurso.gasto_generado_id.in_(gasto_ids)
    ).all()
    for solicitud in solicitudes:
        solicitud.gasto_generado_id = None
        solicitud.gasto_generado_en = None
    for gasto in gastos:
        db.session.delete(gasto)
    db.session.commit()

    for ruta in rutas_adjuntos:
        try:
            disk_path = _upload_storage_path(ruta)
            if disk_path.is_file():
                disk_path.unlink()
        except Exception:
            logger.warning("No se pudo eliminar el adjunto del expediente %s.", ruta)
    return len(gastos)


@app.route("/comprobar-gastos-fondos/grupo/eliminar", methods=["POST"])
@login_required
def comprobar_gastos_fondos_grupo_eliminar():
    require_gastos_admin()
    gastos = _comprobar_fondos_group_from_form()
    grupo = _gastos_group_name(gastos[0])
    eliminados = _comprobar_fondos_eliminar_gastos(gastos)
    flash(f"Expediente '{grupo}' eliminado con {eliminados} movimiento(s).", "success")
    return redirect(url_for("comprobar_gastos_fondos"))


@app.route("/comprobar-gastos-fondos/grupos/eliminar", methods=["POST"])
@login_required
def comprobar_gastos_fondos_grupos_eliminar():
    require_gastos_admin()
    selecciones = request.form.getlist("grupos[]")
    grupos_ids = []
    for seleccion in selecciones:
        ids = {int(value) for value in (seleccion or "").split(",") if value.strip().isdigit()}
        if ids:
            grupos_ids.append(ids)
    if not grupos_ids:
        flash("Selecciona al menos un expediente para eliminar.", "warning")
        return redirect(url_for("comprobar_gastos_fondos"))

    ids_unicos = set().union(*grupos_ids)
    gastos = ComprobacionGasto.query.filter(ComprobacionGasto.id.in_(ids_unicos)).all()
    eliminados = _comprobar_fondos_eliminar_gastos(gastos)
    flash(
        f"Se eliminaron {len(grupos_ids)} expediente(s) y {eliminados} movimiento(s).",
        "success",
    )
    return redirect(url_for("comprobar_gastos_fondos"))


def _gastos_admin_query():
    if not _gastos_admin_can_view():
        abort(403)
    return ComprobacionGasto.query.filter(ComprobacionGasto.tipo_gasto != "RECURSO")


def _gastos_empleado_nombre(gasto: "ComprobacionGasto") -> str:
    responsable = (getattr(gasto, "responsable", "") or "").strip()
    if responsable:
        return responsable
    usuario = getattr(gasto, "usuario", None)
    if usuario:
        return (getattr(usuario, "nombre_visible", "") or getattr(usuario, "nombre", "") or "").strip() or "Sin empleado"
    return "Sin empleado"


@app.route("/gastos-viaticos/admin")
@login_required
def gastos_admin_panel():
    gastos = _gastos_admin_query().order_by(ComprobacionGasto.fecha_registro.desc(), ComprobacionGasto.id.desc()).all()
    empleados: dict[str, dict] = {}
    for gasto in gastos:
        nombre = _gastos_empleado_nombre(gasto)
        item = empleados.setdefault(nombre.lower(), {
            "nombre": nombre,
            "total": 0.0,
            "pendiente": 0.0,
            "aprobado": 0.0,
            "rechazado": 0.0,
            "conteo": 0,
            "adjuntos": 0,
            "ultimo": None,
        })
        total = float(gasto.total or 0)
        estatus_gasto = (gasto.estatus or "").upper()
        item["conteo"] += 1
        item["adjuntos"] += len(gasto.adjuntos or [])
        if estatus_gasto == "RECHAZADO":
            item["rechazado"] += total
        else:
            item["total"] += total
            if estatus_gasto in {"PENDIENTE", "EN REVISION"}:
                item["pendiente"] += total
            elif estatus_gasto in {"APROBADO", "REEMBOLSADO"}:
                item["aprobado"] += total
        fecha_base = gasto.fecha_comprobante or gasto.fecha_registro or gasto.creado_en
        if fecha_base and (item["ultimo"] is None or fecha_base > item["ultimo"]):
            item["ultimo"] = fecha_base

    empleados_list = sorted(empleados.values(), key=lambda item: (item["pendiente"], item["total"], item["nombre"]), reverse=True)
    return render_template(
        "gastos_admin_panel.html",
        title="Panel admin de gastos",
        empleados=empleados_list,
        total_general=sum(item["total"] for item in empleados_list),
        total_pendiente=sum(item["pendiente"] for item in empleados_list),
        total_aprobado=sum(item["aprobado"] for item in empleados_list),
        total_comprobantes=sum(item["conteo"] for item in empleados_list),
    )


@app.route("/gastos-viaticos/admin/empleado")
@login_required
def gastos_admin_empleado():
    empleado = (request.args.get("empleado") or "").strip()
    if not empleado:
        abort(404)
    gastos = _gastos_admin_query().order_by(ComprobacionGasto.fecha_registro.desc(), ComprobacionGasto.id.desc()).all()
    gastos = [gasto for gasto in gastos if _gastos_empleado_nombre(gasto).strip().lower() == empleado.lower()]
    if not gastos:
        abort(404)

    total = sum(float(gasto.total or 0) for gasto in gastos if (gasto.estatus or "").upper() != "RECHAZADO")
    pendiente = sum(float(gasto.total or 0) for gasto in gastos if (gasto.estatus or "").upper() in {"PENDIENTE", "EN REVISION"})
    aprobado = sum(float(gasto.total or 0) for gasto in gastos if (gasto.estatus or "").upper() in {"APROBADO", "REEMBOLSADO"})
    rechazado = sum(float(gasto.total or 0) for gasto in gastos if (gasto.estatus or "").upper() == "RECHAZADO")
    return render_template(
        "gastos_admin_empleado.html",
        title=f"Gastos de {empleado}",
        empleado=empleado,
        gastos=gastos,
        total=total,
        pendiente=pendiente,
        aprobado=aprobado,
        rechazado=rechazado,
        gastos_badge_class=_gastos_badge_class,
        fecha_input=_finanzas_fecha_input,
    )


@app.route("/gastos-viaticos/estado-cuenta")
@login_required
def estado_cuenta_recursos_panel():
    if not _estado_cuenta_recursos_can_view():
        abort(403)
    usuarios = _estado_cuenta_recursos_data()
    total_enviado = sum(float(item["enviado"] or 0) for item in usuarios)
    total_comprobado = sum(float(item["comprobado"] or 0) for item in usuarios)
    total_saldo = sum(float(item["saldo"] or 0) for item in usuarios)
    return render_template(
        "estado_cuenta_recursos.html",
        title="Estado de cuenta de fondos",
        usuarios=usuarios,
        total_enviado=total_enviado,
        total_comprobado=total_comprobado,
        total_saldo=total_saldo,
    )


@app.route("/gastos-viaticos/estado-cuenta/<path:user_key>")
@login_required
def estado_cuenta_recursos_detalle(user_key: str):
    if not _estado_cuenta_recursos_can_view():
        abort(403)
    rows = _estado_cuenta_recursos_data(user_key)
    if not rows:
        abort(404)
    usuario = rows[0]
    return render_template(
        "estado_cuenta_recursos_detalle.html",
        title=f"Estado de cuenta {usuario['nombre']}",
        usuario=usuario,
    )


@app.route("/gastos-viaticos/export.xlsx")
@login_required
def gastos_viaticos_export_xlsx():
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")

    query, _q, _agrupacion, _estatus = _gastos_query_from_request()
    comprobaciones = query.order_by(ComprobacionGasto.fecha_registro.desc(), ComprobacionGasto.id.desc()).all()

    wb = Workbook()
    ws = wb.active
    ws.title = "Gastos y viaticos"
    headers = [
        "Folio", "Agrupacion", "Proyecto", "Evento", "Tipo", "Estatus",
        "Quien hizo la compra", "Proveedor", "Concepto(s)", "Referencia",
        "Fecha comprobante", "Subtotal", "IVA", "Total", "Movimiento saldo", "Moneda",
        "Metodo pago", "Notas", "Confianza IA", "Adjuntos",
    ]
    ws.append(headers)
    for gasto in comprobaciones:
        ws.append([
            gasto.folio or "",
            gasto.tipo_agrupacion or "",
            gasto.proyecto or "",
            gasto.evento or "",
            gasto.tipo_gasto or "",
            gasto.estatus or "",
            gasto.responsable or "",
            gasto.proveedor or "",
            gasto.concepto or "",
            gasto.referencia or "",
            gasto.fecha_comprobante.strftime("%Y-%m-%d") if gasto.fecha_comprobante else "",
            float(gasto.subtotal or 0),
            float(gasto.iva or 0),
            float(gasto.total or 0),
            float(_gastos_monto_saldo(gasto)),
            gasto.moneda or "",
            gasto.metodo_pago or "",
            gasto.notas or "",
            float(gasto.ai_confianza or 0),
            len(gasto.adjuntos or []),
        ])

    proyectos_saldo: dict[str, dict] = {}
    for gasto in comprobaciones:
        if (gasto.tipo_agrupacion or "").upper() != "PROYECTO":
            continue
        proyecto_nombre = (gasto.proyecto or "").strip() or "Sin proyecto"
        item = proyectos_saldo.setdefault(proyecto_nombre.lower(), {
            "nombre": proyecto_nombre,
            "recursos": 0.0,
            "gastos": 0.0,
            "pendientes": 0.0,
            "saldo": 0.0,
            "movimientos": 0,
        })
        item["movimientos"] += 1
        item["saldo"] += _gastos_monto_saldo(gasto)
        if _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
            item["recursos"] += float(gasto.total or 0)
        elif not _gastos_es_recurso(gasto) and (gasto.estatus or "") != "RECHAZADO":
            item["gastos"] += float(gasto.total or 0)
            if (gasto.estatus or "") in {"PENDIENTE", "EN REVISION"}:
                item["pendientes"] += float(gasto.total or 0)

    ws_proyectos = wb.create_sheet("Saldos por proyecto")
    ws_proyectos.append(["Proyecto", "Dinero aprobado", "Gastos registrados", "Pendiente / revision", "Saldo", "Movimientos"])
    for item in sorted(proyectos_saldo.values(), key=lambda row: row["nombre"].lower()):
        ws_proyectos.append([
            item["nombre"],
            float(item["recursos"] or 0),
            float(item["gastos"] or 0),
            float(item["pendientes"] or 0),
            float(item["saldo"] or 0),
            int(item["movimientos"] or 0),
        ])

    for idx, header in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=idx)
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="0D6EFD")
        ws.column_dimensions[get_column_letter(idx)].width = min(max(len(header) + 3, 14), 28)
    for idx, header in enumerate(["Proyecto", "Dinero aprobado", "Gastos registrados", "Pendiente / revision", "Saldo", "Movimientos"], start=1):
        cell = ws_proyectos.cell(row=1, column=idx)
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="0D6EFD")
        ws_proyectos.column_dimensions[get_column_letter(idx)].width = min(max(len(header) + 4, 16), 34)

    out = io.BytesIO()
    wb.save(out)
    out.seek(0)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return Response(
        out.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="gastos_viaticos_{stamp}.xlsx"'},
    )


@app.route("/gastos-viaticos/analizar", methods=["POST"])
@login_required
def gastos_viaticos_analizar():
    uploaded = request.files.get("comprobante")
    if not uploaded or not (uploaded.filename or "").strip():
        return jsonify({"ok": False, "error": "Adjunta una foto, imagen o PDF del comprobante."}), 400
    ext = _gastos_file_ext(uploaded.filename)
    if ext not in GASTOS_UPLOAD_EXTS:
        return jsonify({"ok": False, "error": "Solo se aceptan PDF o imagenes: pdf, png, jpg, jpeg, webp."}), 400

    file_bytes = uploaded.read()
    mime_type = uploaded.mimetype or mimetypes.guess_type(uploaded.filename)[0] or "application/octet-stream"
    text = _gastos_pdf_text(file_bytes) if ext == "pdf" else ""
    try:
        data = _gastos_normalize_ai(_gastos_ai_extract(file_bytes, uploaded.filename, mime_type, text))
    except Exception as exc:
        try:
            logger.exception("Error analizando comprobante")
        except Exception:
            pass
        return jsonify({"ok": False, "error": f"No se pudo analizar el comprobante: {exc}"}), 500
    return jsonify({"ok": True, "data": data, "text_detected": bool(text)})


@app.route("/gastos-viaticos/crear", methods=["POST"])
@login_required
def gastos_viaticos_crear():
    f = request.form
    accion = (f.get("accion") or "guardar").strip().lower()
    enviar_ahora = accion == "enviar"
    compra_agrupada = f.get("compra_agrupada") == "1"
    tipo_agrupacion = (f.get("tipo_agrupacion") or "PROYECTO").strip().upper()
    if tipo_agrupacion not in GASTOS_AGRUPACIONES:
        tipo_agrupacion = "PROYECTO"
    estatus = (f.get("estatus") or "PENDIENTE").strip().upper()
    if estatus not in GASTOS_ESTATUS:
        estatus = "PENDIENTE"

    if tipo_agrupacion == "PROYECTO" and not (f.get("proyecto") or "").strip():
        flash("Captura el proyecto para agrupar la comprobacion.", "warning")
        return _gastos_redirect()
    if tipo_agrupacion == "EVENTO" and not (f.get("evento") or "").strip():
        flash("Captura el evento para agrupar la comprobacion.", "warning")
        return _gastos_redirect()

    conceptos = f.getlist("concepto[]") or [f.get("concepto")]
    proveedores = f.getlist("proveedor[]") or [f.get("proveedor")]
    fechas = f.getlist("fecha_comprobante[]") or [f.get("fecha_comprobante")]
    subtotales = f.getlist("subtotal[]") or [f.get("subtotal")]
    ivas = f.getlist("iva[]") or [f.get("iva")]
    iva_capturado = "iva[]" in f or "iva" in f
    totales = f.getlist("total[]") or [f.get("total")]
    monedas = f.getlist("moneda[]") or [f.get("moneda")]
    metodos_pago = f.getlist("metodo_pago[]") or [f.get("metodo_pago")]
    referencias = f.getlist("referencia[]") or [f.get("referencia")]
    notas_rows = f.getlist("notas[]") or [f.get("notas")]
    tipos_gasto = f.getlist("tipo_gasto[]") or [f.get("tipo_gasto")]
    comprobantes = request.files.getlist("comprobante[]")
    fecha_salida = _parse_date_or_none(f.get("fecha_salida")) or now_cdmx_naive().replace(hour=0, minute=0, second=0, microsecond=0)
    responsable_salida = ((f.get("responsable") or "").strip() if is_admin() else "") or responsable_actual() or None
    proyecto = (f.get("proyecto") or "").strip() or None
    evento = (f.get("evento") or "").strip() or None
    solicitud_recurso_id = int(parse_float(f.get("solicitud_recurso_id"), 0) or 0)
    solicitud_recurso = None
    if solicitud_recurso_id:
        solicitud_recurso = SolicitudRecurso.query.filter_by(id=solicitud_recurso_id, estatus="AUTORIZADA").first()
        if not solicitud_recurso:
            flash("Selecciona una solicitud de fondos autorizada para comprobar.", "warning")
            return _gastos_redirect()
        if not (_gastos_can_view_all() or solicitud_recurso.usuario_id == getattr(current_user, "id", None)):
            abort(403)
        tipo_agrupacion = "PROYECTO"
        proyecto = (solicitud_recurso.nombre or solicitud_recurso.proyecto or "").strip() or proyecto
        estatus = "PENDIENTE"

    gastos_creados: list[ComprobacionGasto] = []
    max_rows = max(len(conceptos), len(totales), 1)
    now = now_cdmx_naive()
    for idx in range(max_rows):
        concepto = (conceptos[idx] if idx < len(conceptos) else "").strip()
        subtotal = fmt(parse_float(subtotales[idx] if idx < len(subtotales) else 0, 0))
        iva = fmt(parse_float(ivas[idx] if idx < len(ivas) else 0, 0))
        # Conserva compatibilidad con clientes antiguos que no envian IVA. Si el
        # campo si fue enviado, vacio o cero significan expresamente "sin IVA".
        if subtotal > 0 and not iva_capturado:
            iva = fmt(subtotal * 0.16)
        total = fmt(parse_float(totales[idx] if idx < len(totales) else 0, 0))
        if total <= 0 and (subtotal > 0 or iva > 0):
            total = fmt(subtotal + iva)
        if not concepto and total <= 0:
            continue
        if not concepto or total <= 0:
            db.session.rollback()
            flash(f"Revisa el renglon {idx + 1}: captura concepto y total mayor a cero.", "warning")
            return _gastos_redirect()
        tipo_gasto = ((tipos_gasto[idx] if idx < len(tipos_gasto) else "") or "GASTO").strip().upper()
        if tipo_gasto not in GASTOS_TIPOS:
            tipo_gasto = "GASTO"
        gasto = ComprobacionGasto(
            folio=_gastos_next_folio(),
            tipo_agrupacion=tipo_agrupacion,
            proyecto=proyecto,
            evento=evento,
            tipo_gasto=tipo_gasto,
            estatus=estatus,
            proveedor=((proveedores[idx] if idx < len(proveedores) else "") or "").strip() or None,
            concepto=concepto,
            referencia=((referencias[idx] if idx < len(referencias) else "") or "").strip() or (_solicitud_recurso_gasto_referencia(solicitud_recurso) if solicitud_recurso else None),
            solicitud_recurso_id=solicitud_recurso.id if solicitud_recurso else None,
            fecha_comprobante=_parse_date_or_none(fechas[idx] if idx < len(fechas) else "") or fecha_salida,
            fecha_registro=now,
            subtotal=subtotal,
            iva=iva,
            total=total,
            moneda=(((monedas[idx] if idx < len(monedas) else "") or "MXN").strip().upper()[:10] or "MXN"),
            metodo_pago=((metodos_pago[idx] if idx < len(metodos_pago) else "") or "").strip() or None,
            notas=((notas_rows[idx] if idx < len(notas_rows) else "") or "").strip() or None,
            ai_confianza=0,
            ai_resultado=None,
            responsable=responsable_salida,
            usuario_id=getattr(current_user, "id", None),
        )
        db.session.add(gasto)
        db.session.flush()
        try:
            uploaded = comprobantes[idx] if idx < len(comprobantes) else None
            adjunto = _gastos_save_upload(uploaded, gasto.id)
            if adjunto:
                db.session.add(adjunto)
        except ValueError as exc:
            db.session.rollback()
            flash(f"Renglon {idx + 1}: {exc}", "warning")
            return _gastos_redirect()
        gastos_creados.append(gasto)

    if not gastos_creados:
        flash("Captura al menos un renglon con concepto y total mayor a cero.", "warning")
        return _gastos_redirect()

    db.session.commit()
    grupo = proyecto if tipo_agrupacion == "PROYECTO" else evento
    if enviar_ahora:
        gastos_envio = gastos_creados
        if compra_agrupada and solicitud_recurso:
            gastos_envio = (
                ComprobacionGasto.query
                .filter(
                    ComprobacionGasto.solicitud_recurso_id == solicitud_recurso.id,
                    ComprobacionGasto.estatus == "PENDIENTE",
                    ComprobacionGasto.tipo_gasto != "RECURSO",
                )
                .order_by(ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
                .all()
            )
        for gasto in gastos_envio:
            gasto.estatus = "EN REVISION"
            gasto.actualizado_en = now_cdmx_naive()
        db.session.commit()
        errores_envio = []
        try:
            _send_gastos_group_review_email(gastos_envio)
        except Exception as exc:
            errores_envio.append(f"correo: {exc}")
            logger.exception("No se pudo enviar la comprobación de gastos %s", grupo)
        try:
            _send_gastos_group_review_push_hansel(gastos_envio)
        except Exception as exc:
            errores_envio.append(f"notificación: {exc}")
            logger.warning("No se pudo enviar la notificación de gastos %s: %s", grupo, exc)
        if errores_envio:
            flash(
                f"Los gastos quedaron en revisión, pero falló el envío de {'; '.join(errores_envio)}.",
                "warning",
            )
        else:
            flash(
                (
                    f"Se enviaron {len(gastos_envio)} gasto(s) juntos para revisión."
                    if compra_agrupada
                    else "El gasto se envió para revisión."
                ),
                "success",
            )
        return redirect(url_for("comprobar_gastos_fondos"))

    flash(
        f"Se guardaron {len(gastos_creados)} gasto(s) sin enviar notificaciones. "
        "Puedes continuar capturando y enviarlos cuando el expediente esté completo.",
        "success",
    )
    if f.get("origen") == "comprobar_fondos":
        return redirect(url_for("comprobar_gastos_fondos"))
    return _gastos_redirect()


@app.route("/gastos-viaticos/<int:gasto_id>/enviar", methods=["POST"])
@login_required
def gastos_viaticos_enviar(gasto_id: int):
    gasto = ComprobacionGasto.query.get_or_404(gasto_id)
    require_gasto_owner_or_admin(gasto)
    if _gastos_es_recurso(gasto):
        flash("Los fondos autorizados no se envían como comprobantes de gasto.", "warning")
        return _gastos_redirect()
    if (gasto.estatus or "").upper() != "PENDIENTE":
        flash(f"El gasto {gasto.folio or gasto.id} ya no está pendiente de envío.", "info")
        return _gastos_redirect()

    gasto.estatus = "EN REVISION"
    gasto.actualizado_en = now_cdmx_naive()
    db.session.commit()

    errores_envio: list[str] = []
    try:
        _send_gastos_group_review_email([gasto])
    except Exception as exc:
        errores_envio.append(f"correo: {exc}")
        logger.exception("No se pudo enviar el gasto pendiente %s por correo", gasto.folio or gasto.id)
    try:
        _send_gastos_group_review_push_hansel([gasto])
    except Exception as exc:
        errores_envio.append(f"notificación: {exc}")
        logger.warning("No se pudo enviar el push del gasto pendiente %s: %s", gasto.folio or gasto.id, exc)

    if errores_envio:
        flash(
            f"El gasto {gasto.folio or gasto.id} quedó en revisión, pero falló el envío de {'; '.join(errores_envio)}.",
            "warning",
        )
    else:
        flash(f"Gasto {gasto.folio or gasto.id} enviado a revisión y notificado correctamente.", "success")
    return _gastos_redirect()


@app.route("/gastos-viaticos/enviar-grupo", methods=["POST"])
@login_required
def gastos_viaticos_enviar_grupo():
    tipo_agrupacion = (request.form.get("tipo_agrupacion") or "").strip().upper()
    grupo = (request.form.get("grupo") or "").strip()
    fecha = (request.form.get("fecha") or "").strip()
    responsable = (request.form.get("responsable") or "").strip()
    solicitud_recurso_id = int(parse_float(request.form.get("solicitud_recurso_id"), 0) or 0)
    if solicitud_recurso_id:
        solicitud = SolicitudRecurso.query.get_or_404(solicitud_recurso_id)
        if not (_gastos_can_view_all() or solicitud.usuario_id == getattr(current_user, "id", None)):
            abort(403)
        gastos = (
            ComprobacionGasto.query
            .filter(
                ComprobacionGasto.solicitud_recurso_id == solicitud.id,
                ComprobacionGasto.estatus == "PENDIENTE",
                ComprobacionGasto.tipo_gasto != "RECURSO",
            )
            .order_by(ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
            .all()
        )
        grupo = solicitud.folio or grupo
    else:
        gastos = (
            _gastos_group_query(tipo_agrupacion, grupo, fecha, responsable)
            .order_by(ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
            .all()
        )
    if not gastos:
        flash("No hay gastos pendientes en esa salida para enviar a revision.", "info")
        return _gastos_redirect()
    for gasto in gastos:
        gasto.estatus = "EN REVISION"
        gasto.actualizado_en = now_cdmx_naive()
    db.session.commit()
    errores_envio: list[str] = []
    try:
        _send_gastos_group_review_email(gastos)
    except Exception as exc:
        errores_envio.append(f"correo: {exc}")
        try:
            logger.exception("No se pudo enviar correo de revision agrupada de gastos %s", grupo)
        except Exception:
            pass
    try:
        _send_gastos_group_review_push_hansel(gastos)
    except Exception as exc:
        errores_envio.append(f"notificación: {exc}")
        logger.warning("No se pudo enviar push de revision agrupada de gastos %s: %s", grupo, exc)
    if errores_envio:
        flash(
            f"La salida quedó en revisión, pero falló el envío de {'; '.join(errores_envio)}.",
            "warning",
        )
    else:
        flash(
            f"Salida '{grupo}' enviada en un solo correo y una sola notificación "
            f"con {len(gastos)} comprobante(s).",
            "success",
        )
    return _gastos_redirect()


@app.route("/gastos-viaticos/grupo")
@login_required
def gastos_viaticos_grupo_detalle():
    tipo_agrupacion = (request.args.get("tipo_agrupacion") or "").strip().upper()
    grupo = (request.args.get("grupo") or "").strip()
    fecha = (request.args.get("fecha") or "").strip()
    responsable = (request.args.get("responsable") or "").strip()
    solicitud_id = int(parse_float(request.args.get("solicitud_id"), 0) or 0)
    solicitud = SolicitudRecurso.query.get(solicitud_id) if solicitud_id else None
    if solicitud and not (_gastos_can_view_all() or solicitud.usuario_id == getattr(current_user, "id", None)):
        abort(403)
    if solicitud:
        tipo_agrupacion = "PROYECTO"
        grupo = solicitud.nombre or solicitud.proyecto or solicitud.folio or "Sin proyecto"
        fecha = _finanzas_fecha_input(solicitud.fecha or now_cdmx_naive())
        responsable = solicitud.solicitante or ""
        gastos = (
            _gastos_apply_user_scope(ComprobacionGasto.query)
            .filter(ComprobacionGasto.solicitud_recurso_id == solicitud.id)
            .order_by(ComprobacionGasto.tipo_gasto.desc(), ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
            .all()
        )
    else:
        gastos = (
            _gastos_group_all_query(tipo_agrupacion, grupo, fecha, responsable)
            .order_by(ComprobacionGasto.tipo_gasto.desc(), ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
            .all()
        )
        if not gastos:
            abort(404)

    for gasto in gastos:
        if solicitud is None and getattr(gasto, "solicitud_recurso", None):
            solicitud = gasto.solicitud_recurso
            break
    if solicitud is None:
        for gasto in gastos:
            if _gastos_es_recurso(gasto) and (gasto.referencia or "").startswith("SR:"):
                solicitud = SolicitudRecurso.query.filter_by(folio=(gasto.referencia or "")[3:]).first()
                break
    if solicitud:
        gastos = (
            _gastos_apply_user_scope(ComprobacionGasto.query)
            .filter(ComprobacionGasto.solicitud_recurso_id == solicitud.id)
            .order_by(ComprobacionGasto.tipo_gasto.desc(), ComprobacionGasto.fecha_comprobante.asc(), ComprobacionGasto.id.asc())
            .all()
        )

    aprobado = float(solicitud.total or 0) if solicitud else sum(float(g.total or 0) for g in gastos if _gastos_es_recurso(g) and (g.estatus or "") != "RECHAZADO")
    comprobado = sum(float(g.total or 0) for g in gastos if not _gastos_es_recurso(g) and (g.estatus or "") != "RECHAZADO")
    pendiente_revision = sum(float(g.total or 0) for g in gastos if not _gastos_es_recurso(g) and (g.estatus or "") in {"PENDIENTE", "EN REVISION"})
    saldo = aprobado - comprobado

    return render_template(
        "gastos_viaticos_grupo.html",
        title=f"Salida {grupo}",
        gastos=gastos,
        grupo=grupo,
        tipo_agrupacion=tipo_agrupacion,
        fecha=fecha,
        responsable=responsable,
        solicitud=solicitud,
        aprobado=aprobado,
        comprobado=comprobado,
        pendiente_revision=pendiente_revision,
        saldo=saldo,
        estatus_options=GASTOS_ESTATUS,
        gasto_tipos=tuple(item for item in GASTOS_TIPOS if item != "RECURSO"),
        gastos_badge_class=_gastos_badge_class,
        gastos_es_recurso=_gastos_es_recurso,
        gastos_monto_saldo=_gastos_monto_saldo,
        fecha_input=_finanzas_fecha_input,
        gastos_can_view_all=is_admin(),
    )


@app.route("/gastos-viaticos/<int:gasto_id>/detalle")
@login_required
def gastos_viaticos_detalle(gasto_id: int):
    gasto = ComprobacionGasto.query.get_or_404(gasto_id)
    require_gasto_view_access(gasto)
    return render_template(
        "gastos_viaticos_detalle.html",
        title=f"Comprobante {gasto.folio or gasto.id}",
        gasto=gasto,
        public_view=False,
        can_approve=is_hansel_or_admin(),
        approve_url=url_for("gastos_viaticos_marcar_aprobado", gasto_id=gasto.id),
        reject_url=url_for("gastos_viaticos_marcar_rechazado", gasto_id=gasto.id),
        gastos_badge_class=_gastos_badge_class,
    )


def _gastos_attachment_token_allows(gasto_id: int, token: str) -> bool:
    if not token:
        return False
    try:
        payload = _gastos_review_serializer().loads(token, max_age=60 * 60 * 24 * 45)
    except (BadSignature, SignatureExpired):
        return False
    action = (payload.get("action") or "").strip()
    if action not in {"view", "approve"}:
        return False
    if int(payload.get("gasto_id") or 0) == int(gasto_id):
        return True
    return int(gasto_id) in {
        int(item) for item in (payload.get("gasto_ids") or []) if str(item).isdigit()
    }


@app.route("/gastos-viaticos/adjuntos/<int:adjunto_id>")
def gastos_viaticos_adjunto(adjunto_id: int):
    adjunto = ComprobacionAdjunto.query.get_or_404(adjunto_id)
    gasto = adjunto.comprobacion
    if current_user.is_authenticated:
        require_gasto_view_access(gasto)
    elif not _gastos_attachment_token_allows(gasto.id, request.args.get("token") or ""):
        abort(403)

    disk_path = _upload_storage_path(adjunto.ruta)
    if not disk_path.is_file():
        # Compatibilidad con archivos creados localmente antes del cambio.
        legacy_path = (Path(app.static_folder or "static") / adjunto.ruta).resolve()
        if not legacy_path.is_file():
            abort(404)
        disk_path = legacy_path
    return send_file(
        disk_path,
        mimetype=adjunto.mime_type or None,
        download_name=adjunto.nombre_original or adjunto.nombre_archivo,
        conditional=True,
    )


@app.route("/gastos-viaticos/<int:gasto_id>/comprobante", methods=["POST"])
@login_required
def gastos_viaticos_reemplazar_comprobante(gasto_id: int):
    gasto = ComprobacionGasto.query.get_or_404(gasto_id)
    require_gastos_admin()
    uploaded = request.files.get("comprobante")
    if not uploaded or not (uploaded.filename or "").strip():
        flash("Selecciona el nuevo comprobante.", "warning")
        return redirect(url_for(
            "gastos_viaticos_grupo_detalle",
            tipo_agrupacion=gasto.tipo_agrupacion,
            grupo=_gastos_group_name(gasto),
            fecha=_gastos_fecha_key(gasto),
            responsable=gasto.responsable or "",
        ))

    anteriores = list(gasto.adjuntos or [])
    try:
        nuevo = _gastos_save_upload(uploaded, gasto.id)
        if nuevo is None:
            raise ValueError("Selecciona el nuevo comprobante.")
        for adjunto in anteriores:
            db.session.delete(adjunto)
        db.session.add(nuevo)
        gasto.actualizado_en = now_cdmx_naive()
        db.session.commit()
    except ValueError as exc:
        db.session.rollback()
        flash(str(exc), "warning")
        return redirect(url_for(
            "gastos_viaticos_grupo_detalle",
            tipo_agrupacion=gasto.tipo_agrupacion,
            grupo=_gastos_group_name(gasto),
            fecha=_gastos_fecha_key(gasto),
            responsable=gasto.responsable or "",
        ))

    for adjunto in anteriores:
        try:
            old_path = _upload_storage_path(adjunto.ruta)
            if old_path.is_file() and old_path != _upload_storage_path(nuevo.ruta):
                old_path.unlink()
        except Exception:
            logger.warning("No se pudo eliminar el comprobante anterior %s.", adjunto.ruta)

    flash(f"Comprobante de {gasto.folio or gasto.id} actualizado.", "success")
    return redirect(url_for(
        "gastos_viaticos_grupo_detalle",
        tipo_agrupacion=gasto.tipo_agrupacion,
        grupo=_gastos_group_name(gasto),
        fecha=_gastos_fecha_key(gasto),
        responsable=gasto.responsable or "",
    ))


@app.route("/gastos-viaticos/<int:gasto_id>/aprobar", methods=["POST"])
@login_required
def gastos_viaticos_marcar_aprobado(gasto_id: int):
    gasto = ComprobacionGasto.query.get_or_404(gasto_id)
    if not is_hansel_or_admin():
        abort(403)
    anterior = (gasto.estatus or "").strip().upper()
    gasto.estatus = "APROBADO"
    gasto.motivo_rechazo = None
    gasto.actualizado_en = now_cdmx_naive()
    db.session.commit()
    if anterior != "APROBADO":
        _notify_gastos_authorized_finanzas([gasto])
        _notify_gasto_resultado_solicitante(gasto)
    flash(f"Comprobacion {gasto.folio} aprobada.", "success")
    return redirect(url_for("gastos_viaticos_detalle", gasto_id=gasto.id))


@app.route("/gastos-viaticos/<int:gasto_id>/rechazar", methods=["POST"])
@login_required
def gastos_viaticos_marcar_rechazado(gasto_id: int):
    if not is_hansel_or_admin():
        abort(403)
    gasto = ComprobacionGasto.query.get_or_404(gasto_id)
    motivo = (request.form.get("motivo_rechazo") or "").strip()
    if not motivo:
        flash("Captura la razón del rechazo.", "warning")
        return redirect(url_for("gastos_viaticos_detalle", gasto_id=gasto.id))
    anterior = (gasto.estatus or "").strip().upper()
    gasto.estatus, gasto.motivo_rechazo, gasto.actualizado_en = "RECHAZADO", motivo, now_cdmx_naive()
    db.session.commit()
    if anterior != "RECHAZADO":
        _notify_gasto_resultado_solicitante(gasto)
    flash(f"Comprobación {gasto.folio} rechazada y solicitante notificado.", "success")
    return redirect(url_for("gastos_viaticos_detalle", gasto_id=gasto.id))


@app.route("/gastos-viaticos/revision/<int:gasto_id>")
def gastos_viaticos_revision(gasto_id: int):
    gasto = _gastos_load_from_token(gasto_id, request.args.get("token"), "view")
    token = request.args.get("token") or ""
    return render_template(
        "gastos_viaticos_detalle.html",
        title=f"Comprobante {gasto.folio or gasto.id}",
        gasto=gasto,
        public_view=True,
        attachment_token=token,
        approve_url=url_for("gastos_viaticos_revision_aprobar", gasto_id=gasto.id, token=token),
        gastos_badge_class=_gastos_badge_class,
    )


@app.route("/gastos-viaticos/revision/<int:gasto_id>/aprobar")
def gastos_viaticos_revision_aprobar(gasto_id: int):
    gasto = _gastos_load_from_token(gasto_id, request.args.get("token"), "approve")
    anterior = (gasto.estatus or "").strip().upper()
    gasto.estatus = "APROBADO"
    gasto.actualizado_en = now_cdmx_naive()
    db.session.commit()
    if anterior != "APROBADO":
        _notify_gastos_authorized_finanzas([gasto])
    token = request.args.get("token") or ""
    return render_template(
        "gastos_viaticos_detalle.html",
        title=f"Comprobante {gasto.folio or gasto.id}",
        gasto=gasto,
        public_view=True,
        approved_now=True,
        attachment_token=token,
        approve_url=url_for("gastos_viaticos_revision_aprobar", gasto_id=gasto.id, token=token),
        gastos_badge_class=_gastos_badge_class,
    )


@app.route("/gastos-viaticos/revision-grupo")
def gastos_viaticos_revision_grupo():
    token = request.args.get("token") or ""
    gastos = _gastos_load_group_from_token(token, "view")
    if not gastos:
        abort(404)
    return render_template(
        "gastos_viaticos_revision_grupo.html",
        title="Salida de gastos",
        gastos=gastos,
        public_view=True,
        attachment_token=token,
        approved_now=False,
        grupo=_gastos_group_name(gastos[0]),
        fecha=_gastos_fecha_base(gastos[0]),
        total_salida=sum(float(gasto.total or 0) for gasto in gastos),
        approve_url=url_for("gastos_viaticos_revision_grupo_aprobar", token=token),
        gastos_badge_class=_gastos_badge_class,
    )


@app.route("/gastos-viaticos/revision-grupo/aprobar")
def gastos_viaticos_revision_grupo_aprobar():
    token = request.args.get("token") or ""
    gastos = _gastos_load_group_from_token(token, "approve")
    if not gastos:
        abort(404)
    now = now_cdmx_naive()
    newly_approved = []
    for gasto in gastos:
        anterior = (gasto.estatus or "").strip().upper()
        gasto.estatus = "APROBADO"
        gasto.actualizado_en = now
        if anterior != "APROBADO":
            newly_approved.append(gasto)
    db.session.commit()
    _notify_gastos_authorized_finanzas(newly_approved)
    return render_template(
        "gastos_viaticos_revision_grupo.html",
        title="Salida de gastos",
        gastos=gastos,
        public_view=True,
        attachment_token=token,
        approved_now=True,
        grupo=_gastos_group_name(gastos[0]),
        fecha=_gastos_fecha_base(gastos[0]),
        total_salida=sum(float(gasto.total or 0) for gasto in gastos),
        approve_url=url_for("gastos_viaticos_revision_grupo_aprobar", token=token),
        gastos_badge_class=_gastos_badge_class,
    )


@app.route("/gastos-viaticos/<int:gasto_id>/actualizar", methods=["POST"])
@login_required
def gastos_viaticos_actualizar(gasto_id: int):
    gasto = ComprobacionGasto.query.get_or_404(gasto_id)
    require_gastos_admin()
    f = request.form
    estatus = (f.get("estatus") or gasto.estatus or "PENDIENTE").strip().upper()
    if estatus not in GASTOS_ESTATUS:
        flash("Selecciona un estatus valido.", "warning")
        return _gastos_redirect()
    motivo_rechazo = (f.get("motivo_rechazo") or "").strip()
    if estatus == "RECHAZADO" and not motivo_rechazo:
        flash("Captura la razón del rechazo.", "warning")
        return _gastos_redirect()

    anterior = (gasto.estatus or "").strip().upper()
    gasto.estatus = estatus
    gasto.motivo_rechazo = motivo_rechazo if estatus == "RECHAZADO" else None
    gasto.proveedor = (f.get("proveedor") or "").strip() or None
    gasto.concepto = (f.get("concepto") or "").strip() or gasto.concepto
    gasto.proyecto = (f.get("proyecto") or "").strip() or None
    gasto.evento = (f.get("evento") or "").strip() or None
    gasto.referencia = (f.get("referencia") or "").strip() or None
    gasto.fecha_comprobante = _parse_date_or_none(f.get("fecha_comprobante"))
    gasto.subtotal = fmt(parse_float(f.get("subtotal"), 0))
    gasto.iva = fmt(parse_float(f.get("iva"), 0))
    gasto.total = fmt(parse_float(f.get("total"), 0))
    gasto.moneda = (f.get("moneda") or "MXN").strip().upper()[:10] or "MXN"
    gasto.metodo_pago = (f.get("metodo_pago") or "").strip() or None
    gasto.notas = (f.get("notas") or "").strip() or None
    gasto.responsable = (f.get("responsable") or "").strip() or gasto.responsable
    gasto.actualizado_en = now_cdmx_naive()

    uploaded = request.files.get("comprobante")
    anteriores = []
    nuevo = None
    try:
        if uploaded and (uploaded.filename or "").strip():
            anteriores = list(gasto.adjuntos or [])
            nuevo = _gastos_save_upload(uploaded, gasto.id)
            if nuevo is None:
                raise ValueError("No se pudo guardar el nuevo comprobante.")
            for adjunto in anteriores:
                db.session.delete(adjunto)
            db.session.add(nuevo)
        db.session.commit()
    except ValueError as exc:
        db.session.rollback()
        flash(str(exc), "warning")
        return _gastos_redirect()

    if nuevo is not None:
        for adjunto in anteriores:
            try:
                old_path = _upload_storage_path(adjunto.ruta)
                if old_path.is_file() and old_path != _upload_storage_path(nuevo.ruta):
                    old_path.unlink()
            except Exception:
                logger.warning("No se pudo eliminar el comprobante anterior %s.", adjunto.ruta)
    if estatus == "APROBADO" and anterior != "APROBADO":
        _notify_gastos_authorized_finanzas([gasto])
        _notify_gasto_resultado_solicitante(gasto)
    elif estatus == "RECHAZADO" and anterior != "RECHAZADO":
        _notify_gasto_resultado_solicitante(gasto)
    flash(f"Comprobacion {gasto.folio} actualizada.", "success")
    return _gastos_redirect()


@app.route("/gastos-viaticos/<int:gasto_id>/eliminar", methods=["POST"])
@login_required
def gastos_viaticos_eliminar(gasto_id: int):
    gasto = ComprobacionGasto.query.get_or_404(gasto_id)
    require_gastos_admin()
    folio = gasto.folio or f"#{gasto.id}"
    db.session.delete(gasto)
    db.session.commit()
    flash(f"Comprobacion {folio} eliminada.", "success")
    return _gastos_redirect()


def _finanzas_redirect():
    return redirect(request.referrer or url_for("finanzas_index"))


@app.route("/finanzas")
@login_required
def finanzas_index():
    q = (request.args.get("q") or "").strip()
    estatus = (request.args.get("estatus") or "").strip().upper()

    query = MovimientoFinanciero.query.filter(MovimientoFinanciero.categoria == FINANZAS_CATEGORIA_CREDITO)
    if q:
        like = f"%{q}%"
        query = query.filter(or_(
            MovimientoFinanciero.folio.ilike(like),
            MovimientoFinanciero.contraparte.ilike(like),
            MovimientoFinanciero.concepto.ilike(like),
            MovimientoFinanciero.proyecto.ilike(like),
            MovimientoFinanciero.referencia.ilike(like),
        ))
    if estatus:
        if estatus == "VENCIDO":
            query = query.filter(
                MovimientoFinanciero.saldo > 0,
                MovimientoFinanciero.estatus.notin_(["PAGADO", "CANCELADO"]),
                MovimientoFinanciero.fecha_vencimiento < now_cdmx_naive(),
            )
        else:
            query = query.filter(MovimientoFinanciero.estatus == estatus)

    movimientos = query.order_by(
        MovimientoFinanciero.fecha_vencimiento.is_(None),
        MovimientoFinanciero.fecha_vencimiento.asc(),
        MovimientoFinanciero.fecha.desc(),
        MovimientoFinanciero.id.desc(),
    ).all()

    activos = [
        m for m in MovimientoFinanciero.query.filter_by(categoria=FINANZAS_CATEGORIA_CREDITO).all()
        if _finanzas_estatus_real(m) not in {"PAGADO", "CANCELADO"}
    ]
    saldo_total = sum(float(m.saldo or 0) for m in activos)
    monto_total = sum(float(m.monto or 0) for m in MovimientoFinanciero.query.filter_by(categoria=FINANZAS_CATEGORIA_CREDITO).all())
    pagado_total = sum(_finanzas_pagado(m) for m in MovimientoFinanciero.query.filter_by(categoria=FINANZAS_CATEGORIA_CREDITO).all())
    vencido = sum(float(m.saldo or 0) for m in activos if _finanzas_estatus_real(m) == "VENCIDO")
    por_vencer_30 = sum(
        float(m.saldo or 0)
        for m in activos
        if m.fecha_vencimiento and 0 <= _finanzas_dias_restantes(m) <= 30
    )
    pagos_recientes = (
        MovimientoFinancieroPago.query
        .join(MovimientoFinanciero)
        .filter(MovimientoFinanciero.categoria == FINANZAS_CATEGORIA_CREDITO)
        .order_by(MovimientoFinancieroPago.fecha.desc(), MovimientoFinancieroPago.id.desc())
        .limit(12)
        .all()
    )
    pagos_credito = (
        MovimientoFinancieroPago.query
        .filter(MovimientoFinancieroPago.movimiento_id.in_([m.id for m in movimientos] or [0]))
        .order_by(MovimientoFinancieroPago.fecha.desc(), MovimientoFinancieroPago.id.desc())
        .all()
    )
    pagos_por_credito: dict[int, list[MovimientoFinancieroPago]] = {}
    for pago in pagos_credito:
        pagos_por_credito.setdefault(pago.movimiento_id, []).append(pago)

    return render_template(
        "finanzas.html",
        title="Creditos",
        creditos=movimientos,
        pagos_recientes=pagos_recientes,
        pagos_por_credito=pagos_por_credito,
        estatus_options=FINANZAS_ESTATUS,
        q=q,
        estatus=estatus,
        saldo_total=saldo_total,
        monto_total=monto_total,
        pagado_total=pagado_total,
        vencido=vencido,
        por_vencer_30=por_vencer_30,
        finanzas_estatus_real=_finanzas_estatus_real,
        finanzas_badge_class=_finanzas_badge_class,
        finanzas_category_label=_finanzas_category_label,
        finanzas_fecha_input=_finanzas_fecha_input,
        finanzas_dias_restantes=_finanzas_dias_restantes,
        finanzas_pagado=_finanzas_pagado,
        finanzas_porcentaje_pagado=_finanzas_porcentaje_pagado,
        finanzas_porcentaje_tiempo=_finanzas_porcentaje_tiempo,
        finanzas_tiempo_estado=_finanzas_tiempo_estado,
    )


@app.route("/finanzas/crear", methods=["POST"])
@login_required
def finanzas_crear():
    f = request.form
    contraparte = (f.get("contraparte") or "").strip()
    concepto = (f.get("concepto") or "").strip()
    monto = fmt(parse_float(f.get("monto"), 0))
    if not contraparte or not concepto or monto <= 0:
        flash("Captura quien otorgo el credito, concepto y monto mayor a cero.", "warning")
        return _finanzas_redirect()

    fecha = _parse_date_or_none(f.get("fecha")) or now_cdmx_naive()
    dias_credito = max(0, int(parse_float(f.get("dias_credito"), 0)))
    fecha_vencimiento = _parse_date_or_none(f.get("fecha_vencimiento"))
    if not fecha_vencimiento and dias_credito:
        fecha_vencimiento = fecha + timedelta(days=dias_credito)

    mov = MovimientoFinanciero(
        folio=_finanzas_next_folio(),
        categoria=FINANZAS_CATEGORIA_CREDITO,
        estatus="PENDIENTE",
        contraparte=contraparte,
        concepto=concepto,
        proyecto=(f.get("proyecto") or "").strip() or None,
        referencia=(f.get("referencia") or "").strip() or None,
        fecha=fecha,
        fecha_vencimiento=fecha_vencimiento,
        dias_credito=dias_credito,
        monto=monto,
        saldo=monto,
        moneda=(f.get("moneda") or "MXN").strip().upper()[:10] or "MXN",
        notas=(f.get("notas") or "").strip() or None,
        responsable=responsable_actual() or None,
        usuario_id=getattr(current_user, "id", None),
    )
    db.session.add(mov)
    db.session.commit()
    flash(f"Credito {mov.folio} registrado.", "success")
    return _finanzas_redirect()


@app.route("/finanzas/<int:mov_id>/actualizar", methods=["POST"])
@login_required
def finanzas_actualizar(mov_id: int):
    mov = MovimientoFinanciero.query.get_or_404(mov_id)
    f = request.form
    contraparte = (f.get("contraparte") or "").strip()
    concepto = (f.get("concepto") or "").strip()
    estatus = (f.get("estatus") or "").strip().upper()
    monto = fmt(parse_float(f.get("monto"), 0))
    saldo = fmt(parse_float(f.get("saldo"), 0))

    if estatus not in FINANZAS_ESTATUS:
        flash("Selecciona un estatus valido.", "warning")
        return _finanzas_redirect()
    if not contraparte or not concepto or monto <= 0:
        flash("Captura quien otorgo el credito, concepto y monto mayor a cero.", "warning")
        return _finanzas_redirect()

    fecha = _parse_date_or_none(f.get("fecha")) or mov.fecha or now_cdmx_naive()
    dias_credito = max(0, int(parse_float(f.get("dias_credito"), 0)))
    fecha_vencimiento = _parse_date_or_none(f.get("fecha_vencimiento"))
    if not fecha_vencimiento and dias_credito:
        fecha_vencimiento = fecha + timedelta(days=dias_credito)

    if estatus in {"PAGADO", "CANCELADO"}:
        saldo = 0.0
    else:
        saldo = min(max(0.0, saldo), monto)
        if saldo <= 0:
            estatus = "PAGADO"
        elif saldo < monto and estatus == "PENDIENTE":
            estatus = "PARCIAL"

    mov.categoria = FINANZAS_CATEGORIA_CREDITO
    mov.estatus = estatus
    mov.contraparte = contraparte
    mov.concepto = concepto
    mov.proyecto = (f.get("proyecto") or "").strip() or None
    mov.referencia = (f.get("referencia") or "").strip() or None
    mov.fecha = fecha
    mov.fecha_vencimiento = fecha_vencimiento
    mov.dias_credito = dias_credito
    mov.monto = monto
    mov.saldo = saldo
    mov.moneda = (f.get("moneda") or "MXN").strip().upper()[:10] or "MXN"
    mov.notas = (f.get("notas") or "").strip() or None
    mov.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash(f"Credito {mov.folio} actualizado.", "success")
    return _finanzas_redirect()


@app.route("/finanzas/<int:mov_id>/eliminar", methods=["POST"])
@login_required
def finanzas_eliminar(mov_id: int):
    mov = MovimientoFinanciero.query.get_or_404(mov_id)
    folio = mov.folio or f"#{mov.id}"
    db.session.delete(mov)
    db.session.commit()
    flash(f"Credito {folio} eliminado.", "success")
    return _finanzas_redirect()


@app.route("/finanzas/<int:mov_id>/abono", methods=["POST"])
@login_required
def finanzas_abono(mov_id: int):
    mov = MovimientoFinanciero.query.get_or_404(mov_id)
    abono = fmt(parse_float(request.form.get("abono"), 0))
    if abono <= 0:
        flash("Captura un abono mayor a cero.", "warning")
        return _finanzas_redirect()
    abono = min(abono, float(mov.saldo or 0))
    fecha_pago = _parse_date_or_none(request.form.get("fecha_pago")) or now_cdmx_naive()
    referencia = (request.form.get("referencia_pago") or "").strip() or None
    nota = (request.form.get("nota_abono") or "").strip() or None
    pago = MovimientoFinancieroPago(
        movimiento=mov,
        fecha=fecha_pago,
        monto=abono,
        referencia=referencia,
        notas=nota,
        responsable=responsable_actual() or None,
        usuario_id=getattr(current_user, "id", None),
    )
    db.session.add(pago)
    mov.saldo = fmt(max(0.0, float(mov.saldo or 0) - abono))
    mov.estatus = "PAGADO" if mov.saldo <= 0 else "PARCIAL"
    mov.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash("Pago registrado.", "success")
    return _finanzas_redirect()


@app.route("/finanzas/<int:mov_id>/estatus", methods=["POST"])
@login_required
def finanzas_estatus(mov_id: int):
    mov = MovimientoFinanciero.query.get_or_404(mov_id)
    estatus = (request.form.get("estatus") or "").strip().upper()
    if estatus not in FINANZAS_ESTATUS:
        flash("Estatus invalido.", "warning")
        return _finanzas_redirect()
    mov.estatus = estatus
    if estatus == "PAGADO":
        mov.saldo = 0.0
    elif estatus == "CANCELADO":
        mov.saldo = 0.0
    mov.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash("Estatus del credito actualizado.", "success")
    return _finanzas_redirect()


@app.route("/finanzas/export.xlsx")
@login_required
def finanzas_export_xlsx():
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")

    movimientos = (
        MovimientoFinanciero.query
        .filter_by(categoria=FINANZAS_CATEGORIA_CREDITO)
        .order_by(MovimientoFinanciero.fecha.desc(), MovimientoFinanciero.id.desc())
        .all()
    )
    wb = Workbook()
    ws = wb.active
    ws.title = "Creditos"
    ws.append([
        "Folio", "Otorgante", "Concepto", "Estatus", "Fecha credito", "Vencimiento",
        "Dias credito", "Dias restantes", "Monto", "Pagado", "Saldo", "Moneda",
        "Referencia", "Responsable", "Notas",
    ])
    for mov in movimientos:
        ws.append([
            mov.folio or "",
            mov.contraparte or "",
            mov.concepto or "",
            _finanzas_estatus_real(mov),
            mov.fecha.strftime("%d/%m/%Y") if mov.fecha else "",
            mov.fecha_vencimiento.strftime("%d/%m/%Y") if mov.fecha_vencimiento else "",
            int(mov.dias_credito or 0),
            _finanzas_dias_restantes(mov),
            float(mov.monto or 0),
            _finanzas_pagado(mov),
            float(mov.saldo or 0),
            mov.moneda or "MXN",
            mov.referencia or "",
            mov.responsable or "",
            mov.notas or "",
        ])
    ws_pagos = wb.create_sheet("Pagos")
    ws_pagos.append(["Credito", "Otorgante", "Fecha pago", "Monto", "Referencia", "Responsable", "Notas"])
    pagos = (
        MovimientoFinancieroPago.query
        .join(MovimientoFinanciero)
        .filter(MovimientoFinanciero.categoria == FINANZAS_CATEGORIA_CREDITO)
        .order_by(MovimientoFinancieroPago.fecha.desc(), MovimientoFinancieroPago.id.desc())
        .all()
    )
    for pago in pagos:
        ws_pagos.append([
            pago.movimiento.folio if pago.movimiento else "",
            pago.movimiento.contraparte if pago.movimiento else "",
            pago.fecha.strftime("%d/%m/%Y") if pago.fecha else "",
            float(pago.monto or 0),
            pago.referencia or "",
            pago.responsable or "",
            pago.notas or "",
        ])
    for sheet in (ws, ws_pagos):
        for cell in sheet[1]:
            cell.font = Font(bold=True, color="FFFFFF")
            cell.fill = PatternFill("solid", fgColor=MAR_BLUE_XLSX)
            cell.alignment = Alignment(horizontal="center")
    for col in ("I", "J", "K"):
        for cell in ws[col][1:]:
            cell.number_format = '"$"#,##0.00'
    for cell in ws_pagos["D"][1:]:
        cell.number_format = '"$"#,##0.00'
    for idx, width in enumerate([18, 30, 36, 16, 14, 14, 14, 14, 16, 16, 16, 10, 20, 18, 44], start=1):
        ws.column_dimensions[get_column_letter(idx)].width = width
    for idx, width in enumerate([18, 30, 14, 16, 24, 18, 44], start=1):
        ws_pagos.column_dimensions[get_column_letter(idx)].width = width

    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    return Response(
        bio.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="creditos_recibidos_{stamp}.xlsx"'},
    )


def _orden_compra_next_folio() -> str:
    year = now_cdmx_naive().year
    prefix = f"OC-{year}-"
    latest = (
        OrdenCompra.query
        .filter(OrdenCompra.folio.like(f"{prefix}%"))
        .order_by(OrdenCompra.id.desc())
        .first()
    )
    if latest and latest.folio:
        try:
            seq = int(latest.folio.rsplit("-", 1)[-1]) + 1
        except Exception:
            seq = latest.id + 1
    else:
        seq = 1
    return f"{prefix}{seq:04d}"


def _orden_compra_recalcular(orden: OrdenCompra) -> None:
    subtotal = 0.0
    for partida in orden.partidas:
        partida.cantidad = fmt(partida.cantidad or 0)
        partida.precio_unitario = fmt(partida.precio_unitario or 0)
        partida.subtotal = fmt(partida.cantidad * partida.precio_unitario)
        subtotal += partida.subtotal
    orden.subtotal = fmt(subtotal)
    descuento_porc = min(100.0, max(0.0, parse_float(getattr(orden, "descuento_total", 0), 0)))
    orden.descuento_total = fmt(descuento_porc)
    descuento_monto = fmt(orden.subtotal * (descuento_porc / 100.0))
    base_iva = max(0.0, orden.subtotal - descuento_monto)
    orden.iva_porc = fmt(orden.iva_porc if orden.iva_porc is not None else 16.0)
    orden.iva_monto = fmt(base_iva * (orden.iva_porc / 100.0))
    orden.total = fmt(base_iva + orden.iva_monto)
    orden.actualizado_en = now_cdmx_naive()


def _orden_compra_actualizar_estatus_recepcion(orden: OrdenCompra) -> None:
    if orden.estatus in {"CANCELADA", "FACTURADA", "PAGADA"}:
        return
    total_pedido = sum(float(p.cantidad or 0) for p in orden.partidas)
    total_recibido = sum(float(p.cantidad_recibida or 0) for p in orden.partidas)
    if total_pedido <= 0 or total_recibido <= 0:
        return
    orden.estatus = "RECIBIDA COMPLETA" if total_recibido + 0.0001 >= total_pedido else "PARCIALMENTE RECIBIDA"


def _provider_options_for_orders() -> list[str]:
    values = []
    for row in _load_provider_numbers():
        empresa = (row.get("empresa") or "").strip()
        razon = (row.get("razon_social_poliutech") or "").strip()
        if empresa:
            values.append(empresa)
        elif razon:
            values.append(razon)
    return sorted(set(values), key=str.lower)


def _orden_compra_guardar_archivo(uploaded, orden: OrdenCompra, prefijo: str) -> str | None:
    if not uploaded or not (uploaded.filename or "").strip():
        return None
    filename = secure_filename(uploaded.filename or "")
    if not filename or "." not in filename:
        raise ValueError("El archivo debe ser PDF o imagen.")
    ext = filename.rsplit(".", 1)[-1].lower()
    if ext not in ORDEN_COMPRA_UPLOAD_EXTS:
        raise ValueError("Solo se permiten archivos PDF o imagen.")

    upload_dir = Path(app.static_folder or "static") / "uploads" / "ordenes_compra"
    upload_dir.mkdir(parents=True, exist_ok=True)
    stamp = now_cdmx_naive().strftime("%Y%m%d%H%M%S")
    folio = secure_filename(orden.folio or f"oc_{orden.id}")
    saved_name = f"{folio}_{prefijo}_{stamp}.{ext}"
    uploaded.save(upload_dir / saved_name)
    return f"uploads/ordenes_compra/{saved_name}"


def _reportes_diarios_can_view_all() -> bool:
    return has_permission("reportes.ver_todos")


def _evaluacion_departamental_can_view() -> bool:
    return has_permission("reportes.evaluacion_departamental")


def _reportes_diarios_query():
    query = ReporteDiario.query
    if not _reportes_diarios_can_view_all():
        query = query.filter(ReporteDiario.usuario_id == getattr(current_user, "id", None))
    return query


def _reporte_diario_score(reporte: ReporteDiario) -> tuple[int, list[str], list[str]]:
    payload = _reporte_diario_payload(reporte)
    cumplimiento_score = {
        "100%": 100,
        "80-99%": 90,
        "60-79%": 70,
        "MENOR A 60%": 45,
    }.get((reporte.cumplimiento or "").upper(), 0)
    semaforo_score = {
        "SIN INCIDENCIAS": 100,
        "RIESGOS IDENTIFICADOS": 70,
        "REQUIERE INTERVENCION INMEDIATA": 35,
    }.get((reporte.semaforo or "").upper(), 0)

    actividades = payload["actividades"]
    avances = []
    terminadas = 0
    pendientes = 0
    fortalezas = []
    debilidades = []
    for item in actividades:
        estatus = (item.get("estatus") or "").upper()
        if estatus == "TERMINADA":
            terminadas += 1
        if estatus == "PENDIENTE":
            pendientes += 1
            actividad = (item.get("actividad") or "").strip()
            if actividad:
                debilidades.append(f"Pendiente: {actividad}")
        try:
            avance = float(item.get("avance") or 0)
            if avance > 0:
                avances.append(max(0, min(100, avance)))
        except Exception:
            pass

    actividad_score = round(sum(avances) / len(avances)) if avances else (100 if actividades and pendientes == 0 else 0)
    score = round((cumplimiento_score * 0.35) + (actividad_score * 0.4) + (semaforo_score * 0.25))

    if terminadas:
        fortalezas.append(f"{terminadas} actividades terminadas")
    for punto in payload["puntos"]:
        impacto = (punto.get("impacto") or "").strip()
        if impacto:
            fortalezas.append(impacto)
    for riesgo in payload["riesgos"]:
        situacion = (riesgo.get("situacion") or "").strip()
        if situacion:
            debilidades.append(situacion)
    if reporte.apoyo_direccion:
        debilidades.append(f"Apoyo requerido: {reporte.apoyo_direccion.strip()}")
    if (reporte.semaforo or "").upper() == "REQUIERE INTERVENCION INMEDIATA":
        debilidades.append("Requiere intervencion inmediata")

    return score, fortalezas[:5], debilidades[:5]


def _departamento_reporte_diario(reporte: ReporteDiario) -> str:
    puesto = (reporte.puesto or "").strip()
    if puesto:
        return puesto
    return "Sin departamento"


def _evaluacion_nivel(score: int, alertas: int = 0) -> str:
    if alertas >= 2 and score < 80:
        return "Atencion prioritaria"
    if score >= 90:
        return "Sobresaliente"
    if score >= 80:
        return "Fuerte"
    if score >= 70:
        return "Estable con seguimiento"
    if score >= 60:
        return "En riesgo"
    return "Critico"


def _evaluacion_reportes_filtrados():
    fecha_ini_raw = (request.args.get("fecha_ini") or "").strip()
    fecha_fin_raw = (request.args.get("fecha_fin") or "").strip()
    departamento = (request.args.get("departamento") or "").strip()
    colaborador = (request.args.get("colaborador") or "").strip()
    fecha_fin = _parse_date_or_none(fecha_fin_raw) or now_cdmx_naive()
    fecha_ini = _parse_date_or_none(fecha_ini_raw) or (fecha_fin - timedelta(days=30))
    start = fecha_ini.replace(hour=0, minute=0, second=0, microsecond=0)
    end = fecha_fin.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)

    query = ReporteDiario.query.filter(ReporteDiario.fecha >= start, ReporteDiario.fecha < end)
    if departamento:
        query = query.filter(ReporteDiario.puesto.ilike(f"%{departamento}%"))
    if colaborador:
        query = query.filter(ReporteDiario.colaborador.ilike(f"%{colaborador}%"))

    reportes = query.order_by(ReporteDiario.fecha.desc(), ReporteDiario.id.desc()).all()
    evaluacion = _evaluacion_departamentos(reportes)
    empleado_seleccionado = None
    if colaborador:
        colaborador_l = colaborador.lower()
        exactos = [item for item in evaluacion["colaboradores"] if item["nombre"].lower() == colaborador_l]
        empleado_seleccionado = exactos[0] if exactos else (evaluacion["colaboradores"][0] if len(evaluacion["colaboradores"]) == 1 else None)

    return {
        "fecha_ini": start,
        "fecha_fin": end - timedelta(days=1),
        "departamento": departamento,
        "colaborador": colaborador,
        "reportes": reportes,
        "evaluacion": evaluacion,
        "empleado_seleccionado": empleado_seleccionado,
    }


def _evaluacion_departamentos(reportes: list[ReporteDiario]) -> dict:
    departamentos: dict[str, dict] = {}
    colaboradores: dict[str, dict] = {}
    semaforo_counts = {status: 0 for status in REPORTE_DIARIO_SEMAFORO}
    cumplimiento_counts = {status: 0 for status in REPORTE_DIARIO_CUMPLIMIENTO}
    timeline: dict[str, dict[str, int]] = {}

    for reporte in reportes:
        score, fortalezas, debilidades = _reporte_diario_score(reporte)
        departamento = _departamento_reporte_diario(reporte)
        dep = departamentos.setdefault(departamento, {
            "nombre": departamento,
            "reportes": 0,
            "score_total": 0,
            "riesgos": 0,
            "intervenciones": 0,
            "fortalezas": {},
            "debilidades": {},
            "colaboradores": set(),
        })
        dep["reportes"] += 1
        dep["score_total"] += score
        dep["colaboradores"].add(reporte.colaborador or "Sin colaborador")
        if (reporte.semaforo or "").upper() == "RIESGOS IDENTIFICADOS":
            dep["riesgos"] += 1
        if (reporte.semaforo or "").upper() == "REQUIERE INTERVENCION INMEDIATA":
            dep["intervenciones"] += 1
        for item in fortalezas:
            dep["fortalezas"][item] = dep["fortalezas"].get(item, 0) + 1
        for item in debilidades:
            dep["debilidades"][item] = dep["debilidades"].get(item, 0) + 1

        col_key = (reporte.colaborador or "Sin colaborador").strip()
        col = colaboradores.setdefault(col_key, {
            "nombre": col_key,
            "departamento": departamento,
            "reportes": 0,
            "score_total": 0,
            "ultimo_reporte": reporte,
            "alertas": 0,
            "fortalezas": {},
            "debilidades": {},
            "semaforo_counts": {status: 0 for status in REPORTE_DIARIO_SEMAFORO},
            "cumplimiento_counts": {status: 0 for status in REPORTE_DIARIO_CUMPLIMIENTO},
            "reportes_rows": [],
        })
        col["reportes"] += 1
        col["score_total"] += score
        if reporte.fecha and (not col["ultimo_reporte"].fecha or reporte.fecha > col["ultimo_reporte"].fecha):
            col["ultimo_reporte"] = reporte
        if (reporte.semaforo or "").upper() != "SIN INCIDENCIAS":
            col["alertas"] += 1
        for item in fortalezas:
            col["fortalezas"][item] = col["fortalezas"].get(item, 0) + 1
        for item in debilidades:
            col["debilidades"][item] = col["debilidades"].get(item, 0) + 1
        col["reportes_rows"].append({
            "id": reporte.id,
            "folio": reporte.folio,
            "fecha": reporte.fecha,
            "periodo": _reporte_semanal_periodo(reporte),
            "score": score,
            "cumplimiento": reporte.cumplimiento,
            "semaforo": reporte.semaforo,
        })

        semaforo = (reporte.semaforo or "SIN INCIDENCIAS").upper()
        if semaforo in semaforo_counts:
            semaforo_counts[semaforo] += 1
        if semaforo in col["semaforo_counts"]:
            col["semaforo_counts"][semaforo] += 1
        cumplimiento = (reporte.cumplimiento or "").upper()
        if cumplimiento in cumplimiento_counts:
            cumplimiento_counts[cumplimiento] += 1
        if cumplimiento in col["cumplimiento_counts"]:
            col["cumplimiento_counts"][cumplimiento] += 1
        if reporte.fecha:
            week_start, _ = _reporte_semanal_rango(reporte.fecha)
            week = week_start.strftime("%Y-%m-%d")
            timeline.setdefault(week, {status: 0 for status in REPORTE_DIARIO_SEMAFORO})
            if semaforo in timeline[week]:
                timeline[week][semaforo] += 1

    for dep in departamentos.values():
        dep["score"] = round(dep["score_total"] / dep["reportes"]) if dep["reportes"] else 0
        dep["nivel"] = _evaluacion_nivel(dep["score"], dep["riesgos"] + dep["intervenciones"])
        dep["colaboradores_count"] = len(dep["colaboradores"])
        dep["fortalezas_top"] = sorted(dep["fortalezas"].items(), key=lambda item: item[1], reverse=True)[:4]
        dep["debilidades_top"] = sorted(dep["debilidades"].items(), key=lambda item: item[1], reverse=True)[:4]

    for col in colaboradores.values():
        col["score"] = round(col["score_total"] / col["reportes"]) if col["reportes"] else 0
        col["nivel"] = _evaluacion_nivel(col["score"], col["alertas"])
        col["fortalezas_top"] = sorted(col["fortalezas"].items(), key=lambda item: item[1], reverse=True)[:5]
        col["debilidades_top"] = sorted(col["debilidades"].items(), key=lambda item: item[1], reverse=True)[:5]
        col["reportes_rows"] = sorted(col["reportes_rows"], key=lambda item: item["fecha"] or datetime.min)
        col["chart_labels"] = [
            (item["fecha"].strftime("%d/%m") if item["fecha"] else item["folio"] or "")
            for item in col["reportes_rows"]
        ]
        col["chart_scores"] = [item["score"] for item in col["reportes_rows"]]

    dept_list = sorted(departamentos.values(), key=lambda item: item["score"], reverse=True)
    col_list = sorted(colaboradores.values(), key=lambda item: (item["alertas"], -item["score"]), reverse=True)
    return {
        "departamentos": dept_list,
        "colaboradores": col_list,
        "semaforo_counts": semaforo_counts,
        "cumplimiento_counts": cumplimiento_counts,
        "timeline": [{"fecha": day, **values} for day, values in sorted(timeline.items())],
    }


@app.route("/reportes-diarios/evaluacion")
@app.route("/reportes-semanales/evaluacion")
@login_required
def reportes_diarios_evaluacion():
    if not _evaluacion_departamental_can_view():
        abort(403)

    contexto = _evaluacion_reportes_filtrados()
    reportes = contexto["reportes"]
    evaluacion = contexto["evaluacion"]
    empleado_seleccionado = contexto["empleado_seleccionado"]
    departamento = contexto["departamento"]
    colaborador = contexto["colaborador"]
    departamentos_options = [
        row[0] or "Sin departamento"
        for row in db.session.query(ReporteDiario.puesto).distinct().order_by(ReporteDiario.puesto.asc()).all()
    ]
    colaboradores_options = [
        row[0]
        for row in db.session.query(ReporteDiario.colaborador).distinct().order_by(ReporteDiario.colaborador.asc()).all()
        if row[0]
    ]

    return render_template(
        "reportes_diarios_evaluacion.html",
        title="Evaluacion departamental",
        reportes=reportes,
        evaluacion=evaluacion,
        fecha_ini=contexto["fecha_ini"].strftime("%Y-%m-%d"),
        fecha_fin=contexto["fecha_fin"].strftime("%Y-%m-%d"),
        departamento=departamento,
        colaborador=colaborador,
        empleado_seleccionado=empleado_seleccionado,
        evaluacion_nivel=_evaluacion_nivel,
        departamentos_options=departamentos_options,
        colaboradores_options=colaboradores_options,
        semaforo_options=REPORTE_DIARIO_SEMAFORO,
        cumplimiento_options=REPORTE_DIARIO_CUMPLIMIENTO,
        reporte_semanal_periodo=_reporte_semanal_periodo,
    )


@app.route("/reportes-diarios/evaluacion/export.xlsx")
@app.route("/reportes-semanales/evaluacion/export.xlsx")
@login_required
def reportes_diarios_evaluacion_export_xlsx():
    if not _evaluacion_departamental_can_view():
        abort(403)
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")

    contexto = _evaluacion_reportes_filtrados()
    reportes = contexto["reportes"]
    evaluacion = contexto["evaluacion"]
    empleado = contexto["empleado_seleccionado"]
    fecha_ini = contexto["fecha_ini"].strftime("%d/%m/%Y")
    fecha_fin = contexto["fecha_fin"].strftime("%d/%m/%Y")
    vista = empleado["nombre"] if empleado else "Global"
    total_reportes = len(reportes)
    total_departamentos = len(evaluacion["departamentos"])
    promedio = round(sum(dep["score"] for dep in evaluacion["departamentos"]) / total_departamentos) if total_departamentos else 0
    score_vista = empleado["score"] if empleado else promedio
    alertas = evaluacion["semaforo_counts"].get("RIESGOS IDENTIFICADOS", 0) + evaluacion["semaforo_counts"].get("REQUIERE INTERVENCION INMEDIATA", 0)

    wb = Workbook()
    ws = wb.active
    ws.title = "Resumen"
    header_fill = PatternFill("solid", fgColor=MAR_BLUE_XLSX)
    light_fill = PatternFill("solid", fgColor="EAF1FB")
    danger_fill = PatternFill("solid", fgColor="FCE4E4")
    border = Border(
        left=Side(style="thin", color="D9E2EF"),
        right=Side(style="thin", color="D9E2EF"),
        top=Side(style="thin", color="D9E2EF"),
        bottom=Side(style="thin", color="D9E2EF"),
    )

    def style_header(row_idx: int):
        for cell in ws[row_idx]:
            cell.font = Font(bold=True, color="FFFFFF")
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal="center")
            cell.border = border

    def append_kv(sheet, key: str, value: object):
        sheet.append([key, value])
        sheet.cell(sheet.max_row, 1).font = Font(bold=True)
        sheet.cell(sheet.max_row, 1).fill = light_fill
        for cell in sheet[sheet.max_row]:
            cell.border = border

    ws.append(["Reporte de evaluacion por reportes semanales"])
    ws["A1"].font = Font(bold=True, size=16, color=MAR_BLUE_XLSX)
    ws.merge_cells("A1:D1")
    ws.append([])
    append_kv(ws, "Periodo", f"{fecha_ini} - {fecha_fin}")
    append_kv(ws, "Vista", vista)
    append_kv(ws, "Departamento / puesto", contexto["departamento"] or "Todos")
    append_kv(ws, "Reportes analizados", total_reportes)
    append_kv(ws, "Score", f"{score_vista}%")
    append_kv(ws, "Nivel", _evaluacion_nivel(score_vista, alertas if not empleado else empleado["alertas"]))
    append_kv(ws, "Alertas", alertas if not empleado else empleado["alertas"])
    ws.append([])
    ws.append(["Criterio", "Peso", "Como se interpreta"])
    style_header(ws.max_row)
    criterios = [
        ["Cumplimiento de la semana", "35%", "Indicador declarado en el reporte: 100%, 80-99%, 60-79% o menor a 60%."],
        ["Avance de actividades", "40%", "Promedio de avances capturados y actividades terminadas/pendientes."],
        ["Riesgo operativo", "25%", "Semaforo del reporte: sin incidencias, riesgos identificados o intervencion inmediata."],
        ["Fortalezas", "Cualitativo", "Impactos positivos, resultados obtenidos y actividades terminadas recurrentes."],
        ["Debilidades", "Cualitativo", "Pendientes, riesgos, apoyos requeridos y alertas recurrentes."],
    ]
    for row in criterios:
        ws.append(row)
        for cell in ws[ws.max_row]:
            cell.border = border
            cell.alignment = Alignment(wrap_text=True, vertical="top")

    ws_dep = wb.create_sheet("Departamentos")
    ws_dep.append(["Departamento", "Reportes", "Colaboradores", "Score", "Nivel", "Riesgos", "Intervenciones", "Fortalezas", "Debilidades"])
    for cell in ws_dep[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = header_fill
        cell.border = border
    for dep in evaluacion["departamentos"]:
        ws_dep.append([
            dep["nombre"],
            dep["reportes"],
            dep["colaboradores_count"],
            dep["score"],
            dep["nivel"],
            dep["riesgos"],
            dep["intervenciones"],
            "; ".join(item for item, count in dep["fortalezas_top"]),
            "; ".join(item for item, count in dep["debilidades_top"]),
        ])
        for cell in ws_dep[ws_dep.max_row]:
            cell.border = border
            cell.alignment = Alignment(wrap_text=True, vertical="top")

    ws_emp = wb.create_sheet("Empleados")
    ws_emp.append(["Empleado", "Departamento", "Reportes", "Score", "Nivel", "Alertas", "Fortalezas", "Debilidades", "Ultimo reporte"])
    for cell in ws_emp[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = header_fill
        cell.border = border
    for col in evaluacion["colaboradores"]:
        ultimo = col["ultimo_reporte"]
        ws_emp.append([
            col["nombre"],
            col["departamento"],
            col["reportes"],
            col["score"],
            col["nivel"],
            col["alertas"],
            "; ".join(item for item, count in col["fortalezas_top"]),
            "; ".join(item for item, count in col["debilidades_top"]),
            f"{ultimo.folio or ultimo.id} - {_reporte_semanal_periodo(ultimo)}",
        ])
        for cell in ws_emp[ws_emp.max_row]:
            cell.border = border
            cell.alignment = Alignment(wrap_text=True, vertical="top")
        if col["alertas"]:
            ws_emp.cell(ws_emp.max_row, 6).fill = danger_fill

    ws_rep = wb.create_sheet("Reportes")
    ws_rep.append(["Periodo", "Folio", "Empleado", "Departamento", "Score", "Nivel", "Cumplimiento", "Semaforo", "Fortalezas", "Debilidades"])
    for cell in ws_rep[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = header_fill
        cell.border = border
    for reporte in reportes:
        score, fortalezas, debilidades = _reporte_diario_score(reporte)
        alerta_reporte = 1 if (reporte.semaforo or "").upper() != "SIN INCIDENCIAS" else 0
        ws_rep.append([
            _reporte_semanal_periodo(reporte),
            reporte.folio or reporte.id,
            reporte.colaborador or "",
            _departamento_reporte_diario(reporte),
            score,
            _evaluacion_nivel(score, alerta_reporte),
            reporte.cumplimiento or "",
            reporte.semaforo or "",
            "; ".join(fortalezas),
            "; ".join(debilidades),
        ])
        for cell in ws_rep[ws_rep.max_row]:
            cell.border = border
            cell.alignment = Alignment(wrap_text=True, vertical="top")
        if alerta_reporte:
            ws_rep.cell(ws_rep.max_row, 8).fill = danger_fill

    for sheet in wb.worksheets:
        widths = {
            1: 24,
            2: 22,
            3: 16,
            4: 18,
            5: 16,
            6: 16,
            7: 34,
            8: 34,
            9: 34,
            10: 34,
        }
        for col_idx, width in widths.items():
            sheet.column_dimensions[get_column_letter(col_idx)].width = width
        sheet.freeze_panes = "A2"

    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    filename = f"evaluacion_reportes_semanales_{stamp}.xlsx"
    return Response(
        bio.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.route("/reportes-diarios")
@app.route("/reportes-semanales")
@login_required
def reportes_diarios_index():
    q = (request.args.get("q") or "").strip()
    semaforo = (request.args.get("semaforo") or "").strip().upper()
    fecha_raw = (request.args.get("fecha") or "").strip()
    fecha = _parse_date_or_none(fecha_raw)

    query = _reportes_diarios_query()
    if q:
        like = f"%{q}%"
        query = query.filter(or_(
            ReporteDiario.folio.ilike(like),
            ReporteDiario.colaborador.ilike(like),
            ReporteDiario.puesto.ilike(like),
            ReporteDiario.actividades_json.ilike(like),
            ReporteDiario.observaciones.ilike(like),
        ))
    if semaforo in REPORTE_DIARIO_SEMAFORO:
        query = query.filter(ReporteDiario.semaforo == semaforo)
    if fecha:
        start, end = _reporte_semanal_rango(fecha)
        query = query.filter(ReporteDiario.fecha >= start, ReporteDiario.fecha < end)

    reportes = query.filter(ReporteDiario.estatus != "BORRADOR").order_by(
        ReporteDiario.fecha.desc(), ReporteDiario.hora_envio.desc(), ReporteDiario.id.desc()
    ).all()
    borradores = _reportes_diarios_query().filter(
        ReporteDiario.estatus == "BORRADOR"
    ).order_by(ReporteDiario.actualizado_en.desc(), ReporteDiario.id.desc()).all()

    borrador_edicion = None
    editar_id = request.args.get("editar", type=int)
    if editar_id:
        # La misma consulta que permite ver un reporte permite editarlo. Así los
        # reportes históricos y los visibles con permiso global no quedan fuera.
        borrador_edicion = _reportes_diarios_query().filter(
            ReporteDiario.id == editar_id,
        ).first_or_404()
    borrador_payload = _reporte_diario_payload(borrador_edicion) if borrador_edicion else {
        "actividades": [],
        "puntos": [],
        "prioridades": [],
        "tiempos": [],
        "riesgos": [],
    }
    kanban = {status: [] for status in REPORTE_DIARIO_SEMAFORO}
    for reporte in reportes:
        kanban.setdefault(reporte.semaforo or "SIN INCIDENCIAS", []).append(reporte)

    semana_actual, semana_siguiente = _reporte_semanal_rango(now_cdmx_naive())
    ultimo_reporte_semana = ReporteDiario.query.filter(
        ReporteDiario.usuario_id == getattr(current_user, "id", None),
        ReporteDiario.estatus != "BORRADOR",
        ReporteDiario.fecha >= semana_actual,
        ReporteDiario.fecha < semana_siguiente,
    ).order_by(ReporteDiario.hora_envio.desc(), ReporteDiario.id.desc()).first()

    fecha_desde_form = borrador_edicion.fecha if borrador_edicion and borrador_edicion.fecha else semana_actual
    if borrador_edicion and borrador_edicion.fecha_fin:
        fecha_hasta_form = borrador_edicion.fecha_fin
    elif borrador_edicion and borrador_edicion.fecha:
        fecha_hasta_form = _reporte_semanal_rango(borrador_edicion.fecha)[1] - timedelta(days=1)
    else:
        fecha_hasta_form = semana_siguiente - timedelta(days=1)

    return render_template(
        "reportes_diarios.html",
        title="Reportes semanales",
        reportes=reportes,
        borradores=borradores,
        borrador_edicion=borrador_edicion,
        borrador_payload=borrador_payload,
        kanban=kanban,
        q=q,
        semaforo=semaforo,
        fecha=fecha_raw,
        semaforo_options=REPORTE_DIARIO_SEMAFORO,
        cumplimiento_options=REPORTE_DIARIO_CUMPLIMIENTO,
        actividad_estatus_options=REPORTE_DIARIO_ACTIVIDAD_ESTATUS,
        fecha_desde_form=fecha_desde_form.strftime("%Y-%m-%d"),
        fecha_hasta_form=fecha_hasta_form.strftime("%Y-%m-%d"),
        responsable_default=responsable_actual() or "",
        ultimo_reporte_semana=ultimo_reporte_semana,
        reporte_semanal_periodo=_reporte_semanal_periodo,
        can_view_all=_reportes_diarios_can_view_all(),
    )


@app.route("/reportes-diarios/crear", methods=["POST"])
@app.route("/reportes-semanales/crear", methods=["POST"])
@login_required
def reporte_diario_crear():
    accion = (request.form.get("accion") or "enviar").strip().lower()
    guardar_borrador = accion == "guardar"
    reporte_id = request.form.get("reporte_id", type=int)
    reporte_form = _reporte_diario_from_form(request.form)

    reporte = None
    reporte_ya_enviado = False
    if reporte_id:
        reporte = _reportes_diarios_query().filter(
            ReporteDiario.id == reporte_id,
        ).first_or_404()
        reporte_ya_enviado = reporte.estatus != "BORRADOR"

        for field in (
            "colaborador", "puesto", "fecha", "fecha_fin", "cumplimiento", "semaforo",
            "actividades_json", "puntos_importantes_json",
            "prioridades_siguientes_json", "tiempos_json",
            "problemas_riesgos_json", "apoyo_direccion", "observaciones",
        ):
            setattr(reporte, field, getattr(reporte_form, field))
    else:
        reporte = reporte_form

    if reporte.fecha_fin and reporte.fecha_fin < reporte.fecha:
        message = "La fecha 'Hasta el día' debe ser igual o posterior a 'Desde el día'."
        if guardar_borrador or request.accept_mimetypes.best == "application/json":
            return jsonify(ok=False, message=message), 400
        flash(message, "warning")
        return redirect(url_for("reportes_diarios_index"))

    if not reporte.colaborador:
        if guardar_borrador or request.accept_mimetypes.best == "application/json":
            return jsonify(ok=False, message="Captura el colaborador del reporte."), 400
        flash("Captura el colaborador del reporte.", "warning")
        return redirect(url_for("reportes_diarios_index"))
    if (not guardar_borrador or reporte_ya_enviado) and not _json_loads_list(reporte.actividades_json):
        flash("Agrega al menos una actividad realizada.", "warning")
        return redirect(url_for("reportes_diarios_index"))

    if guardar_borrador:
        reporte.estatus = "ENVIADO" if reporte_ya_enviado else "BORRADOR"
        db.session.add(reporte)
        db.session.commit()
        return jsonify(
            ok=True,
            reporte_id=reporte.id,
            folio=reporte.folio,
            estatus=reporte.estatus,
        )

    reporte.estatus = "ENVIADO"
    reporte.hora_envio = now_cdmx_naive()
    db.session.add(reporte)
    db.session.commit()
    if reporte_ya_enviado:
        flash(f"Reporte {reporte.folio} actualizado correctamente.", "success")
    else:
        email_error = _notify_reporte_diario_created(reporte)
        if email_error:
            flash(f"Reporte {reporte.folio} guardado, pero no se pudo enviar el correo: {email_error}", "warning")
        else:
            flash(f"Reporte {reporte.folio} enviado correctamente.", "success")
    return redirect(url_for("reporte_diario_detalle", reporte_id=reporte.id))


@app.route("/reportes-diarios/<int:reporte_id>")
@app.route("/reportes-semanales/<int:reporte_id>")
@login_required
def reporte_diario_detalle(reporte_id: int):
    reporte = _reportes_diarios_query().filter(ReporteDiario.id == reporte_id).first_or_404()
    return render_template(
        "reporte_diario_detalle.html",
        title=f"Reporte {reporte.folio}",
        reporte=reporte,
        payload=_reporte_diario_payload(reporte),
        periodo_semanal=_reporte_semanal_periodo(reporte),
    )


@app.route("/reportes-diarios/<int:reporte_id>/eliminar", methods=["POST"])
@app.route("/reportes-semanales/<int:reporte_id>/eliminar", methods=["POST"])
@login_required
def reporte_diario_eliminar(reporte_id: int):
    reporte = _reportes_diarios_query().filter(ReporteDiario.id == reporte_id).first_or_404()
    if not (_reportes_diarios_can_view_all() or reporte.usuario_id == getattr(current_user, "id", None)):
        abort(403)
    folio = reporte.folio or f"#{reporte.id}"
    db.session.delete(reporte)
    db.session.commit()
    flash(f"Reporte {folio} eliminado.", "success")
    return redirect(url_for("reportes_diarios_index"))


@app.route("/solicitudes-recursos")
@login_required
def solicitudes_recursos_index():
    q = (request.args.get("q") or "").strip()
    estatus = (request.args.get("estatus") or "").strip().upper()

    query = SolicitudRecurso.query
    if q:
        like = f"%{q}%"
        query = query.filter(or_(
            SolicitudRecurso.folio.ilike(like),
            SolicitudRecurso.nombre.ilike(like),
            SolicitudRecurso.solicitante.ilike(like),
            SolicitudRecurso.proyecto.ilike(like),
            SolicitudRecurso.notas.ilike(like),
            SolicitudRecurso.partidas.any(SolicitudRecursoPartida.concepto.ilike(like)),
        ))
    if estatus:
        query = query.filter(SolicitudRecurso.estatus == estatus)

    solicitudes = query.order_by(SolicitudRecurso.fecha.desc(), SolicitudRecurso.id.desc()).all()
    status_counts = {status: SolicitudRecurso.query.filter_by(estatus=status).count() for status in SOLICITUD_RECURSO_ESTATUS}
    total_visible = fmt(sum(float(s.total or 0) for s in solicitudes))

    return render_template(
        "solicitudes_recursos.html",
        title="Fondos",
        solicitudes=solicitudes,
        estatus_options=SOLICITUD_RECURSO_ESTATUS,
        status_counts=status_counts,
        total_visible=total_visible,
        q=q,
        estatus=estatus,
        project_options=_known_project_names(),
        can_manage_fondos=is_hansel_or_admin(),
    )


@app.route("/solicitudes-recursos/crear", methods=["POST"])
@login_required
def solicitud_recurso_crear():
    f = request.form
    nombre = (f.get("nombre") or "").strip()
    if not nombre:
        flash("Asigna un nombre único a la solicitud de fondos.", "warning")
        return redirect(url_for("solicitudes_recursos_index"))
    nombre_repetido = SolicitudRecurso.query.filter(
        db.func.lower(db.func.trim(SolicitudRecurso.nombre)) == nombre.lower()
    ).first()
    if nombre_repetido:
        flash(
            f"Ya existe una solicitud llamada '{nombre}'. Usa un nombre diferente; no se permiten nombres repetidos.",
            "warning",
        )
        return redirect(url_for("solicitudes_recursos_index"))
    proyecto = (f.get("proyecto") or "").strip()
    if not proyecto:
        flash("Selecciona o captura el proyecto para agrupar la solicitud de fondos.", "warning")
        return redirect(url_for("solicitudes_recursos_index"))

    solicitud = SolicitudRecurso(
        folio=_solicitud_recurso_next_folio(),
        nombre=nombre,
        fecha=now_cdmx_naive(),
        solicitante=(f.get("solicitante") or responsable_actual() or "").strip() or None,
        proyecto=proyecto,
        estatus="SOLICITADA",
        notas=(f.get("notas") or "").strip() or None,
        usuario_id=getattr(current_user, "id", None),
    )
    db.session.add(solicitud)

    cantidades = f.getlist("cantidad[]")
    conceptos = f.getlist("descripcion[]") or f.getlist("concepto[]")
    importes = f.getlist("importe[]")
    total_rows = max(len(cantidades), len(conceptos), len(importes))
    for idx in range(total_rows):
        concepto = (conceptos[idx] if idx < len(conceptos) else "").strip()
        cantidad = parse_float(cantidades[idx] if idx < len(cantidades) else 0, 0)
        importe = parse_float(importes[idx] if idx < len(importes) else 0, 0)
        if not concepto or cantidad <= 0:
            continue
        total_partida = fmt(cantidad * importe)
        solicitud.partidas.append(SolicitudRecursoPartida(
            cantidad=fmt(cantidad),
            concepto=concepto,
            importe=fmt(importe),
            total=total_partida,
        ))

    if not solicitud.partidas:
        db.session.rollback()
        flash("Agrega al menos un renglon con cantidad y descripcion.", "warning")
        return redirect(url_for("solicitudes_recursos_index"))

    _solicitud_recurso_recalcular(solicitud)
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        flash(
            f"Ya existe una solicitud llamada '{nombre}'. Usa un nombre diferente.",
            "warning",
        )
        return redirect(url_for("solicitudes_recursos_index"))
    email_recipients, email_error = _notify_solicitud_recurso_created(solicitud)
    if email_error:
        flash(
            f"Solicitud {solicitud.folio} registrada, pero el correo no pudo enviarse: {email_error}",
            "warning",
        )
    else:
        flash(
            f"Solicitud {solicitud.folio} registrada y correo enviado a: {', '.join(email_recipients)}.",
            "success",
        )
    return redirect(url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id))


@app.route("/solicitudes-recursos/<int:solicitud_id>")
@login_required
def solicitud_recurso_detalle(solicitud_id: int):
    solicitud = SolicitudRecurso.query.get_or_404(solicitud_id)
    return render_template(
        "solicitud_recurso_detalle.html",
        title=f"Solicitud {solicitud.folio}",
        solicitud=solicitud,
        cliente_info=_cliente_seguimiento_payload(
            nombre=solicitud.solicitante,
            responsable=solicitud.solicitante,
            titulo="Datos del cliente / solicitud",
            extras=[{"label": "Proyecto / obra", "value": solicitud.proyecto}],
        ),
        estatus_options=SOLICITUD_RECURSO_ESTATUS,
        can_manage_fondos=is_hansel_or_admin(),
        can_edit_solicitud=_solicitud_recurso_can_edit(solicitud),
        can_edit_notas=_solicitud_recurso_can_edit_notes(solicitud),
        project_options=_known_project_names(),
    )


@app.route("/solicitudes-recursos/<int:solicitud_id>/editar", methods=["POST"])
@login_required
def solicitud_recurso_editar(solicitud_id: int):
    solicitud = SolicitudRecurso.query.get_or_404(solicitud_id)
    detail_url = url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id)
    edit_url = f"{detail_url}?editar=1#editarSolicitud"
    if (solicitud.estatus or "").strip().upper() != "SOLICITADA":
        flash("Solo se puede editar una solicitud mientras espera autorización.", "warning")
        return redirect(detail_url)
    if not _solicitud_recurso_can_edit(solicitud):
        abort(403)

    f = request.form
    nombre = (f.get("nombre") or "").strip()
    proyecto = (f.get("proyecto") or "").strip()
    solicitante = (f.get("solicitante") or "").strip()
    fecha_raw = (f.get("fecha") or "").strip()
    if not nombre:
        flash("Asigna un nombre a la solicitud de fondos.", "warning")
        return redirect(edit_url)
    if not proyecto:
        flash("Selecciona o captura el proyecto de la solicitud.", "warning")
        return redirect(edit_url)
    if not solicitante:
        flash("Indica quién solicita el fondo.", "warning")
        return redirect(edit_url)
    try:
        fecha = datetime.fromisoformat(fecha_raw)
    except ValueError:
        flash("Captura una fecha y hora válidas para la solicitud.", "warning")
        return redirect(edit_url)

    nombre_repetido = SolicitudRecurso.query.filter(
        SolicitudRecurso.id != solicitud.id,
        db.func.lower(db.func.trim(SolicitudRecurso.nombre)) == nombre.lower(),
    ).first()
    if nombre_repetido:
        flash(f"Ya existe una solicitud llamada '{nombre}'. Usa un nombre diferente.", "warning")
        return redirect(edit_url)

    cantidades = f.getlist("cantidad[]")
    conceptos = f.getlist("descripcion[]") or f.getlist("concepto[]")
    importes = f.getlist("importe[]")
    parsed_rows: list[tuple[float, str, float]] = []
    total_rows = max(len(cantidades), len(conceptos), len(importes))
    for idx in range(total_rows):
        raw_cantidad = cantidades[idx] if idx < len(cantidades) else ""
        concepto = (conceptos[idx] if idx < len(conceptos) else "").strip()
        raw_importe = importes[idx] if idx < len(importes) else ""
        if not (str(raw_cantidad).strip() or concepto or str(raw_importe).strip()):
            continue
        cantidad = parse_float(raw_cantidad, 0)
        importe = parse_float(raw_importe, -1)
        if not concepto or cantidad <= 0 or importe < 0:
            flash("Cada partida debe tener descripción, cantidad mayor a cero e importe válido.", "warning")
            return redirect(edit_url)
        parsed_rows.append((fmt(cantidad), concepto, fmt(importe)))
    if not parsed_rows:
        flash("Agrega al menos una partida a la solicitud.", "warning")
        return redirect(edit_url)

    solicitud.nombre = nombre
    solicitud.proyecto = proyecto
    solicitud.solicitante = solicitante
    solicitud.fecha = fecha
    solicitud.notas = (f.get("notas") or "").strip() or None
    solicitud.partidas.clear()
    for cantidad, concepto, importe in parsed_rows:
        solicitud.partidas.append(SolicitudRecursoPartida(
            cantidad=cantidad,
            concepto=concepto,
            importe=importe,
            total=fmt(cantidad * importe),
        ))
    _solicitud_recurso_recalcular(solicitud)
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        flash(f"Ya existe una solicitud llamada '{nombre}'. Usa un nombre diferente.", "warning")
        return redirect(edit_url)
    flash(f"Solicitud {solicitud.folio} actualizada. El nuevo total es ${solicitud.total:,.2f}.", "success")
    return redirect(detail_url)


@app.route("/solicitudes-recursos/<int:solicitud_id>/notas", methods=["POST"])
@login_required
def solicitud_recurso_editar_notas(solicitud_id: int):
    solicitud = SolicitudRecurso.query.get_or_404(solicitud_id)
    if not _solicitud_recurso_can_edit_notes(solicitud):
        abort(403)
    solicitud.notas = (request.form.get("notas") or "").strip() or None
    solicitud.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash(f"Notas de la solicitud {solicitud.folio} actualizadas.", "success")
    return redirect(url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id) + "#datosSolicitud")


@app.route("/solicitudes-recursos/<int:solicitud_id>/comprobar")
@login_required
def solicitud_recurso_comprobar(solicitud_id: int):
    solicitud = SolicitudRecurso.query.get_or_404(solicitud_id)
    if not (_gastos_can_view_all() or solicitud.usuario_id == getattr(current_user, "id", None)):
        abort(403)
    if (solicitud.estatus or "").upper() != "AUTORIZADA":
        flash("El fondo debe estar autorizado antes de registrar comprobantes.", "warning")
        return redirect(url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id))
    return redirect(url_for(
        "gastos_viaticos_grupo_detalle",
        solicitud_id=solicitud.id,
    ))


@app.route("/solicitudes-recursos/<int:solicitud_id>/eliminar", methods=["POST"])
@login_required
def solicitud_recurso_eliminar(solicitud_id: int):
    if not has_permission("fondos.gestionar_solicitudes"):
        abort(403)
    solicitud = SolicitudRecurso.query.get_or_404(solicitud_id)
    folio = solicitud.folio or str(solicitud.id)
    db.session.delete(solicitud)
    db.session.commit()
    flash(f"Solicitud {folio} eliminada.", "success")
    return redirect(url_for("solicitudes_recursos_index"))


@app.route("/solicitudes-recursos/<int:solicitud_id>/estatus", methods=["POST"])
@login_required
def solicitud_recurso_estatus(solicitud_id: int):
    if not is_hansel_or_admin():
        abort(403)
    solicitud = SolicitudRecurso.query.get_or_404(solicitud_id)
    nuevo = (request.form.get("estatus") or "").strip().upper()
    if nuevo not in SOLICITUD_RECURSO_ESTATUS:
        flash("Estatus no valido.", "warning")
        return redirect(url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id))
    if nuevo == "AUTORIZADA" and not (solicitud.proyecto or "").strip():
        flash("La solicitud necesita proyecto para registrarse automaticamente en gastos.", "warning")
        return redirect(url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id))
    motivo = (request.form.get("motivo_rechazo") or "").strip()
    if nuevo == "RECHAZADA" and not motivo:
        flash("Captura la razón del rechazo.", "warning")
        return redirect(url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id))
    anterior = (solicitud.estatus or "").strip().upper()
    solicitud.estatus = nuevo
    solicitud.motivo_rechazo = motivo if nuevo == "RECHAZADA" else None
    solicitud.actualizado_en = now_cdmx_naive()
    gasto = _solicitud_recurso_registrar_gasto(solicitud) if nuevo == "AUTORIZADA" else None
    db.session.commit()
    email_errors = []
    if nuevo in {"AUTORIZADA", "RECHAZADA"} and anterior != nuevo:
        error = _notify_solicitud_recurso_resultado(solicitud)
        if error:
            email_errors.append(f"aviso al solicitante: {error}")
    if nuevo == "AUTORIZADA" and anterior != nuevo:
        error = _notify_solicitud_recurso_autorizada_finanzas(solicitud)
        if error:
            email_errors.append(f"aviso a Finanzas: {error}")
    if email_errors:
        flash(f"Estatus actualizado, pero falló el correo ({'; '.join(email_errors)}).", "warning")
    elif gasto:
        flash(f"Estatus actualizado. Se registro en gastos como {gasto.folio}.", "success")
    else:
        flash("Estatus actualizado.", "success")
    return redirect(url_for("solicitud_recurso_detalle", solicitud_id=solicitud.id))


@app.route("/ordenes-compra")
@login_required
def ordenes_compra_index():
    q = (request.args.get("q") or "").strip()
    estatus = (request.args.get("estatus") or "").strip().upper()
    proveedor = (request.args.get("proveedor") or "").strip()

    query = OrdenCompra.query
    if q:
        like = f"%{q}%"
        query = query.filter(or_(
            OrdenCompra.folio.ilike(like),
            OrdenCompra.proveedor.ilike(like),
            OrdenCompra.notas.ilike(like),
        ))
    if estatus:
        query = query.filter(OrdenCompra.estatus == estatus)
    if proveedor:
        query = query.filter(OrdenCompra.proveedor == proveedor)

    ordenes = query.order_by(OrdenCompra.fecha.desc(), OrdenCompra.id.desc()).all()
    productos = InventarioProducto.query.filter_by(activo=True).order_by(InventarioProducto.nombre.asc()).all()
    proveedor_options = _provider_options_for_orders()
    status_counts = {status: OrdenCompra.query.filter_by(estatus=status).count() for status in ORDEN_COMPRA_ESTATUS}

    return render_template(
        "ordenes_compra.html",
        title="Ordenes de compra",
        ordenes=ordenes,
        productos=productos,
        proveedor_options=proveedor_options,
        estatus_options=ORDEN_COMPRA_ESTATUS,
        status_counts=status_counts,
        q=q,
        estatus=estatus,
        proveedor=proveedor,
    )


@app.route("/ordenes-compra/crear", methods=["POST"])
@login_required
def orden_compra_crear():
    f = request.form
    proveedor = (f.get("proveedor") or "").strip()
    if not proveedor:
        flash("Captura el proveedor de la orden.", "warning")
        return redirect(url_for("ordenes_compra_index"))

    orden = OrdenCompra(
        folio=_orden_compra_next_folio(),
        proveedor=proveedor,
        numero_cliente_proveedor=(f.get("numero_cliente_proveedor") or "").strip() or None,
        contacto=(f.get("contacto") or "").strip() or None,
        telefono=(f.get("telefono") or "").strip() or None,
        correo=(f.get("correo") or "").strip() or None,
        fecha=now_cdmx_naive(),
        fecha_entrega=_parse_date_or_none(f.get("fecha_entrega")),
        forma_pago=(f.get("forma_pago") or "CONTADO").strip().upper(),
        estatus="BORRADOR",
        descuento_total=fmt(parse_float(f.get("descuento_total"), 0)),
        iva_porc=fmt(parse_float(f.get("iva_porc"), 16.0)),
        condiciones=(f.get("condiciones") or "").strip() or None,
        notas=(f.get("notas") or "").strip() or None,
        responsable=responsable_actual() or None,
        usuario_id=getattr(current_user, "id", None),
    )
    db.session.add(orden)

    producto_ids = f.getlist("producto_id[]")
    descripciones = f.getlist("descripcion[]")
    unidades = f.getlist("unidad[]")
    cantidades = f.getlist("cantidad[]")
    precios = f.getlist("precio_unitario[]")
    observaciones = f.getlist("observaciones[]")

    total_rows = max(len(producto_ids), len(descripciones), len(cantidades), len(precios))
    for idx in range(total_rows):
        producto = None
        producto_id = producto_ids[idx] if idx < len(producto_ids) else ""
        if producto_id:
            producto = InventarioProducto.query.get(int(producto_id))

        descripcion = (descripciones[idx] if idx < len(descripciones) else "").strip()
        unidad = (unidades[idx] if idx < len(unidades) else "").strip()
        cantidad = parse_float(cantidades[idx] if idx < len(cantidades) else 0, 0)
        precio = parse_float(precios[idx] if idx < len(precios) else 0, 0)
        if producto:
            descripcion = descripcion or producto.nombre
            unidad = unidad or producto.unidad or "pieza"
            if precio <= 0:
                precio = float(producto.costo_unitario or 0)
        if not descripcion or cantidad <= 0:
            continue

        orden.partidas.append(OrdenCompraPartida(
            inventario_producto_id=producto.id if producto else None,
            codigo=(producto.codigo if producto else None),
            descripcion=descripcion,
            unidad=unidad or "pieza",
            cantidad=fmt(cantidad),
            cantidad_recibida=0.0,
            precio_unitario=fmt(precio),
            observaciones=(observaciones[idx] if idx < len(observaciones) else "").strip() or None,
        ))

    if not orden.partidas:
        db.session.rollback()
        flash("Agrega al menos una partida con cantidad mayor a cero.", "warning")
        return redirect(url_for("ordenes_compra_index"))

    _orden_compra_recalcular(orden)
    db.session.commit()
    flash(f"Orden {orden.folio} creada.", "success")
    return redirect(url_for("orden_compra_detalle", orden_id=orden.id))


@app.route("/ordenes-compra/<int:orden_id>")
@login_required
def orden_compra_detalle(orden_id: int):
    orden = OrdenCompra.query.get_or_404(orden_id)
    productos = InventarioProducto.query.filter_by(activo=True).order_by(InventarioProducto.nombre.asc()).all()
    return render_template(
        "orden_compra_detalle.html",
        title=f"Orden {orden.folio}",
        orden=orden,
        productos=productos,
        estatus_options=ORDEN_COMPRA_ESTATUS,
    )


@app.route("/ordenes-compra/<int:orden_id>/actualizar", methods=["POST"])
@login_required
def orden_compra_actualizar(orden_id: int):
    orden = OrdenCompra.query.get_or_404(orden_id)
    f = request.form
    proveedor = (f.get("proveedor") or "").strip()
    if not proveedor:
        flash("Captura el proveedor de la orden.", "warning")
        return redirect(url_for("orden_compra_detalle", orden_id=orden.id))

    orden.proveedor = proveedor
    orden.numero_cliente_proveedor = (f.get("numero_cliente_proveedor") or "").strip() or None
    orden.contacto = (f.get("contacto") or "").strip() or None
    orden.telefono = (f.get("telefono") or "").strip() or None
    orden.correo = (f.get("correo") or "").strip() or None
    orden.fecha_entrega = _parse_date_or_none(f.get("fecha_entrega"))
    orden.forma_pago = (f.get("forma_pago") or "CONTADO").strip().upper()
    orden.descuento_total = fmt(parse_float(f.get("descuento_total"), 0))
    orden.iva_porc = fmt(parse_float(f.get("iva_porc"), 16.0))
    orden.condiciones = (f.get("condiciones") or "").strip() or None
    orden.notas = (f.get("notas") or "").strip() or None

    producto_ids = f.getlist("producto_id[]")
    partida_ids = f.getlist("partida_id[]")
    descripciones = f.getlist("descripcion[]")
    unidades = f.getlist("unidad[]")
    cantidades = f.getlist("cantidad[]")
    precios = f.getlist("precio_unitario[]")
    observaciones = f.getlist("observaciones[]")

    total_rows = max(len(producto_ids), len(descripciones), len(cantidades), len(precios), len(partida_ids))
    partidas_por_id = {str(p.id): p for p in orden.partidas}
    partidas_validas: set[int] = set()

    for idx in range(total_rows):
        partida_id = partida_ids[idx] if idx < len(partida_ids) else ""
        partida = partidas_por_id.get(partida_id)
        producto = None
        producto_id = producto_ids[idx] if idx < len(producto_ids) else ""
        if producto_id:
            producto = InventarioProducto.query.get(int(producto_id))

        descripcion = (descripciones[idx] if idx < len(descripciones) else "").strip()
        unidad = (unidades[idx] if idx < len(unidades) else "").strip()
        cantidad = parse_float(cantidades[idx] if idx < len(cantidades) else 0, 0)
        precio = parse_float(precios[idx] if idx < len(precios) else 0, 0)
        observacion = (observaciones[idx] if idx < len(observaciones) else "").strip()

        if producto:
            descripcion = descripcion or producto.nombre
            unidad = unidad or producto.unidad or "pieza"
            if precio <= 0:
                precio = float(producto.costo_unitario or 0)
        if not descripcion or cantidad <= 0:
            continue

        if partida and float(partida.cantidad_recibida or 0) > cantidad:
            cantidad = float(partida.cantidad_recibida or 0)

        if not partida:
            partida = OrdenCompraPartida(orden=orden, cantidad_recibida=0.0)
            db.session.add(partida)
            db.session.flush()

        partida.inventario_producto_id = producto.id if producto else None
        partida.codigo = producto.codigo if producto else None
        partida.descripcion = descripcion
        partida.unidad = unidad or "pieza"
        partida.cantidad = fmt(cantidad)
        partida.precio_unitario = fmt(precio)
        partida.observaciones = observacion or None
        if partida.id:
            partidas_validas.add(partida.id)

    for partida in list(orden.partidas):
        if partida.id not in partidas_validas and float(partida.cantidad_recibida or 0) <= 0:
            db.session.delete(partida)

    if not partidas_validas:
        flash("La orden debe conservar al menos una partida.", "warning")
        return redirect(url_for("orden_compra_detalle", orden_id=orden.id))

    _orden_compra_recalcular(orden)
    _orden_compra_actualizar_estatus_recepcion(orden)
    db.session.commit()
    flash("Orden de compra actualizada.", "success")
    return redirect(url_for("orden_compra_detalle", orden_id=orden.id))


@app.route("/ordenes-compra/<int:orden_id>/estatus", methods=["POST"])
@login_required
def orden_compra_estatus(orden_id: int):
    orden = OrdenCompra.query.get_or_404(orden_id)
    nuevo = (request.form.get("estatus") or "").strip().upper()
    if nuevo not in ORDEN_COMPRA_ESTATUS:
        flash("Estatus invalido.", "warning")
        return redirect(url_for("orden_compra_detalle", orden_id=orden.id))
    orden.estatus = nuevo
    orden.factura_folio = (request.form.get("factura_folio") or orden.factura_folio or "").strip() or None
    orden.factura_monto = fmt(parse_float(request.form.get("factura_monto"), orden.factura_monto or 0))
    orden.pago_referencia = (request.form.get("pago_referencia") or orden.pago_referencia or "").strip() or None
    orden.pago_monto = fmt(parse_float(request.form.get("pago_monto"), orden.pago_monto or 0))
    try:
        factura_archivo = _orden_compra_guardar_archivo(request.files.get("factura_archivo"), orden, "factura")
        pago_archivo = _orden_compra_guardar_archivo(request.files.get("pago_archivo"), orden, "pago")
    except ValueError as exc:
        flash(str(exc), "warning")
        return redirect(url_for("orden_compra_detalle", orden_id=orden.id))
    if factura_archivo:
        orden.factura_archivo = factura_archivo
    if pago_archivo:
        orden.pago_archivo = pago_archivo
    orden.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash("Estatus actualizado.", "success")
    return redirect(url_for("orden_compra_detalle", orden_id=orden.id))


@app.route("/ordenes-compra/<int:orden_id>/recibir", methods=["POST"])
@login_required
def orden_compra_recibir(orden_id: int):
    orden = OrdenCompra.query.get_or_404(orden_id)
    if orden.estatus == "CANCELADA":
        flash("No se puede recibir una orden cancelada.", "warning")
        return redirect(url_for("orden_compra_detalle", orden_id=orden.id))

    recibidas = 0
    for partida in orden.partidas:
        cantidad = parse_float(request.form.get(f"recibir_{partida.id}"), 0)
        if cantidad <= 0:
            continue
        pendiente = max(0.0, float(partida.cantidad or 0) - float(partida.cantidad_recibida or 0))
        cantidad = min(cantidad, pendiente)
        if cantidad <= 0:
            continue
        partida.cantidad_recibida = fmt(float(partida.cantidad_recibida or 0) + cantidad)
        recibidas += 1
        if partida.producto:
            _inventario_registrar_movimiento(
                producto=partida.producto,
                tipo="ENTRADA",
                motivo="COMPRA",
                cantidad=cantidad,
                costo_unitario=partida.precio_unitario or partida.producto.costo_unitario or 0,
                proveedor=orden.proveedor,
                referencia=orden.folio or "",
                observaciones=f"Recepcion de orden de compra {orden.folio}.",
            )

    if not recibidas:
        flash("Captura una cantidad a recibir.", "warning")
        return redirect(url_for("orden_compra_detalle", orden_id=orden.id))

    _orden_compra_actualizar_estatus_recepcion(orden)
    db.session.commit()
    flash("Recepcion registrada y Kardex actualizado.", "success")
    return redirect(url_for("orden_compra_detalle", orden_id=orden.id))


@app.route("/ordenes-compra/export.xlsx")
@login_required
def ordenes_compra_export_xlsx():
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")

    ordenes = OrdenCompra.query.order_by(OrdenCompra.fecha.desc(), OrdenCompra.id.desc()).all()
    wb = Workbook()
    ws = wb.active
    ws.title = "Ordenes de compra"
    ws.append([
        "Folio", "Fecha", "Proveedor", "Numero cliente proveedor", "Forma pago",
        "Estatus", "Subtotal", "Descuento %", "IVA", "Total", "Fecha entrega",
        "Factura", "Pago", "Responsable",
    ])
    for orden in ordenes:
        ws.append([
            orden.folio or "",
            orden.fecha.strftime("%d/%m/%Y") if orden.fecha else "",
            orden.proveedor or "",
            orden.numero_cliente_proveedor or "",
            orden.forma_pago or "",
            orden.estatus or "",
            float(orden.subtotal or 0),
            float(orden.descuento_total or 0),
            float(orden.iva_monto or 0),
            float(orden.total or 0),
            orden.fecha_entrega.strftime("%d/%m/%Y") if orden.fecha_entrega else "",
            orden.factura_folio or "",
            orden.pago_referencia or "",
            orden.responsable or "",
        ])
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor=MAR_BLUE_XLSX)
        cell.alignment = Alignment(horizontal="center")
    for col in ("G", "I", "J"):
        for cell in ws[col][1:]:
            cell.number_format = '"$"#,##0.00'
    for cell in ws["H"][1:]:
        cell.number_format = '0.00'
    for idx, width in enumerate([18, 14, 34, 24, 14, 24, 16, 16, 16, 16, 16, 18, 20, 18], start=1):
        ws.column_dimensions[get_column_letter(idx)].width = width

    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    return Response(
        bio.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="ordenes_compra_{stamp}.xlsx"'},
    )


@app.route("/ordenes-compra/<int:orden_id>/pdf")
@login_required
def orden_compra_pdf(orden_id: int):
    orden = OrdenCompra.query.get_or_404(orden_id)
    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=A4,
        leftMargin=12 * mm,
        rightMargin=12 * mm,
        topMargin=26 * mm,
        bottomMargin=35 * mm,
    )
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="OCCell", fontName="Helvetica", fontSize=8, leading=10, splitLongWords=False))
    styles.add(ParagraphStyle(name="OCSmall", fontName="Helvetica", fontSize=8.5, leading=11, splitLongWords=False))

    def encabezado(canv, doc_):
        canv.saveState()
        canv.setFillColor(colors.HexColor(MAR_BLUE))
        canv.rect(0, A4[1] - 40, A4[0], 40, stroke=0, fill=1)
        logo_path = os.path.join(app.static_folder or "static", "logo.png")
        if os.path.exists(logo_path):
            try:
                img = ImageReader(logo_path)
                iw, ih = img.getSize()
                max_w = 22 * mm
                scale = max_w / iw
                canv.drawImage(img, 12, A4[1] - (ih * scale) - 8, width=max_w, height=ih * scale, mask="auto")
            except Exception:
                pass
        canv.setFont("Helvetica-Bold", 14)
        canv.setFillColor(colors.white)
        canv.drawRightString(A4[0] - 12, A4[1] - 18, "ORDEN DE COMPRA")
        canv.setFont("Helvetica", 10)
        canv.drawRightString(A4[0] - 12, A4[1] - 31, orden.folio or "")
        canv.restoreState()

    def footer(canv, doc_):
        canv.saveState()
        canv.setFont("Helvetica", 8)
        canv.setFillColor(colors.HexColor("#333333"))
        canv.drawCentredString(A4[0] / 2, 24, "POLIUTECH - Recubrimientos Especializados")
        canv.drawCentredString(A4[0] / 2, 14, "Tel: 55 5938 6530 / 55 5938 0536 - info@poliutech.com - www.poliutech.com")
        canv.restoreState()

    elems = []
    meta = [
        [
            Paragraph(f"<b>Proveedor:</b> {escape(orden.proveedor or '')}", styles["OCSmall"]),
            Paragraph(f"<b>Fecha:</b> {orden.fecha.strftime('%d/%m/%Y') if orden.fecha else ''}", styles["OCSmall"]),
        ],
        [
            Paragraph(f"<b>Numero cliente con proveedor:</b> {escape(orden.numero_cliente_proveedor or '-')}", styles["OCSmall"]),
            Paragraph(f"<b>Forma de pago:</b> {escape(orden.forma_pago or 'CONTADO')}", styles["OCSmall"]),
        ],
        [
            Paragraph(f"<b>Contacto:</b> {escape(orden.contacto or '-')}", styles["OCSmall"]),
            Paragraph(f"<b>Entrega estimada:</b> {orden.fecha_entrega.strftime('%d/%m/%Y') if orden.fecha_entrega else '-'}", styles["OCSmall"]),
        ],
        [
            Paragraph(f"<b>Correo:</b> {escape(orden.correo or '-')}", styles["OCSmall"]),
            Paragraph(f"<b>Estatus:</b> {escape(orden.estatus or '')}", styles["OCSmall"]),
        ],
    ]
    meta_tbl = Table(meta, colWidths=[118 * mm, 62 * mm])
    meta_tbl.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]))
    elems.append(meta_tbl)
    elems.append(Spacer(1, 8))

    data = [["Codigo", "Descripcion", "Unidad", "Cantidad", "Recibida", "P. Unit.", "Importe"]]
    for partida in orden.partidas:
        data.append([
            Paragraph(escape(partida.codigo or ""), styles["OCCell"]),
            Paragraph(escape(partida.descripcion or ""), styles["OCCell"]),
            partida.unidad or "",
            f"{float(partida.cantidad or 0):,.2f}",
            f"{float(partida.cantidad_recibida or 0):,.2f}",
            f"${float(partida.precio_unitario or 0):,.2f}",
            f"${float(partida.subtotal or 0):,.2f}",
        ])
    tbl = Table(data, colWidths=[20 * mm, 66 * mm, 18 * mm, 20 * mm, 20 * mm, 24 * mm, 24 * mm], repeatRows=1)
    tbl.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(MAR_BLUE)),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("GRID", (0, 0), (-1, -1), 0.25, colors.grey),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("FONTSIZE", (0, 0), (-1, -1), 8),
    ]))
    elems.append(tbl)
    elems.append(Spacer(1, 8))
    totals = [
        ["Subtotal", f"${float(orden.subtotal or 0):,.2f}"],
        [f"Descuento {float(orden.descuento_total or 0):g}%", f"-${float(orden.subtotal or 0) * float(orden.descuento_total or 0) / 100.0:,.2f}"],
        [f"IVA {float(orden.iva_porc or 0):g}%", f"${float(orden.iva_monto or 0):,.2f}"],
        ["Total", f"${float(orden.total or 0):,.2f}"],
    ]
    totals_tbl = Table(totals, colWidths=[32 * mm, 32 * mm], hAlign="RIGHT")
    totals_tbl.setStyle(TableStyle([
        ("ALIGN", (0, 0), (-1, -1), "RIGHT"),
        ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
        ("LINEABOVE", (0, -1), (-1, -1), 0.5, colors.HexColor(MAR_BLUE)),
    ]))
    elems.append(totals_tbl)
    if orden.condiciones or orden.notas:
        elems.append(Spacer(1, 8))
        elems.append(Paragraph(f"<b>Condiciones:</b> {escape(orden.condiciones or '-')}", styles["OCSmall"]))
        elems.append(Paragraph(f"<b>Notas:</b> {escape(orden.notas or '-')}", styles["OCSmall"]))

    doc.build(
        elems,
        onFirstPage=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d)),
        onLaterPages=lambda canv, d: (draw_watermark(canv, app), encabezado(canv, d), footer(canv, d)),
    )
    buf.seek(0)
    filename = orden.folio or "orden_compra"
    return Response(
        buf.getvalue(),
        mimetype="application/pdf",
        headers={"Content-Disposition": f'inline; filename="{filename}.pdf"'},
    )


# ---------------------------------------------------------
# Inventario
# ---------------------------------------------------------
INVENTARIO_TIPOS = ("ENTRADA", "SALIDA", "AJUSTE")
INVENTARIO_MOTIVOS = {
    "ENTRADA": ("COMPRA", "DEVOLUCION", "AJUSTE POSITIVO"),
    "SALIDA": ("OBRA", "CONSUMO INTERNO", "VENTA", "AJUSTE NEGATIVO"),
    "AJUSTE": ("AJUSTE POSITIVO", "AJUSTE NEGATIVO", "CONTEO FISICO"),
}


def _inventario_stock_bajo_query():
    return InventarioProducto.query.filter(
        InventarioProducto.activo.is_(True),
        or_(
            and_(
                InventarioProducto.stock_maximo > 0,
                InventarioProducto.stock_actual < (InventarioProducto.stock_maximo * 0.15),
            ),
            and_(
                or_(InventarioProducto.stock_maximo.is_(None), InventarioProducto.stock_maximo <= 0),
                InventarioProducto.stock_actual <= InventarioProducto.stock_minimo,
            ),
        ),
    )


def _inventario_porcentaje(producto: InventarioProducto) -> float:
    stock = float(producto.stock_actual or 0)
    maximo = float(getattr(producto, "stock_maximo", 0) or 0)
    if maximo <= 0:
        maximo = max(stock, float(producto.stock_minimo or 0), 1.0)
    return max(0.0, min(100.0, (stock / maximo) * 100.0))


def _inventario_estado(producto: InventarioProducto) -> dict:
    pct = _inventario_porcentaje(producto)
    if pct >= 75:
        return {"porcentaje": pct, "color": "success", "texto": "OK"}
    if pct >= 25:
        return {"porcentaje": pct, "color": "warning", "texto": "MEDIO"}
    if pct >= 15:
        return {"porcentaje": pct, "color": "orange", "texto": "REORDEN"}
    return {"porcentaje": pct, "color": "danger", "texto": "BAJO"}


def _inventario_registrar_movimiento(
    producto: InventarioProducto,
    tipo: str,
    motivo: str,
    cantidad: float,
    costo_unitario: float = 0.0,
    proveedor: str = "",
    obra: str = "",
    referencia: str = "",
    observaciones: str = "",
) -> InventarioMovimiento:
    tipo = (tipo or "").strip().upper()
    motivo = (motivo or "").strip().upper()
    cantidad = fmt(abs(cantidad))
    costo_unitario = fmt(costo_unitario)

    if tipo not in INVENTARIO_TIPOS:
        raise ValueError("Tipo de movimiento invalido.")
    if cantidad <= 0:
        raise ValueError("La cantidad debe ser mayor a cero.")
    if motivo not in INVENTARIO_MOTIVOS.get(tipo, ()):
        raise ValueError("Motivo de movimiento invalido.")
    if tipo == "AJUSTE" and not is_admin():
        raise PermissionError("Solo el administrador puede registrar ajustes.")

    stock_antes = float(producto.stock_actual or 0)
    if tipo == "ENTRADA":
        delta = cantidad
    elif tipo == "SALIDA":
        delta = -cantidad
    else:
        delta = cantidad if "POSITIVO" in motivo else -cantidad

    stock_despues = stock_antes + delta
    if stock_despues < -0.0001:
        raise ValueError(f"Stock insuficiente. Disponible: {stock_antes:g} {producto.unidad or ''}.")

    mov = InventarioMovimiento(
        producto_id=producto.id,
        fecha=now_cdmx_naive(),
        tipo=tipo,
        motivo=motivo,
        cantidad=cantidad,
        costo_unitario=costo_unitario or float(producto.costo_unitario or 0),
        stock_antes=fmt(stock_antes),
        stock_despues=fmt(stock_despues),
        proveedor=(proveedor or "").strip() or None,
        obra=(obra or "").strip() or None,
        referencia=(referencia or "").strip() or None,
        responsable=responsable_actual() or None,
        observaciones=(observaciones or "").strip() or None,
        usuario_id=getattr(current_user, "id", None),
    )
    producto.stock_actual = fmt(stock_despues)
    if float(getattr(producto, "stock_maximo", 0) or 0) <= 0 and stock_despues > 0:
        producto.stock_maximo = fmt(max(stock_despues, float(producto.stock_minimo or 0)))
    if tipo == "ENTRADA" and costo_unitario > 0:
        producto.costo_unitario = costo_unitario
    producto.actualizado_en = now_cdmx_naive()
    db.session.add(mov)
    return mov


@app.route("/inventario")
@login_required
def inventario_index():
    q = (request.args.get("q") or "").strip()
    categoria = (request.args.get("categoria") or "").strip()
    estado = (request.args.get("estado") or "").strip()

    productos_q = InventarioProducto.query
    if q:
        like = f"%{q}%"
        productos_q = productos_q.filter(or_(
            InventarioProducto.codigo.ilike(like),
            InventarioProducto.nombre.ilike(like),
            InventarioProducto.proveedor.ilike(like),
            InventarioProducto.ubicacion.ilike(like),
        ))
    if categoria:
        productos_q = productos_q.filter(InventarioProducto.categoria == categoria)
    if estado == "bajo":
        productos_q = productos_q.filter(
            InventarioProducto.activo.is_(True),
            or_(
                and_(
                    InventarioProducto.stock_maximo > 0,
                    InventarioProducto.stock_actual < (InventarioProducto.stock_maximo * 0.15),
                ),
                and_(
                    or_(InventarioProducto.stock_maximo.is_(None), InventarioProducto.stock_maximo <= 0),
                    InventarioProducto.stock_actual <= InventarioProducto.stock_minimo,
                ),
            )
        )
    elif estado == "reorden":
        productos_q = productos_q.filter(
            InventarioProducto.activo.is_(True),
            InventarioProducto.stock_actual >= (InventarioProducto.stock_maximo * 0.15),
            InventarioProducto.stock_actual < (InventarioProducto.stock_maximo * 0.25),
        )
    elif estado == "inactivo":
        productos_q = productos_q.filter(InventarioProducto.activo.is_(False))
    else:
        productos_q = productos_q.filter(InventarioProducto.activo.is_(True))

    productos = productos_q.order_by(InventarioProducto.nombre.asc()).all()
    recientes = (
        InventarioMovimiento.query
        .join(InventarioProducto)
        .order_by(InventarioMovimiento.fecha.desc(), InventarioMovimiento.id.desc())
        .limit(12)
        .all()
    )
    categorias = [
        row[0] for row in db.session.query(InventarioProducto.categoria)
        .filter(InventarioProducto.categoria.isnot(None), InventarioProducto.categoria != "")
        .distinct()
        .order_by(InventarioProducto.categoria.asc())
        .all()
    ]
    obras = RegistroObra.query.order_by(RegistroObra.obra.asc()).limit(300).all()
    total_valor = sum(float(p.stock_actual or 0) * float(p.costo_unitario or 0) for p in productos)

    return render_template(
        "inventario.html",
        title="Inventario",
        productos=productos,
        recientes=recientes,
        categorias=categorias,
        obras=obras,
        q=q,
        categoria=categoria,
        estado=estado,
        total_valor=total_valor,
        stock_bajo_count=_inventario_stock_bajo_query().count(),
        inventario_motivos=INVENTARIO_MOTIVOS,
        inventario_estado=_inventario_estado,
    )


@app.route("/inventario/productos/crear", methods=["POST"])
@login_required
def inventario_producto_crear():
    if not is_admin():
        abort(403)

    f = request.form
    codigo = (f.get("codigo") or "").strip().upper() or None
    nombre = (f.get("nombre") or "").strip()
    if not nombre:
        flash("Captura el nombre del material.", "warning")
        return redirect(url_for("inventario_index"))
    if codigo and InventarioProducto.query.filter_by(codigo=codigo).first():
        flash("Ya existe un material con ese codigo.", "danger")
        return redirect(url_for("inventario_index"))

    producto = InventarioProducto(
        codigo=codigo,
        nombre=nombre,
        categoria=(f.get("categoria") or "").strip() or None,
        unidad=(f.get("unidad") or "").strip() or "pieza",
        stock_minimo=fmt(parse_float(f.get("stock_minimo"), 0)),
        stock_maximo=fmt(parse_float(f.get("stock_maximo"), parse_float(f.get("stock_inicial"), 0))),
        costo_unitario=fmt(parse_float(f.get("costo_unitario"), 0)),
        proveedor=(f.get("proveedor") or "").strip() or None,
        ubicacion=(f.get("ubicacion") or "").strip() or None,
        activo=True,
    )
    db.session.add(producto)
    db.session.flush()

    stock_inicial = parse_float(f.get("stock_inicial"), 0)
    if stock_inicial > 0:
        _inventario_registrar_movimiento(
            producto,
            "ENTRADA",
            "AJUSTE POSITIVO",
            stock_inicial,
            producto.costo_unitario or 0,
            proveedor=producto.proveedor or "",
            referencia="STOCK INICIAL",
            observaciones="Alta inicial de inventario.",
        )

    db.session.commit()
    flash("Material agregado al inventario.", "success")
    return redirect(url_for("inventario_index"))


@app.route("/inventario/productos/<int:producto_id>/actualizar", methods=["POST"])
@login_required
def inventario_producto_actualizar(producto_id: int):
    if not is_admin():
        abort(403)

    producto = InventarioProducto.query.get_or_404(producto_id)
    f = request.form
    codigo = (f.get("codigo") or "").strip().upper() or None
    if codigo and codigo != producto.codigo and InventarioProducto.query.filter_by(codigo=codigo).first():
        flash("Ya existe otro material con ese codigo.", "danger")
        return redirect(url_for("inventario_kardex", producto_id=producto.id))

    producto.codigo = codigo
    producto.nombre = (f.get("nombre") or producto.nombre).strip()
    producto.categoria = (f.get("categoria") or "").strip() or None
    producto.unidad = (f.get("unidad") or producto.unidad or "pieza").strip()
    producto.stock_minimo = fmt(parse_float(f.get("stock_minimo"), producto.stock_minimo or 0))
    producto.stock_maximo = fmt(parse_float(f.get("stock_maximo"), producto.stock_maximo or 0))
    producto.costo_unitario = fmt(parse_float(f.get("costo_unitario"), producto.costo_unitario or 0))
    producto.proveedor = (f.get("proveedor") or "").strip() or None
    producto.ubicacion = (f.get("ubicacion") or "").strip() or None
    producto.activo = (f.get("activo") or "1") == "1"
    producto.actualizado_en = now_cdmx_naive()
    db.session.commit()
    flash("Material actualizado.", "success")
    return redirect(url_for("inventario_kardex", producto_id=producto.id))


@app.route("/inventario/movimientos/crear", methods=["POST"])
@login_required
def inventario_movimiento_crear():
    producto = InventarioProducto.query.get_or_404(int(request.form.get("producto_id") or 0))
    try:
        _inventario_registrar_movimiento(
            producto=producto,
            tipo=request.form.get("tipo"),
            motivo=request.form.get("motivo"),
            cantidad=parse_float(request.form.get("cantidad"), 0),
            costo_unitario=parse_float(request.form.get("costo_unitario"), producto.costo_unitario or 0),
            proveedor=request.form.get("proveedor") or producto.proveedor or "",
            obra=request.form.get("obra") or "",
            referencia=request.form.get("referencia") or "",
            observaciones=request.form.get("observaciones") or "",
        )
        db.session.commit()
        flash("Movimiento registrado correctamente.", "success")
    except PermissionError as exc:
        db.session.rollback()
        flash(str(exc), "danger")
    except ValueError as exc:
        db.session.rollback()
        flash(str(exc), "warning")
    return redirect(request.referrer or url_for("inventario_index"))


@app.route("/inventario/productos/<int:producto_id>/kardex")
@login_required
def inventario_kardex(producto_id: int):
    producto = InventarioProducto.query.get_or_404(producto_id)
    movimientos = (
        InventarioMovimiento.query
        .filter_by(producto_id=producto.id)
        .order_by(InventarioMovimiento.fecha.desc(), InventarioMovimiento.id.desc())
        .all()
    )
    obras = RegistroObra.query.order_by(RegistroObra.obra.asc()).limit(300).all()
    return render_template(
        "inventario_kardex.html",
        title=f"Kardex {producto.nombre}",
        producto=producto,
        movimientos=movimientos,
        obras=obras,
        inventario_motivos=INVENTARIO_MOTIVOS,
        inventario_estado=_inventario_estado,
    )


@app.route("/inventario/export.xlsx")
@login_required
def inventario_export_xlsx():
    if Workbook is None:
        abort(501, description="openpyxl no instalado en el servidor.")

    productos = InventarioProducto.query.order_by(InventarioProducto.nombre.asc()).all()
    wb = Workbook()
    ws = wb.active
    ws.title = "Inventario"
    headers = [
        "Codigo", "Material", "Categoria", "Unidad", "Stock actual", "Stock minimo",
        "Stock maximo", "% inventario", "Estado", "Costo unitario", "Valor", "Proveedor", "Ubicacion", "Activo",
    ]
    ws.append(headers)
    fills_estado = {
        "OK": PatternFill("solid", fgColor="D1E7DD"),
        "MEDIO": PatternFill("solid", fgColor="FFF3CD"),
        "REORDEN": PatternFill("solid", fgColor="FED7AA"),
        "BAJO": PatternFill("solid", fgColor="F8D7DA"),
    }
    for p in productos:
        stock = float(p.stock_actual or 0)
        costo = float(p.costo_unitario or 0)
        estado_inv = _inventario_estado(p)
        ws.append([
            p.codigo or "",
            p.nombre or "",
            p.categoria or "",
            p.unidad or "",
            stock,
            float(p.stock_minimo or 0),
            float(p.stock_maximo or 0),
            estado_inv["porcentaje"] / 100.0,
            estado_inv["texto"],
            costo,
            stock * costo,
            p.proveedor or "",
            p.ubicacion or "",
            "SI" if p.activo else "NO",
        ])
        fill = fills_estado.get(estado_inv["texto"])
        if fill:
            for cell in ws[ws.max_row]:
                cell.fill = fill

    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor=MAR_BLUE_XLSX)
        cell.alignment = Alignment(horizontal="center")
    for col in ("E", "F", "G"):
        for cell in ws[col][1:]:
            cell.number_format = '0.00'
    for cell in ws["H"][1:]:
        cell.number_format = '0.00%'
    for col in ("J", "K"):
        for cell in ws[col][1:]:
            cell.number_format = '"$"#,##0.00'
    widths = [16, 34, 18, 12, 14, 14, 14, 14, 14, 16, 16, 24, 20, 10]
    for idx, width in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(idx)].width = width

    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)
    stamp = now_cdmx_naive().strftime("%Y%m%d_%H%M%S")
    return Response(
        bio.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="inventario_{stamp}.xlsx"'}
    )


# ---------------------------------------------------------
# Recursos Humanos: vacaciones, permisos y justificantes
# ---------------------------------------------------------
RH_TYPES = {"VACACIONES": "Vacaciones", "PERMISO": "Permiso", "JUSTIFICANTE": "Justificante"}
RH_STATUS = {"PENDIENTE", "APROBADA", "RECHAZADA", "REGISTRADO"}


def _rrhh_can_manage() -> bool:
    if not getattr(current_user, "is_authenticated", False):
        return False
    email = (getattr(current_user, "correo", "") or "").strip().lower()
    name = " ".join(filter(None, [getattr(current_user, "nombre", ""), getattr(current_user, "nombre_visible", "")])).lower()
    return (
        is_admin()
        or has_permission("rrhh.gestionar")
        or email in {"mescalera@poliutech.com", "hjaramillo@poliutech.com"}
        or "mescalera" in name
        or "hansel" in name
    )


def _rrhh_require_visible(item: SolicitudRH) -> None:
    if _rrhh_can_manage() or item.empleado_id == getattr(current_user, "id", None):
        return
    abort(403)


def _rrhh_email(item: SolicitudRH, *, resultado: bool = False) -> None:
    detail_url = url_for("rrhh_detalle", solicitud_id=item.id, _external=True)
    tipo_label = RH_TYPES.get(item.tipo, item.tipo.title())
    msg = EmailMessage()
    msg["From"] = f"Recursos Humanos Poliutech <{SMTP_FROM}>"
    if resultado:
        recipients = _unique_emails(_parse_email_list(item.empleado_correo), _parse_email_list(RH_AUDIT_EMAIL))
        msg["Subject"] = f"{item.estatus}: {tipo_label} {item.folio}"
        notification_user_ids = [item.empleado_id] if item.empleado_id else []
        notification_title = f"Tu solicitud quedó {item.estatus.lower()}"
        notification_body = f"{item.folio} · {tipo_label}"
    else:
        recipients = _unique_emails(_parse_email_list(RH_APPROVAL_EMAILS), _parse_email_list(RH_AUDIT_EMAIL))
        msg["Subject"] = f"RR. HH. - {tipo_label} {item.folio} pendiente de revisión"
        notification_user_ids = _user_ids_for_emails(recipients)
        notification_title = "Solicitud de RR. HH. pendiente"
        notification_body = f"{item.folio} · {item.empleado_nombre} · {tipo_label}"
    _create_in_app_notifications(
        notification_user_ids,
        title=notification_title,
        body=notification_body,
        data={
            "type": "rrhh_resultado" if resultado else "rrhh_solicitud",
            "rrhh_id": str(item.id),
            "url": detail_url,
        },
        include_admin=True,
    )
    if not recipients:
        return
    msg["To"] = ", ".join(recipients)
    body = (
        f"Expediente: {item.folio}\nTipo: {tipo_label}\nEmpleado: {item.empleado_nombre}\n"
        f"Periodo: {item.fecha_inicio.strftime('%d/%m/%Y')} al {item.fecha_fin.strftime('%d/%m/%Y')}\n"
        f"Días: {item.dias_solicitados}\nEstatus: {item.estatus}\n"
        f"Motivo / notas: {item.motivo or 'Sin notas'}\n"
        f"Observaciones de revisión: {item.observaciones_revision or 'Sin observaciones'}\n\n"
        f"Consultar expediente: {detail_url}"
    )
    msg.set_content(body)
    msg.add_alternative(
        f"<h2>{escape(tipo_label)} · {escape(item.folio)}</h2>"
        f"<p><strong>Empleado:</strong> {escape(item.empleado_nombre)}<br>"
        f"<strong>Periodo:</strong> {item.fecha_inicio.strftime('%d/%m/%Y')} al {item.fecha_fin.strftime('%d/%m/%Y')}<br>"
        f"<strong>Días:</strong> {item.dias_solicitados}<br><strong>Estatus:</strong> {escape(item.estatus)}</p>"
        f"<p><strong>Motivo / notas:</strong><br>{escape(item.motivo or 'Sin notas')}</p>"
        f"<p><strong>Observaciones:</strong><br>{escape(item.observaciones_revision or 'Sin observaciones')}</p>"
        f'<p><a href="{escape(detail_url)}">Abrir expediente en M.A.R.</a></p>',
        subtype="html",
    )
    _send_smtp_message(
        msg, to_addrs=recipients, starttls=True, transport=_SMTP_EMAIL_TRANSPORT
    )


def _rrhh_email_safely(item: SolicitudRH, *, resultado: bool = False) -> None:
    try:
        _rrhh_email(item, resultado=resultado)
    except Exception as exc:
        logger.exception("No se pudo notificar el expediente RH %s: %s", item.folio, exc)
        flash("El expediente se guardó, pero no se pudo enviar una notificación.", "warning")


@app.get("/recursos-humanos")
@login_required
def rrhh_index():
    q = (request.args.get("q") or "").strip()
    tipo = (request.args.get("tipo") or "").strip().upper()
    estatus = (request.args.get("estatus") or "").strip().upper()
    query = SolicitudRH.query
    if not _rrhh_can_manage():
        query = query.filter(SolicitudRH.empleado_id == current_user.id)
    if tipo in RH_TYPES:
        query = query.filter(SolicitudRH.tipo == tipo)
    if estatus in RH_STATUS:
        query = query.filter(SolicitudRH.estatus == estatus)
    if q:
        like = f"%{q}%"
        query = query.filter(or_(SolicitudRH.folio.ilike(like), SolicitudRH.empleado_nombre.ilike(like), SolicitudRH.motivo.ilike(like)))
    solicitudes = query.order_by(SolicitudRH.creado_en.desc(), SolicitudRH.id.desc()).all()
    counts = {status: sum(1 for item in solicitudes if item.estatus == status) for status in RH_STATUS}
    return render_template("recursos_humanos.html", solicitudes=solicitudes, counts=counts, q=q, tipo=tipo,
                           estatus=estatus, tipos=RH_TYPES, estatus_options=sorted(RH_STATUS), can_manage=_rrhh_can_manage())


@app.post("/recursos-humanos/crear")
@login_required
def rrhh_crear():
    tipo = (request.form.get("tipo") or "").strip().upper()
    if tipo not in RH_TYPES:
        flash("Selecciona un tipo de expediente válido.", "warning")
        return redirect(url_for("rrhh_index"))
    try:
        fecha_inicio = datetime.strptime((request.form.get("fecha_inicio") or "").strip(), "%Y-%m-%d").date()
        fecha_fin = datetime.strptime((request.form.get("fecha_fin") or "").strip(), "%Y-%m-%d").date()
    except ValueError:
        flash("Captura fechas válidas.", "warning")
        return redirect(url_for("rrhh_index"))
    if fecha_fin < fecha_inicio:
        flash("La fecha final no puede ser anterior a la inicial.", "warning")
        return redirect(url_for("rrhh_index"))
    motivo = (request.form.get("motivo") or "").strip()
    if tipo in {"PERMISO", "JUSTIFICANTE"} and not motivo:
        flash("El motivo es obligatorio para permisos y justificantes.", "warning")
        return redirect(url_for("rrhh_index"))
    upload = request.files.get("archivo")
    if tipo == "JUSTIFICANTE" and (not upload or not upload.filename):
        flash("Adjunta el justificante (PDF o imagen).", "warning")
        return redirect(url_for("rrhh_index"))
    item = SolicitudRH(
        folio=f"RH-{now_cdmx_naive().strftime('%Y%m%d%H%M%S')}-{secrets.token_hex(2).upper()}",
        tipo=tipo,
        empleado_id=current_user.id,
        empleado_nombre=(getattr(current_user, "nombre_visible", None) or current_user.nombre).strip(),
        empleado_correo=(getattr(current_user, "correo", None) or "").strip() or None,
        empresa=(request.form.get("empresa") or "Poliutech").strip() or "Poliutech",
        departamento=(request.form.get("departamento") or "").strip() or None,
        motivo=motivo or None,
        fecha_inicio=fecha_inicio,
        fecha_fin=fecha_fin,
        hora_inicio=(request.form.get("hora_inicio") or "").strip() or None,
        hora_fin=(request.form.get("hora_fin") or "").strip() or None,
        dias_solicitados=(fecha_fin - fecha_inicio).days + 1,
        estatus="REGISTRADO" if tipo == "JUSTIFICANTE" else "PENDIENTE",
    )
    if upload and upload.filename:
        original = secure_filename(upload.filename)
        suffix = Path(original).suffix.lower()
        if suffix not in RH_ALLOWED_EXTENSIONS:
            flash("Archivo no permitido. Usa PDF, imagen o documento de Word.", "warning")
            return redirect(url_for("rrhh_index"))
        directory = Path(app.instance_path) / "rrhh_adjuntos"
        directory.mkdir(parents=True, exist_ok=True)
        stored = f"{secrets.token_hex(16)}{suffix}"
        upload.save(directory / stored)
        item.archivo_nombre = original
        item.archivo_ruta = stored
    db.session.add(item)
    db.session.commit()
    _rrhh_email_safely(item)
    flash(f"Expediente {item.folio} registrado y enviado a revisión.", "success")
    return redirect(url_for("rrhh_detalle", solicitud_id=item.id))


@app.get("/recursos-humanos/<int:solicitud_id>")
@login_required
def rrhh_detalle(solicitud_id: int):
    item = db.session.get(SolicitudRH, solicitud_id)
    if item is None:
        abort(404)
    _rrhh_require_visible(item)
    return render_template("recurso_humano_detalle.html", item=item, tipos=RH_TYPES, can_manage=_rrhh_can_manage())


@app.get("/recursos-humanos/<int:solicitud_id>/adjunto")
@login_required
def rrhh_adjunto(solicitud_id: int):
    item = db.session.get(SolicitudRH, solicitud_id)
    if item is None or not item.archivo_ruta:
        abort(404)
    _rrhh_require_visible(item)
    path = Path(app.instance_path) / "rrhh_adjuntos" / item.archivo_ruta
    if not path.is_file():
        abort(404)
    return send_file(path, as_attachment=True, download_name=item.archivo_nombre or path.name)


@app.post("/recursos-humanos/<int:solicitud_id>/revisar")
@login_required
def rrhh_revisar(solicitud_id: int):
    if not _rrhh_can_manage():
        abort(403)
    item = db.session.get(SolicitudRH, solicitud_id)
    if item is None:
        abort(404)
    estatus = (request.form.get("estatus") or "").strip().upper()
    allowed = {"APROBADA", "RECHAZADA"} if item.tipo != "JUSTIFICANTE" else {"REGISTRADO", "RECHAZADA"}
    if estatus not in allowed:
        flash("Estatus de revisión no válido.", "warning")
        return redirect(url_for("rrhh_detalle", solicitud_id=item.id))
    item.estatus = estatus
    item.observaciones_revision = (request.form.get("observaciones") or "").strip() or None
    item.revisado_por_id = current_user.id
    item.revisado_por_nombre = (getattr(current_user, "nombre_visible", None) or current_user.nombre).strip()
    item.revisado_en = now_cdmx_naive()
    db.session.commit()
    _rrhh_email_safely(item, resultado=True)
    flash(f"El expediente {item.folio} quedó {estatus.lower()}.", "success")
    return redirect(url_for("rrhh_detalle", solicitud_id=item.id))


# Blueprints (Catálogos) — si existen en tu repo
# ---------------------------------------------------------
try:
    from catalogos_routes import bp as catalogos_bp
    app.register_blueprint(catalogos_bp, url_prefix="/catalogos")
except Exception as e:
    print(f"[WARN] No se pudo cargar blueprint catalogos_routes: {e}", file=sys.stderr)

try:
    from pu_routes import pu_bp
    app.register_blueprint(pu_bp, url_prefix="/pu")
except Exception as e:
    print(f"[WARN] No se pudo cargar blueprint pu_routes: {e}", file=sys.stderr)

try:
    from facturacion_routes import facturacion_bp
    app.register_blueprint(facturacion_bp)
except Exception as e:
    print(f"[WARN] No se pudo cargar blueprint facturacion_routes: {e}", file=sys.stderr)

try:
    from contabilidad_routes import contabilidad_bp
    app.register_blueprint(contabilidad_bp)
except Exception as e:
    print(f"[WARN] No se pudo cargar blueprint contabilidad_routes: {e}", file=sys.stderr)

try:
    from portal_facturas_routes import portal_facturas_bp
    app.register_blueprint(portal_facturas_bp)
except Exception as e:
    print(f"[WARN] No se pudo cargar blueprint portal_facturas_routes: {e}", file=sys.stderr)

# ---------------------------------------------------------
# Entrega de notificaciones a Poliutech Messenger
# ---------------------------------------------------------
scheduler: Optional[BackgroundScheduler] = None
try:
    flask_debug_enabled = os.getenv("FLASK_DEBUG", "0").strip().lower() in {"1", "true", "yes"}
    scheduler_disabled = os.getenv("DISABLE_BACKGROUND_SCHEDULER", "").strip().lower() in {"1", "true", "yes"}
    if not scheduler_disabled and (os.environ.get("WERKZEUG_RUN_MAIN") == "true" or not flask_debug_enabled):
        scheduler = BackgroundScheduler(timezone=TZ_CDMX, daemon=True)
        scheduler.add_job(
            procesar_messenger_notification_outbox,
            "interval",
            minutes=1,
            id="messenger_notification_outbox",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        scheduler.start()
        print("[Scheduler] Messenger iniciado (cada minuto).")
except Exception as exc:
    print(f"[Scheduler] Messenger no pudo iniciar: {exc}", file=sys.stderr)

# ---------------------------------------------------------
# Main
# ---------------------------------------------------------
if __name__ == "__main__":
    try:
        os.makedirs(app.static_folder or "static", exist_ok=True)
    except Exception:
        pass
    flask_debug = os.getenv("FLASK_DEBUG", "0").strip().lower() in {"1", "true", "yes"}
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "5000")), debug=flask_debug)


