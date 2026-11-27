import io
import os
import unittest
from datetime import datetime

os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ["DISABLE_BACKGROUND_SCHEDULER"] = "1"

try:
    import pdfplumber
    from openpyxl import load_workbook
    from app import app
    from models import ActivityLog, Usuario, db
    _IMPORT_ERROR = ""
except ModuleNotFoundError as exc:  # El CI ligero puede omitir dependencias de exportación.
    app = None
    _IMPORT_ERROR = str(exc)


@unittest.skipIf(app is None, f"Dependencias de integración no disponibles: {_IMPORT_ERROR}")
class AdminBitacoraExportsTest(unittest.TestCase):
    def setUp(self):
        app.config.update(TESTING=True)
        with app.app_context():
            db.drop_all()
            db.create_all()
            admin = Usuario(
                nombre="admin",
                nombre_visible="Administrador",
                correo="admin@example.com",
                rol="ADMIN",
            )
            admin.set_password("Admin123")
            db.session.add(admin)
            db.session.flush()
            self.admin_id = admin.id

            db.session.add_all([
                ActivityLog(
                    fecha=datetime(2026, 11, 20, 10, 30),
                    usuario="Ana",
                    usuario_email="ana@example.com",
                    rol="USER",
                    metodo="POST",
                    ruta="/cotizaciones/10/editar",
                    endpoint="editar_cotizacion",
                    status_code=201,
                    ip="10.0.0.15",
                    navegador="Google Chrome 140",
                    sistema_operativo="Windows 11",
                    dispositivo="Computadora oficina",
                    device_id="equipo-ana",
                    modulo="Cotizaciones",
                    accion="creó cotización de prueba",
                    duracion_ms=125,
                    response_bytes=2048,
                    request_id="req-coincide",
                    detalles='{"folio":"PTCH-10"}',
                ),
                ActivityLog(
                    fecha=datetime(2026, 11, 21, 11, 0),
                    usuario="Ana",
                    metodo="POST",
                    ruta="/cotizaciones/11/eliminar",
                    status_code=500,
                    ip="10.0.0.15",
                    navegador="Google Chrome 140",
                    modulo="Cotizaciones",
                    accion="eliminó registro con error",
                ),
                ActivityLog(
                    fecha=datetime(2026, 11, 20, 12, 0),
                    usuario="Bruno",
                    metodo="POST",
                    ruta="/cotizaciones/12/editar",
                    status_code=201,
                    ip="10.0.0.20",
                    navegador="Google Chrome 140",
                    modulo="Cotizaciones",
                    accion="creó otra cotización",
                ),
            ])
            db.session.commit()

        self.client = app.test_client()
        with self.client.session_transaction() as session:
            session["_user_id"] = str(self.admin_id)
            session["_fresh"] = True

        self.query_string = {
            "q": "cotización",
            "usuario": "Ana",
            "metodo": "POST",
            "status": "201",
            "modulo": "Cotizaciones",
            "ip": "10.0.0",
            "dispositivo": "Chrome",
            "desde": "2026-11-01",
            "hasta": "2026-11-30",
            "resultado": "correctos",
        }

    def test_view_muestra_los_dos_formatos_de_exportacion(self):
        response = self.client.get("/admin/bitacora", query_string=self.query_string)
        self.assertEqual(response.status_code, 200)
        self.assertIn(b"Exportar Excel", response.data)
        self.assertIn(b"Exportar PDF", response.data)
        self.assertIn(b"/admin/bitacora/export.xlsx", response.data)
        self.assertIn(b"/admin/bitacora/export.pdf", response.data)

    def test_excel_exporta_todos_y_solo_los_registros_filtrados(self):
        response = self.client.get("/admin/bitacora/export.xlsx", query_string=self.query_string)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data.startswith(b"PK"))
        self.assertIn("spreadsheetml", response.content_type)
        self.assertIn("bitacora_filtrada_", response.headers["Content-Disposition"])

        workbook = load_workbook(io.BytesIO(response.data), read_only=True)
        worksheet = workbook["Bitácora"]
        self.assertEqual(worksheet.max_row, 6)
        self.assertEqual(worksheet["C6"].value, "Ana")
        self.assertEqual(worksheet["I6"].value, 201)
        self.assertEqual(worksheet["G6"].value, "creó cotización de prueba")
        self.assertIn("Registros: 1", worksheet["A3"].value)

    def test_pdf_exporta_todos_y_solo_los_registros_filtrados(self):
        response = self.client.get("/admin/bitacora/export.pdf", query_string=self.query_string)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content_type, "application/pdf")
        self.assertTrue(response.data.startswith(b"%PDF"))
        self.assertIn("bitacora_filtrada_", response.headers["Content-Disposition"])

        with pdfplumber.open(io.BytesIO(response.data)) as pdf:
            text = "\n".join(page.extract_text() or "" for page in pdf.pages)
        self.assertIn("creó cotización de prueba", text)
        self.assertNotIn("eliminó registro con error", text)
        self.assertNotIn("creó otra cotización", text)


if __name__ == "__main__":
    unittest.main()
