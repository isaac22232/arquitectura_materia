import importlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)


class TestMejoraConfiguracionLambda(unittest.TestCase):
    """Pruebas reproducibles para la parametrización de DATALAKE_PATH, PATIENT_ID y RECORD_PATH."""

    def test_datalake_path_fallback_cuando_vacio_o_espacios(self):
        import streaming.raw_to_datalake as rtd

        for valor_vacio in ("", "   "):
            with patch.dict(os.environ, {"DATALAKE_PATH": valor_vacio}, clear=False):
                importlib.reload(rtd)
                self.assertEqual(rtd.DATALAKE_BASE, "data/datalake")

    def test_sincronizacion_datalake_ingesta_y_batch_con_datos_sinteticos(self):
        """
        Verifica que raw_to_datalake.py y batch_daily_processor.py usan la misma ruta
        DATALAKE_PATH y que el batch agrega correctamente múltiples pacientes.
        KafkaConsumer y psycopg2.connect se sustituyen por dobles de prueba (mocks).
        """
        import streaming.raw_to_datalake as rtd
        import batch.batch_daily_processor as bdp

        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.dict(os.environ, {"DATALAKE_PATH": tmpdir}, clear=False):
                importlib.reload(rtd)
                importlib.reload(bdp)

                self.assertEqual(rtd.DATALAKE_BASE, tmpdir)
                self.assertEqual(bdp.DATALAKE_BASE, tmpdir)

                mensajes_crudos = [
                    {"patient_id": "PACIENTE-100", "ecg_value": 1.0, "timestamp": "2026-12-04T12:00:00"},
                    {"patient_id": "PACIENTE-100", "ecg_value": 2.0, "timestamp": "2026-12-04T12:00:01"},
                    {"patient_id": "PACIENTE-100", "ecg_value": 3.0, "timestamp": "2026-12-04T12:00:02"},
                    {"patient_id": "PACIENTE-200", "ecg_value": 4.0, "timestamp": "2026-12-04T12:00:03"},
                    {"patient_id": "PACIENTE-200", "ecg_value": 6.0, "timestamp": "2026-12-04T12:00:04"},
                ]
                fake_msgs = []
                for payload in mensajes_crudos:
                    m = MagicMock()
                    m.value = payload
                    fake_msgs.append(m)

                with patch.object(rtd, "KafkaConsumer", return_value=fake_msgs):
                    rtd.run_datalake_ingestion()

                today_str = datetime.now().strftime("%Y-%m-%d")
                jsonl_path = os.path.join(tmpdir, today_str, "raw_ecg.jsonl")
                self.assertTrue(os.path.exists(jsonl_path))

                with open(jsonl_path, "r", encoding="utf-8") as f:
                    lineas = [json.loads(line) for line in f]
                self.assertEqual(len(lineas), 5)

                mock_conn = MagicMock()
                mock_cursor = MagicMock()
                mock_conn.cursor.return_value = mock_cursor

                with patch("batch.batch_daily_processor.psycopg2.connect", return_value=mock_conn):
                    bdp.run_batch_processor(target_date_str=today_str)

                mock_conn.commit.assert_called_once()
                # Extraer parámetros de los INSERT INTO vitals_daily_batch
                inserts = {}
                for call in mock_cursor.execute.call_args_list:
                    args = call[0]
                    if len(args) == 2 and "INSERT INTO vitals_daily_batch" in args[0]:
                        _, params = args
                        _, pid, total, prom, mx, mn = params
                        inserts[pid] = (int(total), float(prom), float(mx), float(mn))

                self.assertEqual(inserts["PACIENTE-100"], (3, 2.0, 3.0, 1.0))
                self.assertEqual(inserts["PACIENTE-200"], (2, 5.0, 6.0, 4.0))

    def test_sensor_simulador_variables_entorno_y_multipaciente(self):
        import data_sources.sensor_simulador as ss

        with patch.dict(
            os.environ,
            {"PATIENT_ID": "PACIENTE-ENV", "RECORD_PATH": "data/raw/100"},
            clear=False,
        ):
            importlib.reload(ss)
            self.assertEqual(ss.DEFAULT_PATIENT_ID, "PACIENTE-ENV")
            self.assertEqual(ss.RECORD_PATH, "data/raw/100")

        # Verificar protección contra variables vacías
        with patch.dict(os.environ, {"PATIENT_ID": "   ", "RECORD_PATH": ""}, clear=False):
            importlib.reload(ss)
            self.assertEqual(ss.DEFAULT_PATIENT_ID, "PACIENTE-100")
            self.assertEqual(ss.RECORD_PATH, "data/raw/100")

        # Verificar envío de payload real con patient_id personalizado (KafkaProducer mockeado)
        enviados = []

        class DetenerBucle(Exception):
            pass

        mock_producer = MagicMock()

        def capturar_envio(topic, payload):
            enviados.append((topic, payload))
            if len(enviados) >= 2:
                raise DetenerBucle()

        mock_producer.send.side_effect = capturar_envio

        record_real = os.path.join(REPO_ROOT, "data", "raw", "100")
        with patch.object(ss, "KafkaProducer", return_value=mock_producer), \
             patch("data_sources.sensor_simulador.time.sleep"):
            try:
                ss.run_sensor(patient_id="PACIENTE-200", record_path=record_real)
            except DetenerBucle:
                pass

        self.assertEqual(len(enviados), 2)
        for topic, payload in enviados:
            self.assertEqual(topic, ss.TOPIC_NAME)
            self.assertEqual(payload["patient_id"], "PACIENTE-200")
            self.assertIsInstance(payload["ecg_value"], float)

    def test_sensor_simulador_cli_ayuda_y_validacion_vacio(self):
        script_path = os.path.join(REPO_ROOT, "data_sources", "sensor_simulador.py")

        res_help = subprocess.run(
            [sys.executable, script_path, "--help"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(res_help.returncode, 0)
        self.assertIn("--patient-id", res_help.stdout)
        self.assertIn("--record-path", res_help.stdout)

        res_empty = subprocess.run(
            [sys.executable, script_path, "--patient-id", "   "],
            capture_output=True,
            text=True,
        )
        self.assertEqual(res_empty.returncode, 2)
        self.assertIn("--patient-id no puede estar", res_empty.stderr)


if __name__ == "__main__":
    unittest.main()
