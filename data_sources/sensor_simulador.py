"""
=========================================================
FUENTE DE DATOS: SENSOR SIMULADOR (DATA SOURCE)
=========================================================
Este módulo representa el origen de los datos en la arquitectura Lambda.

- Actúa como un generador de flujo continuo de datos (Data Stream), 
  simulando el comportamiento de sensores de monitoreo cardíaco reales.
- El diseño es capaz de escalar a múltiples instancias (N sensores). 
  Al ejecutar varios scripts en paralelo con distintos 'patient_id', 
  se simula un entorno hospitalario de alta concurrencia.
"""

import time
import json
import argparse
import wfdb
from datetime import datetime
from kafka import KafkaProducer
import os
from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURACIÓN EXTERNALIZADA ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
RECORD_PATH = (os.getenv("RECORD_PATH") or "data/raw/100").strip() or "data/raw/100"
DEFAULT_PATIENT_ID = (os.getenv("PATIENT_ID") or "PACIENTE-100").strip() or "PACIENTE-100"

def run_sensor(patient_id=DEFAULT_PATIENT_ID, record_path=RECORD_PATH):
    print(f"[DATA SOURCE] Iniciando simulador de sensor para {patient_id}...")
    
    # 1. Conexión al Bus de Mensajes (Kafka)
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print(f"Conectado al broker en {KAFKA_BROKER}.")
    except Exception as e:
        print(f"Error conectando a Kafka: {e}")
        return

    # 2. Lectura de la fuente de la verdad (Dataset Físico)
    try:
        print(f"Cargando dataset clínico desde: {record_path}")
        record = wfdb.rdrecord(record_path)
        signals = record.p_signal[:, 0]  # Extraer primera derivación (Canal 1)
    except Exception as e:
        print(f"Error leyendo archivo MIT-BIH: {e}")
        return

    print("Iniciando transmisión de telemetría ininterrumpida...")
    
    # 3. Generación de Flujo Continuo
    sample_count = 0
    second_count = 0
    while True:
        for value in signals:
            payload = {
                "patient_id": patient_id,
                "ecg_value": float(value),
                "timestamp": datetime.now().isoformat()
            }
            
            # Envío al stream
            producer.send(TOPIC_NAME, payload)
            sample_count += 1
            
            # Reporte cada 100 muestras (~1 segundo a frecuencia 100Hz)
            if sample_count % 100 == 0:
                second_count += 1
                print(f"[DATA SOURCE] Enviando segundo #{second_count} | {sample_count} latidos transmitidos")
            
            # Retraso para simular la frecuencia de muestreo del sensor en tiempo real
            time.sleep(0.01) 
            
        # Al terminar el archivo, el bucle reinicia para mantener vivo el flujo continuo
        print("[DATA SOURCE] Fin del archivo. Reiniciando ciclo de transmisión...")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Simulador de sensor Holter ECG para la Arquitectura Lambda."
    )
    parser.add_argument(
        "--patient-id",
        default=DEFAULT_PATIENT_ID,
        help=f"Identificador del paciente (por defecto: {DEFAULT_PATIENT_ID} o variable PATIENT_ID)."
    )
    parser.add_argument(
        "--record-path",
        default=RECORD_PATH,
        help=f"Ruta al registro MIT-BIH sin extensión (por defecto: {RECORD_PATH} o variable RECORD_PATH)."
    )
    args = parser.parse_args()
    patient_id = args.patient_id.strip()
    record_path = args.record_path.strip()
    if not patient_id:
        parser.error("--patient-id no puede estar vacío.")
    if not record_path:
        parser.error("--record-path no puede estar vacío.")
    run_sensor(patient_id=patient_id, record_path=record_path)