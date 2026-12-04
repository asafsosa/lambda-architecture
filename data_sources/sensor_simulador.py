"""
=========================================================
FUENTE DE DATOS: SENSOR SIMULADOR (DATA SOURCE)
=========================================================
Este módulo representa el origen de los datos en la arquitectura Lambda.

- Actúa como un generador de flujo continuo o acotado de datos (Data Stream),
  simulando el comportamiento de sensores de monitoreo cardíaco reales.
- Permite configurar paciente, cantidad máxima de muestras, intervalo y tópico
  desde línea de comandos sin editar el código fuente.
- Conserva el comportamiento original cuando se ejecuta sin argumentos.
"""

import argparse
import json
import math
import os
import time
from datetime import datetime

import wfdb
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv(override=True)

# --- CONFIGURACIÓN ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
RECORD_PATH = "data/raw/100"
DEFAULT_PATIENT_ID = "PACIENTE-100"
DEFAULT_INTERVAL_SECONDS = 0.01
DEFAULT_SEND_TIMEOUT_SECONDS = 10.0


def _validate_non_empty_text(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} no puede estar vacío.")
    return cleaned


def _validate_max_samples(value: int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError("--max-samples debe ser un número entero mayor que 0.")
    return value


def _validate_interval_seconds(value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("--interval-seconds debe ser un número válido.")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric < 0:
        raise ValueError("--interval-seconds debe ser un número finito mayor o igual a 0.")
    return numeric


def _arg_non_empty_text(field_name: str):
    def validator(raw_value: str) -> str:
        try:
            return _validate_non_empty_text(raw_value, field_name)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(str(exc)) from exc

    return validator


def _arg_positive_int(raw_value: str) -> int:
    try:
        parsed = int(raw_value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "--max-samples debe ser un número entero mayor que 0."
        ) from exc
    try:
        return _validate_max_samples(parsed)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _arg_non_negative_float(raw_value: str) -> float:
    try:
        parsed = float(raw_value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "--interval-seconds debe ser un número finito mayor o igual a 0."
        ) from exc
    try:
        return _validate_interval_seconds(parsed)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Simulador de sensor ECG para la arquitectura Lambda. "
            "Sin argumentos mantiene el envío continuo para PACIENTE-100."
        )
    )
    parser.add_argument(
        "--patient-id",
        default=DEFAULT_PATIENT_ID,
        type=_arg_non_empty_text("--patient-id"),
        help=f"Identificador del paciente (por defecto: {DEFAULT_PATIENT_ID}).",
    )
    parser.add_argument(
        "--max-samples",
        default=None,
        type=_arg_positive_int,
        help="Número máximo de muestras a intentar enviar antes de detenerse (entero > 0).",
    )
    parser.add_argument(
        "--interval-seconds",
        default=DEFAULT_INTERVAL_SECONDS,
        type=_arg_non_negative_float,
        help=f"Pausa en segundos entre muestras (por defecto: {DEFAULT_INTERVAL_SECONDS}).",
    )
    parser.add_argument(
        "--topic",
        default=TOPIC_NAME,
        type=_arg_non_empty_text("--topic"),
        help=f"Tópico de Kafka destino (por defecto: {TOPIC_NAME}).",
    )
    return parser


def parse_args(argv=None) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def load_signals(record_path: str = RECORD_PATH):
    record = wfdb.rdrecord(record_path)
    return record.p_signal[:, 0]  # Extraer primera derivación (Canal 1)


def create_kafka_producer(broker: str = KAFKA_BROKER) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[broker],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def run_sensor(
    patient_id: str = DEFAULT_PATIENT_ID,
    max_samples: int | None = None,
    interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    topic_name: str = TOPIC_NAME,
    producer=None,
    signals=None,
    send_timeout: float = DEFAULT_SEND_TIMEOUT_SECONDS,
    sleep_fn=time.sleep,
) -> dict:
    patient_id = _validate_non_empty_text(patient_id, "--patient-id")
    max_samples = _validate_max_samples(max_samples)
    interval_seconds = _validate_interval_seconds(interval_seconds)
    topic_name = _validate_non_empty_text(topic_name, "--topic")

    print(
        f"[DATA SOURCE] Iniciando simulador de sensor para {patient_id} "
        f"(tópico={topic_name}, max_samples={max_samples}, intervalo={interval_seconds}s)..."
    )

    stats = {
        "patient_id": patient_id,
        "topic": topic_name,
        "attempted_samples": 0,
        "confirmed_samples": 0,
        "failed_samples": 0,
    }

    # 1. Conexión al Bus de Mensajes (Kafka) o uso de productor inyectado para pruebas
    if producer is None:
        try:
            producer = create_kafka_producer(KAFKA_BROKER)
            print(f"Conectado al broker en {KAFKA_BROKER}.")
        except Exception as e:
            print(f"Error conectando a Kafka: {e}")
            return stats

    try:
        # 2. Lectura de la fuente de datos (Dataset físico o señal inyectada en pruebas)
        if signals is None:
            try:
                print(f"Cargando dataset clínico desde: {RECORD_PATH}")
                signals = load_signals(RECORD_PATH)
            except Exception as e:
                print(f"Error leyendo archivo MIT-BIH: {e}")
                return stats

        if len(signals) == 0:
            print("Error: el dataset de señales está vacío.")
            return stats

        modo = f"acotado ({max_samples} muestras)" if max_samples is not None else "ininterrumpido"
        print(f"Iniciando transmisión de telemetría en modo {modo}...")

        # 3. Generación de flujo
        second_count = 0
        while True:
            for value in signals:
                if max_samples is not None and stats["attempted_samples"] >= max_samples:
                    break

                payload = {
                    "patient_id": patient_id,
                    "ecg_value": float(value),
                    "timestamp": datetime.now().isoformat(),
                }

                stats["attempted_samples"] += 1
                try:
                    future = producer.send(topic_name, payload)
                    if hasattr(future, "get"):
                        future.get(timeout=send_timeout)
                    stats["confirmed_samples"] += 1
                except Exception as e:
                    stats["failed_samples"] += 1
                    print(
                        f"[DATA SOURCE] Fallo al confirmar muestra #{stats['attempted_samples']} "
                        f"para {patient_id}: {e}"
                    )

                if stats["attempted_samples"] % 100 == 0:
                    second_count += 1
                    print(
                        f"[DATA SOURCE] Bloque #{second_count} | "
                        f"Intentadas: {stats['attempted_samples']} | "
                        f"Confirmadas: {stats['confirmed_samples']} | "
                        f"Fallidas: {stats['failed_samples']}"
                    )

                if max_samples is not None and stats["attempted_samples"] >= max_samples:
                    break

                if interval_seconds > 0:
                    sleep_fn(interval_seconds)

            if max_samples is not None and stats["attempted_samples"] >= max_samples:
                print(f"[DATA SOURCE] Límite de {max_samples} muestras alcanzado. Finalizando...")
                break

            print("[DATA SOURCE] Fin del archivo. Reiniciando ciclo de transmisión...")

    except KeyboardInterrupt:
        print("\n[DATA SOURCE] Transmisión detenida por el usuario.")
    finally:
        try:
            producer.flush()
        except Exception as e:
            print(f"[DATA SOURCE] Advertencia al vaciar buffer del productor: {e}")
        try:
            producer.close()
        except Exception as e:
            print(f"[DATA SOURCE] Advertencia al cerrar el productor: {e}")

        print(
            f"[DATA SOURCE] Resumen final | Paciente: {stats['patient_id']} | "
            f"Tópico: {stats['topic']} | Intentadas: {stats['attempted_samples']} | "
            f"Confirmadas: {stats['confirmed_samples']} | Fallidas: {stats['failed_samples']}"
        )

    return stats


def main(argv=None) -> dict:
    args = parse_args(argv)
    return run_sensor(
        patient_id=args.patient_id,
        max_samples=args.max_samples,
        interval_seconds=args.interval_seconds,
        topic_name=args.topic,
    )


if __name__ == "__main__":
    main()