# Guía de inicio rápido · Reproducción de la mejora (Reto A)

Esta guía permite reproducir tanto las pruebas unitarias (sin Docker) como la demo acotada contra Kafka local en Windows.

## 1. Prerrequisitos confirmados

- Windows 11 (probado en versión `10.0.26300.9974`).
- Python `3.12.1` (requisito del proyecto por dependencias binarias como `wfdb` y `numpy`).
- Docker Desktop con Docker Compose (solo necesario para el paso 4 con Kafka real).
- Archivos del dataset MIT-BIH presentes en `data/raw/100.dat` y `data/raw/100.hea`.

## 2. Preparación del entorno

Abre una terminal en la **raíz del repositorio** (`lambda-architecture`):

1. Verifica que exista `.env` a partir de `.env.example` (valores de ejemplo locales sin secretos de producción):
   ```text
   KAFKA_BROKER=localhost:9092
   KAFKA_TOPIC_RAW=ecg_raw
   ```
2. Crea y activa el entorno virtual con Python 3.12 (si no existe):
   ```cmd
   py -3.12 -m venv venv
   venv\Scripts\activate.bat
   pip install -r requirements.txt
   ```

## 3. Ejecutar pruebas unitarias (sin requerir Docker)

Desde la raíz del repositorio con `(venv)` activo:

```cmd
python -m unittest discover -s tests -v
```

**Señal de éxito:** `Ran 6 tests in ...` seguido de `OK`.

Para comprobar el rechazo de argumentos inválidos:

```cmd
python data_sources/sensor_simulador.py --max-samples 0
```

**Señal de éxito:** Mensaje `sensor_simulador.py: error: argument --max-samples: --max-samples debe ser un número entero mayor que 0.`

## 4. Ejecutar demo acotada contra Kafka real (tópico aislado)

1. Levanta la infraestructura Docker si aún no está corriendo y espera ~30 segundos a que Kafka inicie:
   ```cmd
   docker compose up -d
   docker ps --format "table {{.Names}}\t{{.Status}}"
   ```
2. Ejecuta dos pacientes distintos sin editar código y sin contaminar `ecg_raw`:
   ```cmd
   python data_sources/sensor_simulador.py --patient-id PRUEBA-A --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test
   python data_sources/sensor_simulador.py --patient-id PRUEBA-B --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test
   ```

**Señal de éxito:** Cada comando se conecta a `localhost:9092`, lee `data/raw/100`, finaliza automáticamente al completar las 5 muestras e imprime:
`Intentadas: 5 | Confirmadas: 5 | Fallidas: 0`.

## 5. Modo clásico (comportamiento original preservado)

Si ejecutas sin parámetros:

```cmd
python data_sources/sensor_simulador.py
```

El simulador opera en modo continuo para `PACIENTE-100` sobre `ecg_raw` cada `0.01` segundos. Para detenerlo limpiamente presiona `Ctrl + C` (ejecutará `flush()` y `close()` antes de salir).

## 6. Detener contenedores al terminar

```cmd
docker compose down
```
