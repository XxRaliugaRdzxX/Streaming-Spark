# Streaming en Spark

Práctica de Spark Structured Streaming con PySpark: el WordCount en tiempo real sobre un socket
(Caso 1), el ejercicio de modos de salida y el ejercicio de triggers. El notebook se ejecuta completo
sin intervención y es también lo que se exporta a PDF para la entrega; los scripts de `src/` son la
versión para correr en vivo con netcat.

**Kevin Daniel Aguilar Rodriguez**
Ingeniería en Datos e Inteligencia Artificial
Universidad Politécnica de Querétaro
Manejo Masivo de Datos, noviembre de 2026

| Componente | Versión |
| --- | --- |
| Apache Spark / PySpark | 3.5.3 |
| Java | OpenJDK 17 |
| Python | 3.12 |
| Modo | `local[2]` |

## Contenido

```
Streaming/
├── notebooks/
│   └── practica_streaming.ipynb             # Caso 1 y los dos ejercicios (ya ejecutado)
├── src/
│   ├── streaming_wordcount.py               # WordCount contra nc, con --modo y --trigger
│   └── enviar_palabras.py                   # Simula un flujo de palabras hacia un socket
├── entrega/
│   └── Practica_Streaming_Kevin_Aguilar.pdf
├── herramientas/
│   └── html_a_pdf.py                        # HTML -> PDF con Firefox headless
├── env.sh                                   # JAVA_HOME y PYSPARK_PYTHON
├── ejecutar.sh                              # Ejecuta el notebook y genera el PDF
└── requirements.txt
```

## Cómo ejecutarlo

Se necesita Java 11 o 17, Python 3.8 o superior y netcat (`nc`).

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

source env.sh          # ajustar JAVA_HOME si Java está en otra ruta
./ejecutar.sh          # unos 4 minutos: el ejercicio de triggers espera dos disparos de 1 minuto
```

### Demo en vivo con netcat

```bash
# terminal 1: el flujo de datos
nc -lk 9999            # netcat-openbsd (Ubuntu). Con netcat-traditional: nc -lk -p 9999

# terminal 2: la aplicación
source env.sh
.venv/bin/python src/streaming_wordcount.py                        # Caso 1 (complete)
.venv/bin/python src/streaming_wordcount.py --modo update          # modos de salida
.venv/bin/python src/streaming_wordcount.py --modo append          # AnalysisException
.venv/bin/python src/streaming_wordcount.py --trigger "1 minute"   # triggers
```

Lo que se escribe en la terminal 1 aparece contado en la terminal 2. Mientras corre, la Spark UI
queda en <http://localhost:4040>, con la pestaña **Structured Streaming**.

### Cómo corre el notebook sin una terminal aparte

En el notebook, la clase `ServidorFrases` hace el papel de `nc -lk 9999`: abre el puerto, espera a que
Spark se conecte y le manda cada frase con un salto de línea. Para Spark sigue siendo la fuente
`socket`, igual que en clase. Después de cada frase, `processAllAvailable()` espera a que el
micro-batch termine, y en lugar del `awaitTermination()` sin límite la consulta se detiene con
`stop()`. Así el notebook se ejecuta de principio a fin y la salida del sink `console` queda en las
celdas.

## Resultados

### Caso 1: Hola Spark Streaming

Tres frases (`hola spark`, `hola streaming`, `spark streaming con spark`) en modo `complete`. Al
arrancar sale un batch 0 vacío y luego un batch por frase. En el batch 3, `spark` llega a 3 y `hola`
sigue en 2 aunque no venía en esa frase: Spark guarda el estado entre batches.

### Ejercicio: modos de salida

Se envían `Esta es la primera frase` y `Enviamos segunda linea primera`. La palabra `primera` está en
las dos.

| Modo | Batch 2 (segunda frase) | Explicación |
| --- | --- | --- |
| `complete` | 8 filas, toda la tabla | Siempre se recibe el resultado completo |
| `update` | 4 filas: `Enviamos`, `segunda`, `linea` y `primera` (1 → 2) | Solo filas nuevas o modificadas, como un upsert |
| `append` | No arranca | `AnalysisException: Append output mode not supported when there are streaming aggregations on streaming DataFrames/DataSets without watermark` |

El estado interno es el mismo en `complete` y `update` (8 palabras); solo cambia qué se manda al sink.
`append` escribe cada fila una sola vez, y en un conteo cualquier palabra puede volver a cambiar, así
que sin un watermark Spark no puede saber cuándo una fila es definitiva.

El notebook también comprueba el caso contrario: sin agregación (solo `select` y `explode`), `append`
funciona y `complete` lanza `AnalysisException`.

### Ejercicio: triggers

Con `trigger(processingTime="1 minute")` envío `uno`, `dos dos` y `tres tres tres` en los segundos 5,
25 y 45, y `cuatro` 15 segundos después del primer disparo.

| Batch | Inicio | Líneas de entrada |
| --- | --- | --- |
| 0 | al arrancar | 0 |
| 1 | segundo `:00` del minuto siguiente | 3 |
| 2 | segundo `:00` del otro minuto | 1 |

Las tres primeras frases no aparecen al momento: se juntan en un solo micro-batch. Los disparos caen
justo en el segundo `:00` porque `processingTime` se alinea con el reloj.

## Notas

- **Puertos.** La guía usa el puerto 88 para el ejemplo de `enviar_palabras.py`; los puertos menores
  a 1024 piden permisos de root, así que el script usa 8888.
- **netcat.** Ubuntu trae netcat-openbsd, donde `-l` no se combina con `-p` (`nc -lk 9999`).
- **Particiones de shuffle.** Las bajé a 4: cada micro-batch tiene pocas filas y con las 200 por
  defecto cada `groupBy` lanzaría 200 tareas casi vacías por batch.
- **PDF.** `ejecutar.sh` exporta el notebook a HTML y lo imprime a PDF con Firefox headless a través
  de geckodriver (`herramientas/html_a_pdf.py`), así que no hace falta LaTeX.

## Referencias

- Apache Software Foundation. (s.f.). *Structured Streaming programming guide*. Apache Spark. https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- Armbrust, M., Das, T., Torres, J., Yavuz, B., Zhu, S., Xin, R., Ghodsi, A., Stoica, I., & Zaharia, M. (2018). Structured streaming: A declarative API for real-time applications in Apache Spark. En *Proceedings of the 2018 International Conference on Management of Data (SIGMOD '18)* (pp. 601–613). ACM. https://doi.org/10.1145/3183713.3190664
- Medrano, A. (s.f.). *Streaming en Spark*. IABD. https://aitor-medrano.github.io/iabd/spark/streaming.html
