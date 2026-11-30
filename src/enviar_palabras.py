"""Simula un flujo de datos: envía palabras a un socket con pausas aleatorias.

Es el script de la sección de netcat de la guía. Abre una conexión por palabra contra un
socket que esté escuchando (por ejemplo `nc -lk 8888`), así que sirve para ver el flujo en la
terminal de nc (uso 8888 porque los puertos < 1024, como el 88 de la guía, piden root):

    nc -lk 8888                                # terminal 1
    python src/enviar_palabras.py --port 8888   # terminal 2
"""

import argparse
import random
import socket
import time


def enviar_palabra(palabra, host="localhost", puerto=8888):
    cliente_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        cliente_socket.connect((host, puerto))
        cliente_socket.sendall((palabra + "\n").encode())
        time.sleep(random.uniform(0.5, 2))
    finally:
        cliente_socket.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=8888)
    args = parser.parse_args()

    palabras = ["hola", "mundo", "python", "netcat", "socket"] * 2
    for palabra in palabras:
        enviar_palabra(palabra, args.host, args.port)
        print("enviada:", palabra)
