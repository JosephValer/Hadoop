# -*- coding: utf-8 -*-
"""Evaluacion Kafka Forma B - Productor Bicing Barcelona."""

import argparse
import json
import socket
import subprocess
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer


API = (
    "https://api.citybik.es/gbfs/2/bicing/"
    "station_status.json"
)


def utc():
    return datetime.now(timezone.utc).isoformat()


def configurar_dns_docker(contenedor, broker):
    """Resuelve nombres internos del broker solo para este proceso."""

    ip, puerto = broker.rsplit(":", 1)

    datos = json.loads(subprocess.check_output(
        ["docker", "inspect", contenedor],
        text=True
    ))[0]

    redes = datos["NetworkSettings"]["Networks"]

    nombres = {
        datos["Config"]["Hostname"],
        datos["Name"].lstrip("/")
    }

    ips = set()

    for red in redes.values():
        if red.get("IPAddress"):
            ips.add(red["IPAddress"])

        nombres.update(red.get("Aliases") or [])
        nombres.update(red.get("DNSNames") or [])

    if ip not in ips:
        raise RuntimeError("IP no pertenece al broker Docker")

    original = socket.getaddrinfo

    def resolver(host, port, *args, **kwargs):
        try:
            return original(host, port, *args, **kwargs)

        except socket.gaierror:
            if str(port) != puerto:
                raise

            permitido = host in nombres

            if not permitido and isinstance(host, str):
                salida = subprocess.run(
                    ["docker", "exec", contenedor,
                     "getent", "hosts", host],
                    capture_output=True,
                    text=True,
                    timeout=5
                )

                permitido = any(
                    linea.split()[0] == ip
                    for linea in salida.stdout.splitlines()
                    if linea.split()
                )

            if permitido:
                print("DNS Docker verificado:", host, "->", ip)
                return original(ip, port, *args, **kwargs)

            raise

    socket.getaddrinfo = resolver


def consultar_api():
    for intento in range(3):
        try:
            respuesta = requests.get(API, timeout=25)
            respuesta.raise_for_status()

            datos = respuesta.json()
            estaciones = datos["data"]["stations"]

            print("API HTTP:", respuesta.status_code)
            print("Estaciones recibidas:", len(estaciones))

            return estaciones

        except (requests.RequestException, ValueError, KeyError):
            if intento == 2:
                raise
            time.sleep(5)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--broker", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--cycles", type=int, default=3)
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--docker-kafka")
    parser.add_argument("--summary", required=True)

    args = parser.parse_args()

    if args.cycles < 2 or args.interval < 1:
        raise ValueError("Se requieren consultas sucesivas")

    if args.docker_kafka:
        configurar_dns_docker(args.docker_kafka, args.broker)

    productor = KafkaProducer(
        bootstrap_servers=args.broker,
        acks="all"
    )

    total = 0
    resumen = []

    try:
        particiones = productor.partitions_for(args.topic)

        if particiones != {0, 1, 2}:
            raise RuntimeError(
                "El topico no tiene exactamente tres particiones"
            )

        print("Topico:", args.topic)
        print("Particiones:", sorted(particiones))

        for ciclo in range(1, args.cycles + 1):
            print("\nCONSULTA", ciclo, "|", utc())

            estaciones = consultar_api()
            pendientes = []

            for s in estaciones:
                registro = {
                    "station_id": str(s["station_id"]),
                    "num_bikes_available": int(
                        s["num_bikes_available"]
                    ),
                    "num_docks_available": int(
                        s["num_docks_available"]
                    ),
                    "last_reported": int(s["last_reported"]),
                    "run_id": args.run_id,
                    "ciclo": ciclo
                }

                if (
                    not registro["station_id"]
                    or registro["num_bikes_available"] < 0
                    or registro["num_docks_available"] < 0
                    or registro["last_reported"] < 0
                ):
                    raise ValueError("Registro Citybikes invalido")

                futuro = productor.send(
                    args.topic,
                    key=registro["station_id"].encode("utf-8"),
                    value=json.dumps(
                        registro,
                        ensure_ascii=False
                    ).encode("utf-8")
                )

                pendientes.append((registro, futuro))

            confirmados = 0
            offsets = {}

            for registro, futuro in pendientes:
                metadata = futuro.get(timeout=60)

                p = metadata.partition
                o = metadata.offset

                if p not in offsets:
                    print(
                        "ACK particion=%d offset=%d clave=%s"
                        % (p, o, registro["station_id"])
                    )

                    offsets[p] = [o, o, 0]

                offsets[p][0] = min(offsets[p][0], o)
                offsets[p][1] = max(offsets[p][1], o)
                offsets[p][2] += 1
                confirmados += 1

            productor.flush(timeout=60)

            total += confirmados

            for p, info in sorted(offsets.items()):
                print(
                    "Particion=%d offsets=%d..%d mensajes=%d"
                    % (p, info[0], info[1], info[2])
                )

            resumen.append({
                "ciclo": ciclo,
                "publicados": confirmados,
                "fecha": utc()
            })

            print("PUBLICADOS_CICLO=%d" % confirmados)

            if ciclo < args.cycles:
                time.sleep(args.interval)

    finally:
        productor.close(timeout=15)

    with open(args.summary, "w", encoding="utf-8") as f:
        json.dump({
            "run_id": args.run_id,
            "publicados": total,
            "consultas": resumen
        }, f, indent=2)

    print("PUBLICADOS_TOTAL=%d" % total)
    print("PRODUCTOR FINALIZADO", utc())


if __name__ == "__main__":
    main()
