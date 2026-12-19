"""Envoi des messages à journald par son protocole natif, sans dépendance.

Sous systemd, journald enregistre chaque ligne de la sortie d'erreur comme une entrée distincte,
avec une priorité fixe. En écrivant directement sur la socket de journald, chaque message garde
sa priorité (journalctl -p, couleurs, niveau dans Loki) et une trace d'exception reste une seule
entrée. Voir https://systemd.io/JOURNAL_NATIVE_PROTOCOL/
"""

import logging
import re
import socket
import struct
import sys
import threading

SOCKET_JOURNALD = '/run/systemd/journal/socket'
IDENTIFIANT = 'teleinfo-linky'
# Format de la sortie d'erreur sous systemd : journald horodate déjà chaque ligne
FORMAT_STDERR = '%(levelname)s: %(message)s'

# Composant indiqué en tête de message, enregistré dans le champ COMPOSANT
_COMPOSANT = re.compile(r'(Téléinfo|InfluxDB|Prometheus) : ')


def priorite(niveau):
    """Convertit un niveau de logging en priorité syslog (0 = urgence, 7 = débogage)."""
    if niveau >= logging.CRITICAL:
        return 2
    if niveau >= logging.ERROR:
        return 3
    if niveau >= logging.WARNING:
        return 4
    if niveau >= logging.INFO:
        return 6
    return 7


def encoder(champs):
    """Encode une liste de (clé, valeur) en datagramme du protocole natif de journald.

    Une valeur sur une ligne s'écrit CLÉ=valeur. Une valeur qui contient un saut de ligne (une
    trace d'exception) s'écrit sous forme binaire : la clé, un saut de ligne, la longueur sur
    64 bits petit-boutiste, puis la valeur.
    """
    datagramme = bytearray()
    for cle, valeur in champs:
        cle = cle.encode('ascii')
        valeur = str(valeur).encode('utf-8', 'replace')
        if b'\n' in valeur:
            datagramme += cle + b'\n' + struct.pack('<Q', len(valeur)) + valeur + b'\n'
        else:
            datagramme += cle + b'=' + valeur + b'\n'
    return bytes(datagramme)


class GestionnaireJournald(logging.Handler):
    """Envoie chaque message à journald, ou sur la sortie d'erreur si l'envoi échoue."""

    def __init__(self, chemin=SOCKET_JOURNALD, secours=None):
        super().__init__()
        self.chemin = chemin
        self.socket = None
        # Sortie d'erreur, comme sans ce gestionnaire, si journald n'accepte pas le message
        # (socket absente, message trop long…)
        self.secours = secours if secours is not None else logging.StreamHandler()
        self.secours.setFormatter(logging.Formatter(FORMAT_STDERR))

    def emit(self, record):
        try:
            champs = [
                ('MESSAGE', self.format(record)),
                ('PRIORITY', priorite(record.levelno)),
                ('SYSLOG_IDENTIFIER', IDENTIFIANT),
            ]
            composant = _COMPOSANT.match(record.getMessage())
            if composant:
                champs.append(('COMPOSANT', composant.group(1)))
            if self.socket is None:
                self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            self.socket.sendto(encoder(champs), self.chemin)
        except Exception:
            # Le journal ne doit jamais interrompre le programme
            self.secours.emit(record)

    def close(self):
        with self.lock:
            if self.socket is not None:
                self.socket.close()
                self.socket = None
        super().close()


def journaliser_exceptions():
    """Enregistre les exceptions non interceptées comme un seul message critique.

    Sans cela, Python écrit leur trace sur la sortie d'erreur, que journald découpe en une
    entrée par ligne.
    """
    def exception(type_exc, exc, trace):
        logging.critical('Exception non interceptée', exc_info=(type_exc, exc, trace))

    def exception_thread(args):
        if issubclass(args.exc_type, SystemExit):
            return
        nom = args.thread.name if args.thread is not None else '?'
        logging.critical(f'Exception non interceptée dans le thread {nom}',
                         exc_info=(args.exc_type, args.exc_value, args.exc_traceback))

    sys.excepthook = exception
    threading.excepthook = exception_thread
